"""Pruebas de la fase F4: de Kafka a la tabla DBO.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Cada prueba usa un topic, un grupo y un esquema de PostgreSQL propios y los
borra al terminar: no toca el topic ni las tablas reales.
"""
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg2
import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.structs import TopicPartition

import consumer
import producer
from conexion import conectar

SRC = Path(__file__).resolve().parent.parent / "src"
SERVIDOR = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
ESPERA = 60  # segundos: ninguna espera de estas pruebas es ilimitada

# El consumidor real, cambiando solo el grupo para no tocar el de verdad
ARRANQUE = "import sys, consumer; consumer.GRUPO = sys.argv[1]; consumer.main()"


def consultar(consulta, parametros=None):
    """Devuelve todas las filas de una consulta (o hace COMMIT si no las hay)."""
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(consulta, parametros)
            return cursor.fetchall() if cursor.description else None
    finally:
        conexion.close()


@pytest.fixture
def esquema(monkeypatch):
    """Esquema temporal: PGOPTIONS hace que todas las conexiones escriban en él."""
    nombre = f"prueba_{uuid.uuid4().hex}"
    consultar(f"CREATE SCHEMA {nombre}")
    try:
        monkeypatch.setenv("PGOPTIONS", f"-c search_path={nombre}")
        # Si no hiciera efecto, las pruebas escribirían en las tablas reales
        assert consultar("SELECT current_schema()") == [(nombre,)]
        consumer.crear_tablas()
        yield nombre
    finally:
        consultar(f"DROP SCHEMA {nombre} CASCADE")


@pytest.fixture
def kafka_temporal(monkeypatch):
    """Devuelve (topic, grupo) nuevos y los borra al terminar."""
    topic = f"prueba_{uuid.uuid4().hex}"
    grupo = f"grupo_{uuid.uuid4().hex}"
    monkeypatch.setenv("KAFKA_TOPIC", topic)  # la heredan los subprocesos
    admin = KafkaAdminClient(bootstrap_servers=SERVIDOR)
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=1, replication_factor=1)])
        try:
            yield topic, grupo
        finally:
            admin.delete_topics([topic])
            # Si ninguna prueba llegó a usarlo, Kafka no lo conoce
            if grupo in str(admin.list_groups()):
                admin.delete_groups([grupo])
    finally:
        admin.close()


@pytest.fixture
def entorno(esquema, kafka_temporal):
    return kafka_temporal


def publicar(topic, *mensajes):
    """Envía los mensajes tal cual, sin validar (str, bytes o None)."""
    productor = KafkaProducer(bootstrap_servers=SERVIDOR, acks="all", max_block_ms=10000)
    try:
        for mensaje in mensajes:
            if isinstance(mensaje, str):
                mensaje = mensaje.encode("utf-8")
            # Un mensaje nulo necesita clave
            productor.send(topic, value=mensaje, key=b"prueba").get(timeout=30)
    finally:
        productor.close(timeout=10)


def consumir(entorno, cuantos):
    """Consume exactamente "cuantos" mensajes, con tiempo límite."""
    limite = time.monotonic() + ESPERA
    hechos = consumer.consumir(
        SERVIDOR, *entorno, seguir=lambda: time.monotonic() < limite, maximo=cuantos
    )
    assert hechos == cuantos


def confirmado(entorno):
    """Offset que Kafka tiene confirmado para el grupo (None si ninguno)."""
    topic, grupo = entorno
    lector = KafkaConsumer(bootstrap_servers=SERVIDOR, group_id=grupo)
    try:
        return lector.committed(TopicPartition(topic, 0), timeout_ms=10000)
    finally:
        lector.close(autocommit=False)


def fila_dbo():
    """Comprueba que hay una sola fila y devuelve (mensaje, topic, particion, offset)."""
    filas = consultar("SELECT mensaje, topic, particion, kafka_offset FROM kafka_dbo")
    assert len(filas) == 1
    return filas[0]


def cargas():
    return consultar(
        "SELECT layer, step, source, status, rows, size_bytes FROM tracking ORDER BY id_carga"
    )


def test_varios_mensajes_dejan_solo_el_ultimo(entorno):
    publicar(entorno[0], "ojos negros", "cielo azul", "el mar verde")
    consumir(entorno, 3)

    assert consultar("SELECT COUNT(*) FROM kafka_dbo") == [(1,)]
    assert fila_dbo() == ("el mar verde", entorno[0], 0, 2)
    assert cargas()[-1] == ("dbo", "consumer", "kafka", "ok", 1, len(b"el mar verde"))
    assert confirmado(entorno) == 3


def test_cincuenta_repeticiones(entorno):
    resultado = ejecutar_productor("El mar azul", "--veces", "50")
    assert resultado.returncode == 0, resultado.stderr
    assert "Confirmados 50 de 50 envíos (último offset 49)." in resultado.stdout.decode()

    consumir(entorno, 50)
    assert cargas() == [("dbo", "consumer", "kafka", "ok", 1, 11)] * 50
    assert fila_dbo() == ("El mar azul", entorno[0], 0, 49)


def test_texto_identico(entorno):
    texto = "  La niña miró «el cielo»: 'añil' y \"ámbar\" \\ %s 🌊\t\n  "
    publicar(entorno[0], texto)
    consumir(entorno, 1)

    assert fila_dbo()[0] == texto
    assert cargas()[0][5] == len(texto.encode("utf-8"))


def test_mensajes_invalidos_no_se_guardan(entorno, capsys):
    publicar(entorno[0], "el anterior")
    consumir(entorno, 1)

    invalidos = [None, b"", "   \n\t", b"\xff\xfe mar", "mar\x00azul", "a" * 8001]
    publicar(entorno[0], *invalidos)
    consumir(entorno, len(invalidos))

    assert fila_dbo() == ("el anterior", entorno[0], 0, 0)
    errores = consultar("SELECT error_msg, rows FROM tracking WHERE status = 'error'")
    assert len(errores) == len(invalidos)
    assert all(e.startswith("MensajeInvalido") and filas is None for e, filas in errores)
    assert capsys.readouterr().err.count("Mensaje descartado") == len(invalidos)
    assert confirmado(entorno) == 1 + len(invalidos)

    # El siguiente válido sí entra; 8.000 caracteres (16.000 bytes) es el máximo
    publicar(entorno[0], "ñ" * 8000)
    consumir(entorno, 1)
    assert fila_dbo()[0] == "ñ" * 8000


def test_fallo_del_insert_conserva_la_fila_y_se_reprocesa(entorno):
    publicar(entorno[0], "el anterior")
    consumir(entorno, 1)
    # PostgreSQL rechazará este mensaje después de haber hecho el TRUNCATE
    consultar("ALTER TABLE kafka_dbo ADD CONSTRAINT falla CHECK (mensaje <> 'explota')")
    publicar(entorno[0], "explota")

    with pytest.raises(psycopg2.errors.CheckViolation):
        consumir(entorno, 1)
    assert fila_dbo() == ("el anterior", entorno[0], 0, 0)
    assert cargas()[-1][3] == "error"
    assert confirmado(entorno) == 1

    consultar("ALTER TABLE kafka_dbo DROP CONSTRAINT falla")
    consumir(entorno, 1)  # al rearrancar vuelve a llegar
    assert fila_dbo() == ("explota", entorno[0], 0, 1)
    assert confirmado(entorno) == 2


def test_tabla_bloqueada_no_se_queda_colgado(entorno):
    publicar(entorno[0], "esperando")
    bloqueo = conectar()
    try:
        with bloqueo.cursor() as cursor:
            cursor.execute("LOCK TABLE kafka_dbo")  # sin COMMIT: sigue bloqueada
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            consumir(entorno, 1)
    finally:
        bloqueo.close()
    assert confirmado(entorno) is None


def test_rearrancar_no_repite_lo_confirmado(entorno):
    publicar(entorno[0], "uno", "dos")
    consumir(entorno, 2)

    publicar(entorno[0], "tres")
    consumir(entorno, 1)  # si se repitiera algo, el primero sería "uno"
    assert fila_dbo() == ("tres", entorno[0], 0, 2)
    assert len(cargas()) == 3


def ejecutar_productor(*argumentos, entrada=b""):
    return subprocess.run(
        [sys.executable, str(SRC / "producer.py"), *argumentos],
        input=entrada,
        capture_output=True,
        timeout=ESPERA,
    )


def test_topic_inexistente(esquema, monkeypatch):
    monkeypatch.setenv("KAFKA_TOPIC", f"no_existe_{uuid.uuid4().hex}")
    productor = ejecutar_productor("mar")
    consumidor = subprocess.run(
        [sys.executable, "-c", ARRANQUE, f"grupo_{uuid.uuid4().hex}"],
        cwd=SRC,
        capture_output=True,
        timeout=ESPERA,
    )
    for resultado in (productor, consumidor):
        error = resultado.stderr.decode()
        assert resultado.returncode == 1
        assert "no_existe_" in error and "Traceback" not in error


def test_kafka_no_responde(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
    resultado = ejecutar_productor("mar")
    assert resultado.returncode == 1
    assert "Error:" in resultado.stderr.decode()
    assert "Traceback" not in resultado.stderr.decode()


def test_productor_interactivo(entorno):
    entrada = "Ojos negros\n   \n".encode("utf-8") + b"\xff\n Cielo azul \r\n\nno llega\n"
    resultado = ejecutar_productor(entrada=entrada)

    assert resultado.returncode == 0, resultado.stderr
    assert resultado.stdout.decode().count("Enviado (offset") == 2
    assert resultado.stderr.decode().count("No se envía") == 2
    consumir(entorno, 2)
    assert fila_dbo() == (" Cielo azul ", entorno[0], 0, 1)


def test_productor_termina_sin_linea_vacia(entorno):
    resultado = ejecutar_productor(entrada=b"sin salto final")  # como Ctrl+D
    assert resultado.returncode == 0, resultado.stderr
    consumir(entorno, 1)
    assert fila_dbo()[0] == "sin salto final"


def test_productor_rechaza_argumentos(entorno):
    for argumentos in (["   "], ["a" * 8001], ["mar", "--veces", "0"], ["--veces", "3"]):
        resultado = ejecutar_productor(*argumentos)
        assert resultado.returncode != 0
        assert "Traceback" not in resultado.stderr.decode()
    publicar(entorno[0], "testigo")
    consumir(entorno, 1)
    assert fila_dbo()[3] == 0  # no se había enviado nada antes


def esperar_salida(proceso, texto):
    """Lee la salida de un proceso hasta que aparezca el texto, con tiempo límite."""
    trozos = queue.Queue()

    def leer():
        recibido = b""
        while texto.encode() not in recibido:
            trozo = os.read(proceso.stdout.fileno(), 1000)
            if not trozo:
                break
            recibido += trozo
        trozos.put(recibido)

    threading.Thread(target=leer, daemon=True).start()
    recibido = trozos.get(timeout=ESPERA).decode()
    assert texto in recibido, recibido


def arrancar(argumentos):
    return subprocess.Popen(
        [sys.executable, *argumentos],
        cwd=SRC,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def interrumpir(proceso):
    """Manda Ctrl+C y devuelve lo que haya escrito en stderr."""
    proceso.send_signal(signal.SIGINT)
    _, error = proceso.communicate(timeout=ESPERA)
    return error.decode()


def test_ctrl_c_en_el_consumidor(entorno):
    proceso = arrancar(["-c", ARRANQUE, entorno[1]])
    try:
        esperar_salida(proceso, "Escuchando")
        publicar(entorno[0], "noche negra")
        esperar_salida(proceso, "Guardado")
        error = interrumpir(proceso)
        assert proceso.returncode == 0, error
        assert "Traceback" not in error
    finally:
        proceso.kill()
        proceso.wait()
    assert fila_dbo()[0] == "noche negra"
    assert confirmado(entorno) == 1


def test_ctrl_c_en_el_productor(entorno):
    proceso = arrancar(["producer.py"])
    try:
        esperar_salida(proceso, "> ")
        error = interrumpir(proceso)
        assert proceso.returncode == 0, error
        assert "Traceback" not in error
    finally:
        proceso.kill()
        proceso.wait()
