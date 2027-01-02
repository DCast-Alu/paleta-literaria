"""Consumidor de Kafka: deja en DBO (PostgreSQL) el último mensaje recibido.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/consumer.py    # escucha hasta Ctrl+C
"""
import signal
import sys
from pathlib import Path

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

from conexion import conectar
from mensajes import MensajeInvalido, configuracion_kafka, validar
from tracking import crear_tabla, registrar_carga

FICHERO_SQL = Path(__file__).resolve().parent.parent / "sql" / "02_kafka_dbo.sql"

# Fijo: Kafka recuerda por grupo hasta dónde se ha leído
GRUPO = "paleta_dbo"


def crear_tablas():
    """Crea las tablas de tracking y de DBO si no existen."""
    crear_tabla()
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(FICHERO_SQL.read_text(encoding="utf-8"))
    finally:
        conexion.close()


def guardar(texto, registro):
    """Sustituye la fila de kafka_dbo por este mensaje, en una sola transacción.

    Si el INSERT falla se deshace también el TRUNCATE y queda la fila anterior.
    """
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            # Si otra sesión tiene la tabla bloqueada, falla en vez de esperar siempre
            cursor.execute("SET LOCAL lock_timeout = '10s'")
            cursor.execute("TRUNCATE kafka_dbo")
            cursor.execute(
                """
                INSERT INTO kafka_dbo (mensaje, topic, particion, kafka_offset, recibido_en)
                VALUES (%s, %s, %s, %s, clock_timestamp())
                """,
                (texto, registro.topic, registro.partition, registro.offset),
            )
    finally:
        conexion.close()


def procesar(registro):
    """Guarda un mensaje y lo anota en tracking. Devuelve False si no es válido.

    Cualquier otro error se propaga, para que no se confirme su offset.
    """
    try:
        with registrar_carga(layer="dbo", step="consumer", source="kafka") as carga:
            carga.size_bytes = len(registro.value or b"")
            guardar(validar(registro.value), registro)
            carga.rows = 1
    except MensajeInvalido as error:
        print(
            f"Mensaje descartado (offset {registro.offset}): {error}.",
            file=sys.stderr,
            flush=True,
        )
        return False
    print(f"Guardado el mensaje con offset {registro.offset}.", flush=True)
    # Aquí se enganchará el paso siguiente (staging), solo para mensajes guardados
    return True


def consumir(servidor, topic, grupo, seguir=lambda: True, maximo=None):
    """Procesa mensajes mientras seguir() sea cierto (y hasta "maximo").

    Devuelve cuántos mensajes se han confirmado, válidos o no.
    """
    consumidor = KafkaConsumer(
        bootstrap_servers=servidor,
        group_id=grupo,
        auto_offset_reset="earliest",  # un grupo nuevo empieza por el principio
        enable_auto_commit=False,      # se confirma a mano, después de guardar
        max_poll_records=1,            # un paso lento no hace caducar un lote
        session_timeout_ms=10000,      # tras un corte brusco se retoma en 10 s, no en 45
        allow_auto_create_topics=False,
        bootstrap_timeout_ms=10000,
    )
    try:
        # Sin esta comprobación esperaría en silencio un topic que no existe
        if not consumidor.partitions_for_topic(topic):
            raise RuntimeError(f"El topic '{topic}' no existe")
        consumidor.subscribe([topic])
        print(f"Escuchando el topic '{topic}'. Ctrl+C para salir.", flush=True)

        confirmados = 0
        while seguir() and (maximo is None or confirmados < maximo):
            # Espera corta para comprobar a menudo si hay que parar
            for registros in consumidor.poll(timeout_ms=500).values():
                for registro in registros:
                    procesar(registro)
                    # Se confirma el siguiente que hay que leer: offset + 1
                    particion = TopicPartition(registro.topic, registro.partition)
                    siguiente = OffsetAndMetadata(registro.offset + 1, "", -1)
                    consumidor.commit({particion: siguiente}, timeout_ms=10000)
                    confirmados += 1
        return confirmados
    finally:
        consumidor.close(autocommit=False)


def main():
    parar = []

    def pedir_parada(*_):
        # Se termina el mensaje en curso; un segundo Ctrl+C corta sin esperar
        parar.append(True)
        signal.signal(signal.SIGINT, signal.default_int_handler)

    signal.signal(signal.SIGINT, pedir_parada)
    try:
        servidor, topic = configuracion_kafka()
        crear_tablas()
        consumir(servidor, topic, GRUPO, seguir=lambda: not parar)
        print("Consumidor detenido.")
    except KeyboardInterrupt:
        sys.exit(130)
    except (RuntimeError, KafkaError, psycopg2.Error) as error:
        sys.exit(
            f"Error: {type(error).__name__}: {error}\n"
            "Lo que no se haya confirmado se volverá a recibir al arrancar."
        )


if __name__ == "__main__":
    main()
