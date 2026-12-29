"""Pruebas de la fase F1: tracking.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Cada prueba borra al terminar solo las filas que ha creado.
"""
import pytest

import tracking
from conexion import conectar
from tracking import crear_tabla, registrar_carga


def leer_fila(id_carga):
    """Lee una fila de tracking desde una conexión nueva."""
    conexion = conectar()
    try:
        with conexion.cursor() as cursor:
            cursor.execute("SELECT * FROM tracking WHERE id_carga = %s", (id_carga,))
            columnas = [columna.name for columna in cursor.description]
            valores = cursor.fetchone()
        return dict(zip(columnas, valores)) if valores else None
    finally:
        conexion.close()


@pytest.fixture
def creadas():
    """Lista donde cada prueba apunta sus id_carga, para borrarlos al final."""
    crear_tabla()
    ids = []
    yield ids
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            for id_carga in ids:
                cursor.execute("DELETE FROM tracking WHERE id_carga = %s", (id_carga,))
    finally:
        conexion.close()


def abrir(step):
    """Atajo para abrir una carga de prueba."""
    return registrar_carga(layer="prueba", step=step, source="pytest")


def test_ejecucion_correcta(creadas):
    with abrir("correcta") as carga:
        creadas.append(carga.id_carga)
        carga.rows = 50
        carga.size_bytes = 1234

    fila = leer_fila(carga.id_carga)
    assert (fila["layer"], fila["step"], fila["source"]) == ("prueba", "correcta", "pytest")
    assert (fila["rows"], fila["size_bytes"], fila["status"]) == (50, 1234, "ok")
    assert fila["error_msg"] is None
    assert fila["load_date"] is not None
    assert fila["end_date"] >= fila["start_date"]


def test_ejecucion_fallida(creadas):
    with pytest.raises(ValueError, match="fallo de prueba"):
        with abrir("fallida") as carga:
            creadas.append(carga.id_carga)
            raise ValueError("fallo de prueba")

    fila = leer_fila(carga.id_carga)
    assert fila["status"] == "error"
    assert fila["error_msg"] == "ValueError: fallo de prueba"
    assert fila["end_date"] >= fila["start_date"]


def test_visible_en_curso_durante_la_ejecucion(creadas):
    with abrir("en_curso") as carga:
        creadas.append(carga.id_carga)
        fila = leer_fila(carga.id_carga)  # otra conexión: solo ve lo confirmado
        assert fila["status"] == "en_curso"
        assert fila["start_date"] is not None
        assert fila["end_date"] is None


def test_crear_tabla_dos_veces_no_borra(creadas):
    with abrir("idempotente") as carga:
        creadas.append(carga.id_carga)

    antes = leer_fila(carga.id_carga)
    crear_tabla()
    crear_tabla()
    assert leer_fila(carga.id_carga) == antes


def test_ctrl_c_cierra_el_registro(creadas):
    with pytest.raises(KeyboardInterrupt):
        with abrir("interrumpida") as carga:
            creadas.append(carga.id_carga)
            raise KeyboardInterrupt

    fila = leer_fila(carga.id_carga)
    assert fila["status"] == "error"
    assert fila["error_msg"].startswith("KeyboardInterrupt")
    assert fila["end_date"] is not None


def test_fallo_al_cerrar_no_oculta_el_error(creadas, monkeypatch, capsys):
    def cierre_roto(*argumentos):
        raise RuntimeError("base de datos caída")

    monkeypatch.setattr(tracking, "_cerrar", cierre_roto)
    with pytest.raises(ValueError, match="error original"):
        with abrir("cierre_roto") as carga:
            creadas.append(carga.id_carga)
            raise ValueError("error original")

    assert "base de datos caída" in capsys.readouterr().err


def test_marca_como_error_las_interrumpidas(creadas):
    # Filas que dejaría un proceso muerto de golpe: una de este paso y otra de otro
    cortada, _ = tracking._abrir("prueba", "cortada", "pytest")
    ajena, _ = tracking._abrir("prueba", "ajena", "pytest")
    creadas += [cortada, ajena]

    with abrir("cortada") as carga:
        creadas.append(carga.id_carga)
        fila = leer_fila(cortada)
        assert fila["status"] == "error"
        assert fila["error_msg"].startswith("Interrumpida")
        assert fila["end_date"] is None
        assert leer_fila(carga.id_carga)["status"] == "en_curso"

    assert leer_fila(carga.id_carga)["status"] == "ok"
    assert leer_fila(ajena)["status"] == "en_curso"


def test_si_la_marcada_seguia_viva_termina_en_ok(creadas):
    with abrir("paralela") as primera:
        creadas.append(primera.id_carga)
        with abrir("paralela") as segunda:
            creadas.append(segunda.id_carga)
        assert leer_fila(primera.id_carga)["status"] == "error"

    fila = leer_fila(primera.id_carga)
    assert (fila["status"], fila["error_msg"]) == ("ok", None)
    assert fila["end_date"] is not None


def test_sin_variables_de_entorno(monkeypatch):
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    with pytest.raises(RuntimeError, match="source entorno.sh"):
        conectar()
