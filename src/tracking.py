"""Tracking: registra en PostgreSQL cada ejecución de los procesos.

Uso:

    with registrar_carga(layer="dbo", step="ingest_txt", source="libros") as carga:
        ...  # el trabajo del proceso
        carga.rows = 3
        carga.size_bytes = 1024

Ejecutado como programa (python src/tracking.py) solo crea la tabla.
"""
import sys
from contextlib import contextmanager
from pathlib import Path

from conexion import conectar

FICHERO_SQL = Path(__file__).resolve().parent.parent / "sql" / "01_tracking.sql"


class Carga:
    """Datos de una ejecución. El proceso rellena rows y size_bytes."""

    def __init__(self, id_carga, load_date=None):
        self.id_carga = id_carga
        self.load_date = load_date  # la pone PostgreSQL, no el reloj local
        self.rows = None
        self.size_bytes = None


def _ejecutar(consulta, parametros=None):
    """Ejecuta una consulta en su propia conexión y hace COMMIT.

    Devuelve la primera fila del resultado, o None si la consulta no devuelve nada.
    """
    conexion = conectar()
    try:
        # "with conexion" hace COMMIT si todo va bien y ROLLBACK si falla,
        # pero no cierra la conexión: de eso se encarga el "finally".
        with conexion:
            with conexion.cursor() as cursor:
                cursor.execute(consulta, parametros)
                return cursor.fetchone() if cursor.description else None
    finally:
        conexion.close()


def crear_tabla():
    """Crea la tabla de tracking si no existe."""
    _ejecutar(FICHERO_SQL.read_text(encoding="utf-8"))


def _marcar_interrumpidas(layer, step, source):
    """Pasa a 'error' las cargas de este proceso que se quedaron 'en_curso'.

    Ocurre si el proceso murió de golpe y no pudo cerrar su registro. Si en
    realidad seguía trabajando en paralelo, al terminar pondrá su estado real.
    """
    # end_date se deja vacío: no se sabe cuándo se cortó
    _ejecutar(
        """
        UPDATE tracking
        SET status = 'error', error_msg = 'Interrumpida: no llegó a cerrar su registro'
        WHERE status = 'en_curso' AND layer = %s AND step = %s AND source = %s
        """,
        (layer, step, source),
    )


def _abrir(layer, step, source):
    """Inserta la fila 'en_curso' y devuelve (id_carga, load_date)."""
    # clock_timestamp() da la hora del reloj de PostgreSQL en ese instante
    return _ejecutar(
        """
        INSERT INTO tracking (load_date, layer, step, source, start_date, status)
        VALUES (clock_timestamp()::date, %s, %s, %s, clock_timestamp(), 'en_curso')
        RETURNING id_carga, load_date
        """,
        (layer, step, source),
    )


def _cerrar(carga, status, error_msg=None):
    """Completa la fila de la carga con la hora de fin y el resultado."""
    _ejecutar(
        """
        UPDATE tracking
        SET end_date = clock_timestamp(), rows = %s, size_bytes = %s,
            status = %s, error_msg = %s
        WHERE id_carga = %s
        """,
        (carga.rows, carga.size_bytes, status, error_msg, carga.id_carga),
    )


@contextmanager
def registrar_carga(layer, step, source):
    """Abre el registro al entrar en el "with" y lo cierra al salir.

    Mientras el proceso trabaja no queda ninguna conexión abierta.
    """
    _marcar_interrumpidas(layer, step, source)
    carga = Carga(*_abrir(layer, step, source))
    try:
        yield carga
    # BaseException incluye también Ctrl+C (KeyboardInterrupt)
    except BaseException as error:
        try:
            _cerrar(carga, "error", f"{type(error).__name__}: {error}")
        except Exception as fallo:
            # Se avisa, pero el error que debe verse es el del proceso
            print(
                f"Aviso: no se pudo cerrar la carga {carga.id_carga}: {fallo}",
                file=sys.stderr,
            )
        raise  # vuelve a lanzar el error original
    else:
        _cerrar(carga, "ok")


if __name__ == "__main__":
    crear_tabla()
    print("Tabla tracking lista.")
