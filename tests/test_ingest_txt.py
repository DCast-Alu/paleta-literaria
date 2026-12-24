"""Pruebas de la fase F2: carga de los TXT a DBO.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Todo se escribe en carpetas temporales y cada prueba borra al terminar solo
las filas de tracking que ha creado.
"""
from datetime import date

import pyarrow.parquet as pq
import pytest

import tracking
from conexion import conectar
from ingest_txt import ingerir_txt

# En bytes para controlar exactamente los saltos de línea y el BOM
LIBROS = {
    ("novela", "uno.txt"): "\ufeffLa niña miró el cielo.\r\n\r\n\r\nOjos negros.\r\n".encode("utf-8"),
    ("cuentos", "dos con ñ + espacio.txt"): "Mar azul,\nnoche 100% «negra»\n\n\t  fin  ".encode("utf-8"),
}


@pytest.fixture
def creadas(monkeypatch):
    """Apunta los id_carga que se abren, para borrarlos al final."""
    tracking.crear_tabla()
    ids = []
    abrir_original = tracking._abrir

    def abrir_apuntando(*argumentos):
        fila = abrir_original(*argumentos)
        ids.append(fila[0])
        return fila

    monkeypatch.setattr(tracking, "_abrir", abrir_apuntando)
    yield ids
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            for id_carga in ids:
                cursor.execute("DELETE FROM tracking WHERE id_carga = %s", (id_carga,))
    finally:
        conexion.close()


@pytest.fixture
def carpetas(tmp_path):
    """Carpetas de entrada (con los libros de prueba) y de salida."""
    entrada = tmp_path / "txt"
    for (genero, fichero), contenido in LIBROS.items():
        (entrada / genero).mkdir(parents=True, exist_ok=True)
        (entrada / genero / fichero).write_bytes(contenido)
    return entrada, tmp_path / "salida"


def leer_parquet(carpeta):
    """Devuelve las filas como {(genero, fichero): texto} y comprueba que no se repiten."""
    filas = pq.read_table(carpeta).to_pylist()
    textos = {(f["genero"], f["fichero"]): f["texto"] for f in filas}
    assert len(textos) == len(filas)
    return textos


def leer_tracking(id_carga):
    conexion = conectar()
    try:
        with conexion.cursor() as cursor:
            cursor.execute(
                "SELECT layer, step, source, load_date, rows, size_bytes, status, error_msg "
                "FROM tracking WHERE id_carga = %s",
                (id_carga,),
            )
            columnas = [columna.name for columna in cursor.description]
            return dict(zip(columnas, cursor.fetchone()))
    finally:
        conexion.close()


def esperado():
    return {clave: contenido.decode("utf-8") for clave, contenido in LIBROS.items()}


def test_texto_identico_y_tracking(creadas, carpetas):
    entrada, salida = carpetas
    carga, destino = ingerir_txt(entrada, salida)

    assert leer_parquet(destino) == esperado()
    fila = leer_tracking(carga.id_carga)
    assert (fila["layer"], fila["step"], fila["source"]) == ("dbo", "ingest_txt", "libros")
    assert (fila["rows"], fila["status"]) == (2, "ok")
    assert fila["size_bytes"] == sum(f.stat().st_size for f in destino.glob("*.parquet"))
    assert fila["size_bytes"] > 0
    assert destino == salida / f"fecha_carga={fila['load_date']}"


def test_fecha_carga_sale_de_tracking(creadas, carpetas, monkeypatch):
    # Se finge una fecha en la base de datos: la carpeta debe usar esa y no la local
    abrir = tracking._abrir
    monkeypatch.setattr(tracking, "_abrir", lambda *a: (abrir(*a)[0], date(2001, 2, 3)))
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    assert destino == salida / "fecha_carga=2001-02-03"


def test_repetir_sustituye_y_no_toca_otros_dias(creadas, carpetas):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    # La primera carga se renombra para que haga de carga de otro día
    otro_dia = salida / "fecha_carga=2000-01-01"
    destino.rename(otro_dia)
    antes = {f.name: f.read_bytes() for f in otro_dia.iterdir()}

    ingerir_txt(entrada, salida)
    (entrada / "novela" / "uno.txt").write_bytes(b"texto nuevo\r\n")
    _, destino = ingerir_txt(entrada, salida)

    nuevo = esperado()
    nuevo[("novela", "uno.txt")] = "texto nuevo\r\n"
    assert leer_parquet(destino) == nuevo
    assert {f.name: f.read_bytes() for f in otro_dia.iterdir()} == antes


def test_fichero_no_utf8_conserva_la_carga_previa(creadas, carpetas):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    (entrada / "novela" / "malo.txt").write_bytes("niña".encode("latin-1"))

    with pytest.raises(ValueError, match="malo.txt"):
        ingerir_txt(entrada, salida)

    fila = leer_tracking(creadas[-1])
    assert fila["status"] == "error"
    assert "malo.txt" in fila["error_msg"]
    assert leer_parquet(destino) == esperado()


def test_carpeta_sin_libros(creadas, tmp_path):
    with pytest.raises(FileNotFoundError, match="No hay libros"):
        ingerir_txt(tmp_path, tmp_path / "salida")

    assert leer_tracking(creadas[-1])["status"] == "error"
    assert not (tmp_path / "salida").exists()
