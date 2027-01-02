"""Pruebas de la fase F2: carga de los TXT a DBO.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Todo se escribe en carpetas temporales y cada prueba borra al terminar solo
las filas de tracking que ha creado.
"""
import shutil
from datetime import date
from pathlib import Path

import psycopg2
import pyarrow.parquet as pq
import pytest
from pyspark.sql import DataFrameWriter

import tracking
from conexion import conectar
from ingest_txt import _recuperar, ingerir_txt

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


def test_un_solo_fichero_en_zstd(creadas, carpetas):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)

    partes = list(destino.glob("*.parquet"))
    assert len(partes) == 1
    datos = pq.ParquetFile(partes[0]).metadata
    compresiones = {
        datos.row_group(g).column(c).compression
        for g in range(datos.num_row_groups)
        for c in range(datos.num_columns)
    }
    assert compresiones == {"ZSTD"}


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


def comprobar_que_sigue_la_carga_previa(salida, destino):
    assert leer_parquet(destino) == esperado()
    assert list(salida.iterdir()) == [destino]  # no quedan carpetas temporales


def test_fallo_al_escribir_conserva_la_carga_previa(creadas, carpetas, monkeypatch):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    escribir = DataFrameWriter.parquet

    def escribir_sin_permiso(self, ruta):
        # Fallo real de Spark: el libro deja de poder leerse a mitad de la carga
        (entrada / "novela" / "uno.txt").chmod(0)
        escribir(self, ruta)

    monkeypatch.setattr(DataFrameWriter, "parquet", escribir_sin_permiso)
    with pytest.raises(Exception, match="FAILED_READ_FILE"):
        ingerir_txt(entrada, salida)

    assert leer_tracking(creadas[-1])["status"] == "error"
    comprobar_que_sigue_la_carga_previa(salida, destino)


def test_parquet_incompleto_no_sustituye_la_carga_previa(creadas, carpetas, monkeypatch):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    escribir = DataFrameWriter.parquet

    def escribir_y_perder(self, ruta):
        escribir(self, ruta)
        # Como si otra ejecución simultánea borrara la carpeta temporal
        _recuperar(salida)

    monkeypatch.setattr(DataFrameWriter, "parquet", escribir_y_perder)
    with pytest.raises(RuntimeError, match="no contiene los libros"):
        ingerir_txt(entrada, salida)

    comprobar_que_sigue_la_carga_previa(salida, destino)


def test_fallo_al_renombrar_restaura_la_carga_previa(creadas, carpetas, monkeypatch):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    renombrar = Path.rename

    def renombrar_roto(self, nombre):
        if self.name.startswith("_nueva_"):
            raise OSError("fallo al renombrar")
        return renombrar(self, nombre)

    monkeypatch.setattr(Path, "rename", renombrar_roto)
    with pytest.raises(OSError, match="fallo al renombrar"):
        ingerir_txt(entrada, salida)

    comprobar_que_sigue_la_carga_previa(salida, destino)


def test_recupera_tras_un_corte_entre_renombrados(creadas, carpetas):
    entrada, salida = carpetas
    _, destino = ingerir_txt(entrada, salida)
    # Estado que deja un kill -9 entre los dos renombrados
    destino.rename(salida / f"_anterior_{destino.name.split('=')[1]}")
    shutil.copytree(entrada, salida / "_nueva_a_medias")
    # La siguiente ejecución falla: la carga anterior tiene que volver igualmente
    (entrada / "novela" / "malo.txt").write_bytes(b"\xff")
    with pytest.raises(ValueError):
        ingerir_txt(entrada, salida)

    comprobar_que_sigue_la_carga_previa(salida, destino)


@pytest.mark.parametrize(
    "fichero, contenido, mensaje",
    [
        ("novela/vacio.txt", b"", "está vacío"),
        ("suelto.txt", b"a", "no está en"),
        ("novela/sub/hondo.txt", b"a", "no está en"),
        ("novela/_borrador.txt", b"a", "empezar por"),
    ],
)
def test_ningun_libro_se_omite_en_silencio(creadas, carpetas, fichero, contenido, mensaje):
    entrada, salida = carpetas
    ruta = entrada / fichero
    ruta.parent.mkdir(exist_ok=True)
    ruta.write_bytes(contenido)

    with pytest.raises(ValueError, match=mensaje):
        ingerir_txt(entrada, salida)

    assert leer_tracking(creadas[-1])["status"] == "error"
    assert not salida.exists()


def test_nombres_con_comodines_y_mayusculas(creadas, tmp_path):
    # Sin escapar, "a[1]" leería "a1" y "g[1]" leería "g1"
    nombres = [
        "g1/a1.txt", "g[1]/a1.txt", "g1/a[1].txt", "g1/{b,c}.txt",
        "g1/d*?.txt", "g1/e\\f.txt", "g1/MAYUS.TXT",
    ]
    entrada = tmp_path / "txt [x]"
    for nombre in nombres:
        (entrada / nombre).parent.mkdir(parents=True, exist_ok=True)
        (entrada / nombre).write_bytes(nombre.encode())

    carga, destino = ingerir_txt(entrada, tmp_path / "salida [y]")

    filas = pq.read_table(destino).to_pylist()
    assert carga.rows == len(filas) == len(nombres)
    assert {f"{f['genero']}/{f['fichero']}": f["texto"] for f in filas} == {n: n for n in nombres}


def test_sin_postgres_no_se_escribe_nada(carpetas, monkeypatch):
    entrada, salida = carpetas
    monkeypatch.setenv("POSTGRES_PORT", "1")  # puerto en el que no hay nadie
    with pytest.raises(psycopg2.OperationalError):
        ingerir_txt(entrada, salida)
    assert not salida.exists()
