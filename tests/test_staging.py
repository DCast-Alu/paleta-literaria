"""Pruebas de la fase F5: staging de los libros.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Las cargas de DBO son inventadas, todo se escribe en carpetas temporales y el
tracking va a un esquema de PostgreSQL propio que se borra al terminar.
"""
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import DataFrameWriter

import staging
import tracking
from conexion import conectar

MARCA_INICIO = "*** START OF THE PROJECT GUTENBERG EBOOK PRUEBA ***"
MARCA_FIN = "*** END OF THE PROJECT GUTENBERG EBOOK PRUEBA ***"


def libro(cuerpo, inicio=MARCA_INICIO, fin=MARCA_FIN):
    """Un TXT como los de Gutenberg, con colores también fuera de las marcas."""
    texto = f"\ufeffCabecera: tinta roja.\n\n{inicio}\n\n{cuerpo}\n\n{fin}\n\nLicencia: papel azul.\n"
    return texto.replace("\n", "\r\n")


LIBROS = [
    ("novela", "uno.txt", libro("Ojos negros.\n\nEnd of the Project Gutenberg EBook of papel gris")),
    ("cuentos", "dos con ñ.txt", libro("El mar\nazul.", inicio=MARCA_INICIO[:-4] + "\nY OTRA LÍNEA ***")),
]
ESPERADO = [("dos con ñ", "cuentos", "mar", "azul"), ("uno", "novela", "ojos", "negro")]


def consultar(consulta):
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(consulta)
            return cursor.fetchall() if cursor.description else None
    finally:
        conexion.close()


@pytest.fixture(autouse=True)
def esquema(monkeypatch):
    """Esquema temporal: PGOPTIONS hace que todas las conexiones escriban en él."""
    nombre = f"prueba_{uuid.uuid4().hex}"
    consultar(f"CREATE SCHEMA {nombre}")
    try:
        monkeypatch.setenv("PGOPTIONS", f"-c search_path={nombre}")
        # Si no hiciera efecto, las pruebas escribirían en la tabla real
        assert consultar("SELECT current_schema()") == [(nombre,)]
        tracking.crear_tabla()
        yield nombre
    finally:
        consultar(f"DROP SCHEMA {nombre} CASCADE")


def cargar_dbo(entrada, libros, fecha="2000-01-02"):
    carpeta = entrada / f"fecha_carga={fecha}"
    carpeta.mkdir(parents=True, exist_ok=True)
    columnas = dict(zip(["genero", "fichero", "texto"], map(list, zip(*libros))))
    pq.write_table(pa.table(columnas), carpeta / "parte.parquet")


@pytest.fixture
def carpetas(tmp_path):
    entrada = tmp_path / "dbo"
    cargar_dbo(entrada, LIBROS)
    return entrada, tmp_path / "staging"


def leer(destino):
    return sorted(
        (f["libro"], f["genero"], f["palabra"], f["color"]) for f in pq.read_table(destino).to_pylist()
    )


def ultima_fila_tracking():
    return consultar(
        "SELECT layer, step, source, rows, size_bytes, status, error_msg, load_date "
        "FROM tracking ORDER BY id_carga DESC LIMIT 1"
    )[0]


def contenido(carpeta):
    return {ruta.name: ruta.read_bytes() for ruta in carpeta.iterdir()}


def test_staging_columnas_fichero_y_tracking(carpetas):
    entrada, salida = carpetas
    carga, destino = staging.generar_staging(entrada, salida)

    assert leer(destino) == ESPERADO  # nada de la cabecera, la licencia ni la despedida
    partes = list(destino.glob("*.parquet"))
    assert len(partes) == 1
    tabla = pq.ParquetFile(partes[0]).read()  # sin la columna que saldría de la ruta
    assert tabla.column_names == ["libro", "genero", "palabra", "color", "frase", "id_carga"]
    assert set(tabla["id_carga"].to_pylist()) == {carga.id_carga}
    assert "El mar azul." in tabla["frase"].to_pylist()
    assert pq.ParquetFile(partes[0]).metadata.row_group(0).column(0).compression == "ZSTD"

    layer, step, source, rows, size_bytes, status, _, load_date = ultima_fila_tracking()
    assert (layer, step, source, status) == ("stg", "staging", "libros", "ok")
    assert (rows, size_bytes) == (2, partes[0].stat().st_size)
    assert destino == salida / f"fecha_carga={load_date}"


def test_solo_procesa_la_ultima_carga_de_dbo(carpetas):
    entrada, salida = carpetas
    cargar_dbo(entrada, [("poesia", "nuevo.txt", libro("Luna blanca."))], fecha="2000-02-01")
    cargar_dbo(entrada, [("poesia", "viejo.txt", libro("Sol rojo."))], fecha="1999-12-31")

    _, destino = staging.generar_staging(entrada, salida)

    assert leer(destino) == [("nuevo", "poesia", "luna", "blanco")]


def test_repetir_sustituye_y_no_toca_otros_dias(carpetas):
    entrada, salida = carpetas
    _, destino = staging.generar_staging(entrada, salida)
    otro_dia = salida / "fecha_carga=2000-01-01"
    destino.rename(otro_dia)
    antes = contenido(otro_dia)

    staging.generar_staging(entrada, salida)
    _, destino = staging.generar_staging(entrada, salida)

    assert leer(destino) == ESPERADO  # no se acumula
    assert contenido(otro_dia) == antes
    assert sorted(salida.iterdir()) == sorted([otro_dia, destino])


def test_sin_marcas_nombra_los_libros_y_no_escribe(carpetas):
    entrada, salida = carpetas
    malos = [
        ("terror", "sin_fin.txt", libro("a", fin="")),
        ("poesia", "sin_inicio.txt", libro("a", inicio="")),
    ]
    cargar_dbo(entrada, LIBROS + malos)

    with pytest.raises(ValueError, match="poesia/sin_inicio.txt, terror/sin_fin.txt"):
        staging.generar_staging(entrada, salida)

    assert not salida.exists()
    fila = ultima_fila_tracking()
    assert fila[5] == "error" and "sin_fin.txt" in fila[6]


@pytest.mark.parametrize("fallo", ["al escribir", "filas de menos"])
def test_un_fallo_conserva_la_carga_anterior(carpetas, monkeypatch, fallo):
    entrada, salida = carpetas
    _, destino = staging.generar_staging(entrada, salida)
    antes = contenido(destino)
    escribir = DataFrameWriter.parquet

    def escribir_mal(self, ruta):
        escribir(self, ruta)
        if fallo == "al escribir":
            raise OSError("disco lleno")
        for parte in staging.Path(ruta).glob("*.parquet"):
            pq.write_table(pq.read_table(parte).slice(1), parte)

    monkeypatch.setattr(DataFrameWriter, "parquet", escribir_mal)
    with pytest.raises((OSError, RuntimeError), match="disco lleno|deberían ser 2"):
        staging.generar_staging(entrada, salida)

    assert contenido(destino) == antes
    assert list(salida.iterdir()) == [destino]
    assert ultima_fila_tracking()[5] == "error"


def test_sin_dbo_o_sin_colores(tmp_path):
    with pytest.raises(FileNotFoundError, match="ingest_txt"):
        staging.generar_staging(tmp_path / "dbo", tmp_path / "staging")
    assert ultima_fila_tracking()[5] == "error"

    cargar_dbo(tmp_path / "dbo", [("novela", "gris.txt", libro("Nada que ver."))])
    with pytest.raises(RuntimeError, match="ningún color"):
        staging.generar_staging(tmp_path / "dbo", tmp_path / "staging")
    assert not (tmp_path / "staging").exists()


def test_error_sin_traceback(monkeypatch):
    def fallar():
        raise ValueError("algo va mal")

    monkeypatch.setattr(staging, "generar_staging", fallar)
    with pytest.raises(SystemExit, match="Error: algo va mal"):
        staging.main()


CABECERA = "libro,palabra,color,fragmento\n"


def test_las_correcciones_quitan_solo_lo_indicado(carpetas, tmp_path):
    entrada, salida = carpetas
    cargar_dbo(entrada, [("novela", "uno.txt", libro("Falda gris parecía.\n\nFalda gris parecía nueva."))])
    ruta = tmp_path / "correcciones.csv"
    # La del libro que no está cargado no cuenta
    ruta.write_text(CABECERA + "uno,parecía,gris,parecía nueva\notro,mar,azul,mar azul\n", encoding="utf-8")
    carga, destino = staging.generar_staging(entrada, salida, ruta)
    assert [fila[2] for fila in leer(destino)] == ["falda", "falda", "parecía"]
    assert carga.rows == 3


@pytest.mark.parametrize("contenido_csv, mensaje", [
    (CABECERA + "uno,ojos,negro,otra frase\n", "no encajan"),
    (CABECERA + "uno,ojos,negro,\n", "vacíos"),
    ("libro,palabra\nuno,ojos\n", "columnas"),
])
def test_correcciones_no_validas_no_escriben_nada(carpetas, tmp_path, contenido_csv, mensaje):
    entrada, salida = carpetas
    ruta = tmp_path / "correcciones.csv"
    ruta.write_text(contenido_csv, encoding="utf-8")
    with pytest.raises(ValueError, match=mensaje):
        staging.generar_staging(entrada, salida, ruta)
    assert not list(salida.glob("*"))
    assert ultima_fila_tracking()[5] == "error"
