"""Pruebas de la fase F3: comparativa TXT frente a Parquet.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Se usan libros pequeños y carpetas temporales, y cada prueba borra al terminar
solo las filas de tracking que ha creado. No lanzar a la vez que
'python src/comparativa.py': comparten los nombres de paso en tracking.
"""
import pyarrow.parquet as pq
import pytest

import comparativa
import tracking
from conexion import conectar
from ingest_txt import SALIDA

# En bytes para controlar exactamente los saltos de línea y el BOM
LIBROS = {
    ("poesia", "uno.txt"): "\ufeffVerde que te quiero verde.\r\n\r\n".encode("utf-8"),
    ("poesia", "dos con ñ + espacio.txt"): "Mar azul,\nnoche «negra»\n\n\t  fin  ".encode("utf-8"),
    ("novela", "tres.txt"): "Ojos negros.\n".encode("utf-8"),
}
PASOS = [f"{o}_{f}" for o in comparativa.OPERACIONES for f in comparativa.FORMATOS]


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
    for id_carga in ids:
        sql("DELETE FROM tracking WHERE id_carga = %s", (id_carga,))


@pytest.fixture
def carpetas(tmp_path):
    """Carpeta con los libros de prueba y carpeta donde irán las temporales."""
    entrada = tmp_path / "txt"
    for (genero, fichero), contenido in LIBROS.items():
        (entrada / genero).mkdir(parents=True, exist_ok=True)
        (entrada / genero / fichero).write_bytes(contenido)
    temporales = tmp_path / "temporales"
    temporales.mkdir()
    return entrada, temporales


def sql(consulta, parametros):
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(consulta, parametros)
            return cursor.fetchall() if cursor.description else None
    finally:
        conexion.close()


def foto_carga_real():
    """Ficheros de la carga real, con su tamaño y fecha de modificación."""
    return {
        str(f): (f.stat().st_size, f.stat().st_mtime_ns)
        for f in SALIDA.rglob("*")
        if f.is_file()
    }


def test_formatos_tabla_y_limpieza(creadas, carpetas, monkeypatch):
    entrada, temporales = carpetas
    antes = foto_carga_real()
    # Una carga de otra ejecución, con un tiempo enorme: no debe salir en la tabla
    with tracking.registrar_carga("comparativa", "escribir_txt", "libros") as ajena:
        ajena.rows, ajena.size_bytes = 999, 999_999
    sql(
        "UPDATE tracking SET start_date = end_date - interval '1000 seconds' WHERE id_carga = %s",
        (ajena.id_carga,),
    )

    # La temporal se borra al acabar: se mira por dentro cuando se comprueba
    vistos = {}
    comprobar = comparativa.comprobar

    def comprobar_y_mirar(spark, formato, ruta, originales):
        comprobar(spark, formato, ruta, originales)  # falla si el texto no es idéntico
        datos = [
            f.relative_to(ruta)
            for f in ruta.rglob("*")
            if f.is_file() and not f.name.startswith((".", "_"))
        ]
        carpetas_genero = sorted(c.name for c in ruta.glob("genero=*"))
        compresiones = set()
        if formato != "txt":
            for dato in datos:
                meta = pq.ParquetFile(ruta / dato).metadata
                compresiones |= {
                    meta.row_group(g).column(c).compression
                    for g in range(meta.num_row_groups)
                    for c in range(meta.num_columns)
                }
        vistos[formato] = (datos, carpetas_genero, comparativa.bytes_de_datos(ruta), compresiones)
        assert originales == {k: v.decode("utf-8") for k, v in LIBROS.items()}

    monkeypatch.setattr(comparativa, "comprobar", comprobar_y_mirar)
    filas, originales = comparativa.comparar(entrada, 2, temporales)

    assert originales == sum(len(v) for v in LIBROS.values())
    generos = ["genero=novela", "genero=poesia"]
    assert set(vistos) == set(comparativa.FORMATOS)
    for formato in comparativa.FORMATOS:
        datos, carpetas_genero, _, compresiones = vistos[formato]
        if "unico" in formato:
            assert (len(datos), carpetas_genero) == (1, [])
        else:
            assert carpetas_genero == generos
        # El nombre de cada Parquet acaba en su compresión
        esperada = set() if formato == "txt" else {formato.rsplit("_", 1)[1].upper()}
        assert compresiones == esperada
    assert len(vistos["txt"][0]) == len(LIBROS)
    assert vistos["txt"][2] == originales + len(LIBROS)  # un salto de línea por libro

    assert [f["step"] for f in filas] == PASOS
    for fila in filas:
        assert fila["veces"] == 2  # ni el calentamiento ni la carga ajena
        assert fila["libros"] == (2 if fila["step"].startswith("leer_genero") else 3)
        assert 0 < fila["minimo"] <= fila["mediana"] <= fila["maximo"] < 1000
        assert 0 < fila["bytes"] < 999_999
    tabla = {f["step"]: f for f in filas}
    assert tabla["escribir_txt"]["porcentaje"] == pytest.approx(
        100 * (originales + 3) / originales
    )
    assert tabla["leer_genero_txt"]["bytes"] < tabla["leer_todo_txt"]["bytes"]
    for formato in ("parquet_unico_snappy", "parquet_unico_zstd", "parquet_unico_gzip"):
        assert tabla[f"leer_genero_{formato}"]["bytes"] == tabla[f"leer_todo_{formato}"]["bytes"]

    assert len(creadas) == 1 + 2 * len(PASOS)
    assert list(temporales.iterdir()) == []
    assert foto_carga_real() == antes


def test_fallo_queda_como_error_y_sin_temporales(creadas, carpetas, monkeypatch):
    entrada, temporales = carpetas
    antes = foto_carga_real()
    leer_entero = comparativa.leer_entero
    llamadas = []

    def leer_roto(df):
        llamadas.append(df)
        # El calentamiento hace dos lecturas por formato: todo y un género
        if len(llamadas) > 2 * len(comparativa.FORMATOS):
            raise OSError("fallo al leer")
        leer_entero(df)

    monkeypatch.setattr(comparativa, "leer_entero", leer_roto)
    with pytest.raises(OSError, match="fallo al leer"):
        comparativa.comparar(entrada, 1, temporales)

    filas = sql(
        "SELECT step, status, error_msg FROM tracking WHERE id_carga = ANY(%s) ORDER BY id_carga",
        (creadas,),
    )
    # Primero las escrituras, todas bien, y falla la primera lectura
    assert [f[1] for f in filas] == ["ok"] * len(comparativa.FORMATOS) + ["error"]
    assert filas[-1] == ("leer_todo_txt", "error", "OSError: fallo al leer")
    assert list(temporales.iterdir()) == []
    assert foto_carga_real() == antes


@pytest.mark.parametrize("formato", comparativa.FORMATOS)
def test_detecta_contenido_distinto(creadas, carpetas, monkeypatch, formato):
    entrada, temporales = carpetas
    escribir = comparativa.escribir

    def escribir_alterado(df, cual, ruta):
        if cual == formato:
            df = df.replace("Ojos negros.\n", "Ojos verdes.\n", subset=["texto"])
        escribir(df, cual, ruta)

    monkeypatch.setattr(comparativa, "escribir", escribir_alterado)
    with pytest.raises(RuntimeError, match=f"formato {formato} no coincide"):
        comparativa.comparar(entrada, 1, temporales)
    assert list(temporales.iterdir()) == []
