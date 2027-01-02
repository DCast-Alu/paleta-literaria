"""Carga de los libros TXT a DBO en Parquet, sin transformar el texto.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/ingest_txt.py
"""
import re
import shutil
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tracking import crear_tabla, registrar_carga

# Rutas desde la raíz del proyecto, para que no dependan del directorio actual
RAIZ = Path(__file__).resolve().parent.parent
ENTRADA = RAIZ / "data" / "source" / "txt"
SALIDA = RAIZ / "datalake" / "dbo" / "txt" / "fuente=libros"


def buscar_libros(entrada):
    """Devuelve los ficheros <genero>/*.txt y comprueba que se pueden cargar.

    Ningún .txt se salta sin avisar: si no se puede cargar, se lanza un error.
    Los ocultos (empiezan por ".") no cuentan: los crea el sistema o el editor.
    """
    libros = []
    # Se mira también fuera de las carpetas de género, para avisar de lo que sobra
    for patron in ("*", "*/*", "*/*/**/*"):
        for ruta in entrada.glob(patron):
            if ruta.suffix.lower() != ".txt" or ruta.name.startswith("."):
                continue
            if ruta.parent.parent != entrada:
                raise ValueError(f"{ruta} no está en {entrada}/<genero>/")
            # Spark ignora sin avisar los ficheros que empiezan por "_"
            if ruta.name.startswith("_"):
                raise ValueError(f"El nombre de {ruta} no puede empezar por '_'")
            libros.append(ruta)
    libros.sort()
    if not libros:
        raise FileNotFoundError(f"No hay libros .txt en {entrada}/<genero>/")

    for libro in libros:
        contenido = libro.read_bytes()
        if not contenido:  # Spark no crea fila para un fichero vacío
            raise ValueError(f"El fichero {libro} está vacío")
        try:
            # Spark no falla con bytes inválidos: los sustituiría al leer
            contenido.decode("utf-8")
        except UnicodeDecodeError as error:
            raise ValueError(f"El fichero {libro} no es UTF-8 válido: {error}") from error
    return libros


def _sin_comodines(ruta):
    """Escapa la ruta: Spark trata [ ] { } * ? como comodines al leer."""
    return re.sub(r"([\\\[\]{}*?])", r"\\\1", str(ruta))


def _recuperar(salida):
    """Arregla lo que dejó en disco una ejecución cortada (p. ej. con kill -9)."""
    for apartada in salida.glob("_anterior_*"):
        dia = salida / f"fecha_carga={apartada.name.removeprefix('_anterior_')}"
        if dia.exists():
            shutil.rmtree(apartada)  # la nueva llegó a ponerse: sobra
        else:
            apartada.rename(dia)  # corte entre los renombrados: se restaura
    for sobrante in salida.glob("_nueva_*"):
        shutil.rmtree(sobrante)


def _sustituir(nueva, destino, apartada):
    """Pone la carpeta nueva en el lugar de la del día.

    Entre los dos renombrados no existe la carpeta del día. Si el proceso muere
    justo ahí, la anterior sigue en "apartada" y _recuperar la devuelve.
    """
    if destino.exists():
        destino.rename(apartada)
    try:
        nueva.rename(destino)
    except BaseException:
        if apartada.exists():
            apartada.rename(destino)
        raise
    # Si no se puede borrar, la carga ya es válida: se borrará en la siguiente
    shutil.rmtree(apartada, ignore_errors=True)


def _nombre_en_ruta(posicion):
    """Columna con un trozo de la ruta del fichero leído (-1 es el nombre)."""
    trozo = F.element_at(F.split(F.input_file_name(), "/"), posicion)
    # La ruta viene codificada (espacio = %20). url_decode convertiría además
    # el "+" en espacio, así que antes se protege
    return F.url_decode(F.regexp_replace(trozo, r"\+", "%2B"))


def leer_libros(spark, libros):
    """DataFrame con una fila por libro: genero, fichero y texto sin tocar."""
    # wholetext: el fichero entero en una fila, con sus saltos de línea
    textos = spark.read.text([_sin_comodines(l) for l in libros], wholetext=True)
    return textos.select(
        _nombre_en_ruta(-2).alias("genero"),
        _nombre_en_ruta(-1).alias("fichero"),
        F.col("value").alias("texto"),
    )


def ingerir_txt(entrada=ENTRADA, salida=SALIDA):
    """Guarda los libros en salida/fecha_carga=AAAA-MM-DD, una fila por libro.

    Devuelve la carga (id_carga, rows, size_bytes) y la carpeta escrita.
    """
    entrada = Path(entrada).resolve()
    salida = Path(salida).resolve()
    with registrar_carga(layer="dbo", step="ingest_txt", source="libros") as carga:
        # Primero, por si la ejecución anterior se cortó
        _recuperar(salida)
        libros = buscar_libros(entrada)
        destino = salida / f"fecha_carga={carga.load_date}"
        # Se escribe aparte. Spark ignora al leer lo que empieza por "_",
        # salvo que el nombre lleve "="
        nueva = salida / f"_nueva_{carga.load_date}_{carga.id_carga}"
        try:
            spark = SparkSession.builder.master("local[*]").appName("ingest_txt").getOrCreate()
            try:
                # Un solo fichero: para este volumen basta (con muchos GB habría
                # que repartirlo en varios). zstd: ocupa menos que snappy, la
                # compresión por defecto (se mide en comparativa.py)
                df = leer_libros(spark, libros).coalesce(1)
                df.write.option("compression", "zstd").parquet(str(nueva))
            finally:
                spark.stop()

            # Antes de tocar la carga anterior: están todos los libros, una vez
            partes = list(nueva.glob("*.parquet"))
            escritos = sorted(
                (fila["genero"], fila["fichero"])
                for parte in partes
                for fila in pq.read_table(parte, columns=["genero", "fichero"]).to_pylist()
            )
            if escritos != sorted((l.parent.name, l.name) for l in libros):
                raise RuntimeError(f"El Parquet no contiene los libros de {entrada}")

            carga.rows = len(escritos)
            carga.size_bytes = sum(parte.stat().st_size for parte in partes)
            _sustituir(nueva, destino, salida / f"_anterior_{carga.load_date}")
        finally:
            shutil.rmtree(nueva, ignore_errors=True)  # no queda nada si algo falla
    return carga, destino


if __name__ == "__main__":
    crear_tabla()
    carga, destino = ingerir_txt()
    print(
        f"Carga {carga.id_carga}: {carga.rows} libros, "
        f"{carga.size_bytes} bytes en {destino}"
    )
