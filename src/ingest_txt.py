"""Carga de los libros TXT a DBO en Parquet, sin transformar el texto.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/ingest_txt.py
"""
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tracking import crear_tabla, registrar_carga

# Rutas desde la raíz del proyecto, para que no dependan del directorio actual
RAIZ = Path(__file__).resolve().parent.parent
ENTRADA = RAIZ / "data" / "source" / "txt"
SALIDA = RAIZ / "datalake" / "dbo" / "txt" / "fuente=libros"


def buscar_libros(entrada):
    """Devuelve los ficheros <genero>/*.txt y comprueba que se pueden cargar.

    Se comprueba antes de escribir para que un fichero malo no borre la carga
    anterior del mismo día.
    """
    # Spark ignora sin avisar los ficheros que empiezan por "." o "_"
    libros = sorted(
        ruta for ruta in entrada.glob("*/*.txt") if not ruta.name.startswith((".", "_"))
    )
    if not libros:
        raise FileNotFoundError(f"No hay libros .txt en {entrada}/<genero>/")

    for libro in libros:
        try:
            # Spark no falla con bytes inválidos: los sustituiría al leer
            libro.read_bytes().decode("utf-8")
        except UnicodeDecodeError as error:
            raise ValueError(f"El fichero {libro} no es UTF-8 válido: {error}") from error
    return libros


def _nombre_en_ruta(posicion):
    """Columna con un trozo de la ruta del fichero leído (-1 es el nombre)."""
    trozo = F.element_at(F.split(F.input_file_name(), "/"), posicion)
    # La ruta viene codificada (espacio = %20). url_decode convertiría además
    # el "+" en espacio, así que antes se protege
    return F.url_decode(F.regexp_replace(trozo, r"\+", "%2B"))


def ingerir_txt(entrada=ENTRADA, salida=SALIDA):
    """Guarda los libros en salida/fecha_carga=AAAA-MM-DD, una fila por libro.

    Devuelve la carga (id_carga, rows, size_bytes) y la carpeta escrita.
    """
    entrada = Path(entrada).resolve()
    with registrar_carga(layer="dbo", step="ingest_txt", source="libros") as carga:
        libros = buscar_libros(entrada)
        destino = Path(salida).resolve() / f"fecha_carga={carga.load_date}"

        spark = SparkSession.builder.master("local[*]").appName("ingest_txt").getOrCreate()
        try:
            # wholetext: el fichero entero en una fila, con sus saltos de línea
            textos = spark.read.text([str(libro) for libro in libros], wholetext=True)
            df = textos.select(
                _nombre_en_ruta(-2).alias("genero"),
                _nombre_en_ruta(-1).alias("fichero"),
                F.col("value").alias("texto"),
            )
            # overwrite solo borra la carpeta de este día
            df.write.mode("overwrite").parquet(str(destino))
        finally:
            spark.stop()

        carga.rows = len(libros)
        carga.size_bytes = sum(f.stat().st_size for f in destino.glob("*.parquet"))
    return carga, destino


if __name__ == "__main__":
    crear_tabla()
    carga, destino = ingerir_txt()
    print(
        f"Carga {carga.id_carga}: {carga.rows} libros, "
        f"{carga.size_bytes} bytes en {destino}"
    )
