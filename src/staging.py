"""Staging de los libros: de texto sin estructura a una fila por color encontrado.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/staging.py
"""
import csv
import re
import shutil
import sys
from pathlib import Path

import psycopg2
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import colors
from ingest_txt import RAIZ
from ingest_txt import SALIDA as DBO_LIBROS
from ingest_txt import _recuperar, _sin_comodines, _sustituir
from rutas import STAGING_LIBROS, ultima_carga
from tracking import crear_tabla, registrar_carga

# Hallazgos revisados a mano que no son la cosa de ese color
CORRECCIONES = RAIZ / "data" / "source" / "correcciones.csv"
COLUMNAS_CORRECCION = ["libro", "palabra", "color", "fragmento"]

# La marca de inicio puede ocupar una o dos líneas
INICIO = re.compile(r"^\*\*\* ?START OF[^\n]*?(\*\*\*[ \t]*$|\n[^\n]*\*\*\*[ \t]*$)", re.M)
FIN = re.compile(r"^\*\*\* ?END OF", re.M)
# Despedida antigua de Gutenberg, justo antes de la marca de fin
DESPEDIDA = re.compile(r"^End of (the )?Project Gutenberg.*\Z", re.M | re.S)


def quitar_gutenberg(texto):
    """Devuelve lo que hay entre las marcas, sin la cabecera ni la licencia."""
    texto = texto.replace("\r\n", "\n").lstrip("\ufeff")
    inicio = INICIO.search(texto)
    fin = FIN.search(texto, inicio.end()) if inicio else None
    if not fin:
        raise ValueError("faltan las marcas de inicio y fin de Gutenberg")
    return DESPEDIDA.sub("", texto[inicio.end():fin.start()])


def limpiar_libros(filas):
    """De las filas de DBO a (libro, genero, cuerpo). Nombra todos los que fallen."""
    libros, malos = [], []
    for fila in filas:
        try:
            cuerpo = quitar_gutenberg(fila["texto"])
        except ValueError:
            malos.append(f"{fila['genero']}/{fila['fichero']}")
            continue
        libros.append((Path(fila["fichero"]).stem, fila["genero"], cuerpo))
    if malos:
        raise ValueError(
            "Faltan las marcas de inicio y fin de Gutenberg en: " + ", ".join(sorted(malos))
        )
    return libros


def detectar_en_spark(spark, libros, id_carga):
    """DataFrame con una fila por hallazgo. El detector corre en Spark, por libro."""
    # Los procesos de Spark necesitan el detector para poder importarlo
    spark.sparkContext.addPyFile(colors.__file__)
    # Spark no admite la clase Hallazgo: se le pasan tuplas
    detectar = F.udf(
        lambda texto: [tuple(h) for h in colors.detectar(texto)],
        "array<struct<palabra:string,color:string,frase:string>>",
    )
    df = spark.createDataFrame(libros, "libro string, genero string, cuerpo string")
    return df.select(
        "libro", "genero", F.explode(detectar("cuerpo")).alias("h")
    ).select("libro", "genero", "h.*", F.lit(id_carga).alias("id_carga"))


def leer_correcciones(ruta):
    """Lista de (libro, palabra, color, fragmento de la frase)."""
    with open(ruta, encoding="utf-8", newline="") as fichero:
        lector = csv.DictReader(fichero)
        if lector.fieldnames != COLUMNAS_CORRECCION:
            raise ValueError(f"{ruta} debe tener las columnas {', '.join(COLUMNAS_CORRECCION)}")
        correcciones = [tuple(fila[c] for c in COLUMNAS_CORRECCION) for fila in lector]
    # Un fragmento vacío encajaría con todas las frases
    if not all(all(correccion) for correccion in correcciones):
        raise ValueError(f"{ruta} tiene alguna fila con datos vacíos")
    return correcciones


def corregir(hallazgos, correcciones, libros):
    """Quita los hallazgos corregidos. Solo cuentan las de los libros cargados.

    Si una no encaja con nada, ha cambiado el detector o el texto: es un error,
    porque podría estar volviendo a entrar lo que se quitó.
    """
    nombres = {libro for libro, _, _ in libros}
    correcciones = [c for c in correcciones if c[0] in nombres]
    if not correcciones:
        return hallazgos
    c = hallazgos.sparkSession.createDataFrame(
        correcciones, ", ".join(f"{columna} string" for columna in COLUMNAS_CORRECCION)
    )
    encaja = (
        (hallazgos.libro == c.libro)
        & (hallazgos.palabra == c.palabra)
        & (hallazgos.color == c.color)
        & hallazgos.frase.contains(c.fragmento)
    )
    sobran = c.join(hallazgos, encaja, "left_anti").collect()
    if sobran:
        raise ValueError(
            f"Hay {len(sobran)} correcciones que no encajan con ningún hallazgo. "
            f"La primera: {', '.join(sobran[0])}"
        )
    return hallazgos.join(c, encaja, "left_anti")


def generar_staging(entrada=DBO_LIBROS, salida=STAGING_LIBROS, correcciones=CORRECCIONES):
    """Procesa la última carga de DBO y la guarda en salida/fecha_carga=AAAA-MM-DD.

    Devuelve la carga (id_carga, rows, size_bytes) y la carpeta escrita.
    """
    entrada = Path(entrada).resolve()
    salida = Path(salida).resolve()
    with registrar_carga(layer="stg", step="staging", source="libros") as carga:
        _recuperar(salida)
        origen = ultima_carga(entrada)
        if origen is None:
            raise FileNotFoundError(
                f"No hay cargas de libros en {entrada}. Ejecuta antes: python src/ingest_txt.py"
            )
        destino = salida / f"fecha_carga={carga.load_date}"
        nueva = salida / f"_nueva_{carga.load_date}_{carga.id_carga}"
        try:
            spark = SparkSession.builder.master("local[*]").appName("staging").getOrCreate()
            try:
                filas = (
                    spark.read.parquet(_sin_comodines(origen))
                    .select("genero", "fichero", "texto")
                    .collect()
                )
                # Antes de escribir nada: a ningún libro le pueden faltar las marcas
                libros = limpiar_libros(filas)
                hallazgos = detectar_en_spark(spark, libros, carga.id_carga).cache()
                df = corregir(hallazgos, leer_correcciones(correcciones), libros).cache()
                esperadas = df.count()
                if not esperadas:
                    raise RuntimeError(f"No se ha encontrado ningún color en {origen}")
                # repartition (y no coalesce) para que la detección siga en paralelo
                df.repartition(1).write.option("compression", "zstd").parquet(str(nueva))
            finally:
                spark.stop()

            # Antes de tocar la carga anterior: están todas las filas
            partes = list(nueva.glob("*.parquet"))
            escritas = sum(pq.ParquetFile(parte).metadata.num_rows for parte in partes)
            if escritas != esperadas:
                raise RuntimeError(f"El Parquet tiene {escritas} filas y deberían ser {esperadas}")

            carga.rows = escritas
            carga.size_bytes = sum(parte.stat().st_size for parte in partes)
            _sustituir(nueva, destino, salida / f"_anterior_{carga.load_date}")
        finally:
            shutil.rmtree(nueva, ignore_errors=True)
    return carga, destino


def main():
    try:
        crear_tabla()
        carga, destino = generar_staging()
    except (OSError, ValueError, RuntimeError, psycopg2.Error) as error:
        sys.exit(f"Error: {error}")
    print(
        f"Carga {carga.id_carga}: {carga.rows} filas, "
        f"{carga.size_bytes} bytes en {destino}"
    )


if __name__ == "__main__":
    main()
