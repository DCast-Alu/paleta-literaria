"""Compara TXT y Parquet (único o particionado, varias compresiones).

Cada medida es una fila de tracking (layer "comparativa") y la tabla final
se calcula con SQL sobre esas filas.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/comparativa.py

No lee ni escribe datalake/: trabaja en una carpeta temporal que se borra al acabar.
"""
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from conexion import conectar
from ingest_txt import ENTRADA, _sin_comodines, buscar_libros, leer_libros
from tracking import crear_tabla, registrar_carga

# formato -> (disposición de los ficheros, compresión)
FORMATOS = {
    "txt": ("txt", None),
    "parquet_unico_snappy": ("unico", "snappy"),  # snappy: la de Spark por defecto
    "parquet_unico_zstd": ("unico", "zstd"),  # la que usa la carga a DBO
    "parquet_unico_gzip": ("unico", "gzip"),
    "parquet_particionado_snappy": ("particionado", "snappy"),
    "parquet_particionado_zstd": ("particionado", "zstd"),
}
OPERACIONES = ("escribir", "leer_todo", "leer_genero")
GENERO = "poesia"  # el género que se usa en "leer_genero"
REPETICIONES = 6  # tantas como formatos: cada uno empieza una vez


def escribir(df, formato, ruta):
    """Guarda el DataFrame de libros en la carpeta "ruta" con el formato pedido."""
    disposicion, compresion = FORMATOS[formato]
    if disposicion == "txt":
        # El formato texto de Spark solo admite una columna de datos: genero y
        # fichero tienen que ir en los nombres de carpeta. Así queda un fichero
        # por libro, como en el origen. Si se particionara solo por genero,
        # varios libros acabarían pegados en un fichero y no se podrían separar.
        # Spark añade un salto de línea al final de cada fila.
        df.select("texto", "genero", "fichero").write.partitionBy("genero", "fichero").text(str(ruta))
    elif disposicion == "unico":
        # coalesce(1): una sola tarea y, por tanto, un solo fichero
        df.coalesce(1).write.option("compression", compresion).parquet(str(ruta))
    else:
        # Una carpeta por género
        df.write.partitionBy("genero").option("compression", compresion).parquet(str(ruta))


def leer(spark, formato, ruta):
    """DataFrame con lo guardado. Spark todavía no lee el contenido de los libros."""
    ruta = _sin_comodines(ruta)
    if formato == "txt":
        return spark.read.text(ruta, wholetext=True)
    return spark.read.parquet(ruta)


def leer_entero(df):
    """Obliga a Spark a leer todas las columnas de todas las filas.

    El formato "noop" recibe los datos y los descarta. Un count() no serviría:
    en Parquet puede contar las filas sin leer el texto.
    """
    df.write.format("noop").mode("overwrite").save()


def bytes_de_datos(carpeta):
    """Suma el tamaño de los ficheros de datos (sin los .crc ni _SUCCESS)."""
    return sum(
        f.stat().st_size
        for f in Path(carpeta).rglob("*")
        if f.is_file() and not f.name.startswith((".", "_"))
    )


def comprobar(spark, formato, ruta, originales):
    """Lanza un error si lo guardado no es idéntico a los libros originales."""
    filas = leer(spark, formato, ruta).collect()
    leidos = {}
    for fila in filas:
        if formato == "txt":
            # Se quita el salto de línea que añadió Spark (tiene que estar)
            valor = fila["value"]
            texto = valor[:-1] if valor.endswith("\n") else None
        else:
            texto = fila["texto"]
        leidos[(fila["genero"], fila["fichero"])] = texto
    if len(filas) != len(originales) or leidos != originales:
        raise RuntimeError(f"Lo leído en formato {formato} no coincide con los libros originales")


def medir(ids, step, operacion, filas, tamano):
    """Ejecuta la operación y la registra en tracking.

    Con ids=None no registra nada (calentamiento). "tamano" es una función,
    porque al escribir el tamaño no se sabe hasta que termina la operación.
    """
    if ids is None:
        operacion()
        return
    with registrar_carga(layer="comparativa", step=step, source="libros") as carga:
        ids.append(carga.id_carga)
        operacion()
        # Mirar el tamaño de unas decenas de ficheros cuesta menos de 1 ms
        carga.rows = filas
        carga.size_bytes = tamano()


def vuelta(spark, df, carpeta, formatos, originales, ids):
    """Una repetición: las tres operaciones con todos los formatos, en ese orden."""
    rutas = {formato: carpeta / formato for formato in formatos}
    libros_genero = sum(genero == GENERO for genero, _ in originales)

    for formato in formatos:
        ruta = rutas[formato]
        medir(
            ids, f"escribir_{formato}",
            lambda: escribir(df, formato, ruta),
            len(originales), lambda: bytes_de_datos(ruta),
        )
    for formato in formatos:
        ruta = rutas[formato]
        total = bytes_de_datos(ruta)  # se calcula antes para no contarlo en el tiempo
        medir(
            ids, f"leer_todo_{formato}",
            lambda: leer_entero(leer(spark, formato, ruta)),
            len(originales), lambda: total,
        )
    for formato in formatos:
        ruta = rutas[formato]
        # En las disposiciones por carpetas, el filtro solo abre las del género.
        # En el fichero único hay que abrir el fichero entero y filtrar dentro.
        leidos = ruta if FORMATOS[formato][0] == "unico" else ruta / f"genero={GENERO}"
        total = bytes_de_datos(leidos)
        medir(
            ids, f"leer_genero_{formato}",
            lambda: leer_entero(leer(spark, formato, ruta).where(F.col("genero") == GENERO)),
            libros_genero, lambda: total,
        )
    for formato in formatos:
        comprobar(spark, formato, rutas[formato], originales)


def resumen(ids, bytes_originales):
    """Saca de tracking una fila por medida, solo con las cargas de "ids"."""
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            cursor.execute(
                """
                SELECT step,
                       COUNT(*) AS veces,
                       MAX(rows) AS libros,
                       MAX(size_bytes) AS bytes,
                       (100.0 * MAX(size_bytes) / %s)::float AS porcentaje,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY segundos) AS mediana,
                       MIN(segundos) AS minimo,
                       MAX(segundos) AS maximo
                FROM (
                    SELECT step, rows, size_bytes,
                           EXTRACT(EPOCH FROM end_date - start_date)::float AS segundos
                    FROM tracking
                    WHERE id_carga = ANY(%s) AND status = 'ok'
                ) AS medidas
                GROUP BY step
                ORDER BY MIN(array_position(%s, step))
                """,
                (
                    bytes_originales,
                    ids,
                    [f"{o}_{f}" for o in OPERACIONES for f in FORMATOS],
                ),
            )
            columnas = [columna.name for columna in cursor.description]
            return [dict(zip(columnas, fila)) for fila in cursor.fetchall()]
    finally:
        conexion.close()


def comparar(entrada=ENTRADA, repeticiones=REPETICIONES, base_temporal=None):
    """Hace todas las medidas y devuelve (filas del resumen, bytes originales).

    base_temporal es la carpeta donde crear la temporal (None: la del sistema).
    """
    if repeticiones < 1:
        raise ValueError("Hace falta al menos una repetición")
    libros = buscar_libros(Path(entrada).resolve())
    originales = {(l.parent.name, l.name): l.read_bytes().decode("utf-8") for l in libros}
    if not any(genero == GENERO for genero, _ in originales):
        raise ValueError(f"No hay libros del género {GENERO} en {entrada}")
    bytes_originales = sum(l.stat().st_size for l in libros)
    ids = []

    # La carpeta temporal se borra al salir del "with", también si algo falla
    with tempfile.TemporaryDirectory(prefix="comparativa_", dir=base_temporal) as temporal:
        spark = (
            SparkSession.builder.master("local[*]")
            .appName("comparativa")
            # Los nombres de carpeta se leen siempre como texto
            .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
            .getOrCreate()
        )
        try:
            # El origen se deja en memoria antes de medir nada
            df = leer_libros(spark, libros).cache()
            df.count()

            # Calentamiento: una vuelta completa sin registrar
            formatos = list(FORMATOS)
            vuelta(spark, df, Path(temporal) / "calentamiento", formatos, originales, None)

            for n in range(repeticiones):
                # En cada repetición empieza un formato distinto
                giro = n % len(formatos)
                orden = formatos[giro:] + formatos[:giro]
                vuelta(spark, df, Path(temporal) / f"rep{n}", orden, originales, ids)
        finally:
            spark.stop()

    return resumen(ids, bytes_originales), bytes_originales


def mostrar(filas, bytes_originales):
    """Escribe la tabla por pantalla."""
    print(f"\nTXT original: {bytes_originales} bytes. Tiempos en segundos.\n")
    print(
        f"{'medida':<40}{'veces':>6}{'libros':>7}{'bytes':>10}{'% orig.':>9}"
        f"{'mediana':>9}{'mín.':>8}{'máx.':>8}"
    )
    for f in filas:
        print(
            f"{f['step']:<40}{f['veces']:>6}{f['libros']:>7}{f['bytes']:>10}{f['porcentaje']:>9.1f}"
            f"{f['mediana']:>9.3f}{f['minimo']:>8.3f}{f['maximo']:>8.3f}"
        )


if __name__ == "__main__":
    crear_tabla()
    mostrar(*comparar())
