"""Rutas del data lake que se comparten. Sin Spark, para que importarlo sea inmediato."""
import re
from pathlib import Path

STAGING_LIBROS = Path(__file__).resolve().parent.parent / "datalake" / "staging" / "libros"


def ultima_carga(carpeta):
    """Devuelve la carpeta fecha_carga=AAAA-MM-DD más reciente, o None."""
    cargas = [
        ruta for ruta in Path(carpeta).glob("fecha_carga=*")
        if ruta.is_dir() and re.fullmatch(r"fecha_carga=\d{4}-\d{2}-\d{2}", ruta.name)
    ]
    return max(cargas, default=None)
