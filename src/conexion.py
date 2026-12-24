"""Conexión a PostgreSQL con los datos de las variables de entorno."""
import os

import psycopg2

VARIABLES = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DB",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
)


def conectar():
    """Devuelve una conexión nueva a PostgreSQL. Quien la pide debe cerrarla."""
    faltan = [nombre for nombre in VARIABLES if not os.environ.get(nombre)]
    if faltan:
        raise RuntimeError(
            f"Faltan variables de entorno: {', '.join(faltan)}. "
            "Ejecuta antes 'source entorno.sh' en la carpeta del proyecto."
        )
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
