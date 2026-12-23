"""Pruebas de la fase F0: Spark, Kafka y PostgreSQL funcionan.

Antes de ejecutarlas:  docker compose up -d  y  source entorno.sh
Si falta algo, las pruebas fallan (no se saltan).
"""
import os
import uuid

import psycopg2
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from pyspark.sql import SparkSession


def test_spark_cuenta_y_parquet(tmp_path):
    spark = SparkSession.builder.master("local[2]").appName("prueba_entorno").getOrCreate()
    try:
        df = spark.createDataFrame([("ojos", "negros"), ("cielo", "azul")], ["palabra", "color"])
        assert df.count() == 2

        # Escribir en Parquet y volver a leer: deben salir las mismas filas
        ruta = str(tmp_path / "prueba.parquet")
        df.write.parquet(ruta)
        leido = spark.read.parquet(ruta)
        assert sorted(leido.collect()) == sorted(df.collect())
    finally:
        spark.stop()


def test_kafka_topic_y_mensaje():
    servidor = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    admin = KafkaAdminClient(bootstrap_servers=servidor)
    temporal = f"prueba_{uuid.uuid4().hex}"  # así no ensuciamos el topic real
    try:
        assert os.environ["KAFKA_TOPIC"] in admin.list_topics()

        admin.create_topics([NewTopic(name=temporal, num_partitions=1, replication_factor=1)])
        try:
            mensaje = "el mar azul".encode("utf-8")
            productor = KafkaProducer(bootstrap_servers=servidor)
            productor.send(temporal, mensaje).get(timeout=10)
            productor.close()

            consumidor = KafkaConsumer(
                temporal,
                bootstrap_servers=servidor,
                auto_offset_reset="earliest",  # leer desde el principio
                consumer_timeout_ms=10000,     # dejar de esperar a los 10 s
            )
            recibidos = []
            for registro in consumidor:
                recibidos.append(registro.value)
                break
            consumidor.close()
            assert recibidos == [mensaje]
        finally:
            admin.delete_topics([temporal])
    finally:
        admin.close()


def test_postgres_version_16():
    conexion = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    try:
        with conexion.cursor() as cursor:
            cursor.execute("SELECT version()")
            version = cursor.fetchone()[0]
        assert version.startswith("PostgreSQL 16")
    finally:
        conexion.close()
