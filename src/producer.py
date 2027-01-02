"""Productor de Kafka: envía frases al topic.

Uso (con los servicios arrancados y tras 'source entorno.sh'):

    python src/producer.py                             # pide frases por consola
    python src/producer.py "El mar azul" --veces 50    # repite una frase
"""
import argparse
import sys

from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError

from mensajes import MensajeInvalido, configuracion_kafka, validar


def crear_productor(servidor, topic):
    """Devuelve un productor, tras comprobar que Kafka responde y el topic existe."""
    # Los límites de tiempo evitan que se quede colgado si algo falla
    productor = KafkaProducer(
        bootstrap_servers=servidor,
        acks="all",
        allow_auto_create_topics=False,
        bootstrap_timeout_ms=10000,
        max_block_ms=10000,
        request_timeout_ms=10000,
        delivery_timeout_ms=20000,
    )
    try:
        productor.partitions_for(topic)
    except KafkaTimeoutError as error:
        productor.close(timeout=5)
        raise RuntimeError(
            f"No se encuentra el topic '{topic}': no existe o Kafka no responde ({error})"
        ) from error
    return productor


def enviar(productor, topic, frase):
    """Envía una frase y espera la confirmación. Devuelve su offset."""
    datos = validar(frase).encode("utf-8")
    return productor.send(topic, datos).get(timeout=30).offset


def enviar_repetida(productor, topic, frase, veces):
    """Envía la misma frase varias veces e informa de cuántas se confirmaron."""
    confirmados = 0
    try:
        for _ in range(veces):
            offset = enviar(productor, topic, frase)
            confirmados += 1
    finally:
        # Aunque falle o se corte a medias, se sabe cuántos llegaron
        ultimo = f" (último offset {offset})" if confirmados else ""
        print(f"Confirmados {confirmados} de {veces} envíos{ultimo}.")


def enviar_desde_consola(productor, topic):
    """Pide frases hasta una línea vacía o Ctrl+D."""
    print("Escribe una frase por línea. Para terminar: línea vacía, Ctrl+D o Ctrl+C.")
    while True:
        print("> ", end="", flush=True)
        # Se leen bytes: así una línea que no sea UTF-8 la rechaza validar()
        linea = sys.stdin.buffer.readline()
        frase = linea.removesuffix(b"\n").removesuffix(b"\r")
        if not frase:
            if not linea:  # Ctrl+D no deja salto de línea
                print()
            return
        try:
            offset = enviar(productor, topic, frase)
        except MensajeInvalido as error:
            print(f"No se envía: {error}.", file=sys.stderr)
        else:
            print(f"Enviado (offset {offset}).")


def main():
    parser = argparse.ArgumentParser(description="Envía frases a Kafka.")
    parser.add_argument("frase", nargs="?", help="si no se indica, se piden por consola")
    parser.add_argument("--veces", type=int, help="repeticiones de la frase (por defecto 1)")
    argumentos = parser.parse_args()
    if argumentos.veces is not None and argumentos.frase is None:
        parser.error("--veces necesita una frase")
    veces = 1 if argumentos.veces is None else argumentos.veces
    if veces < 1:
        parser.error("--veces tiene que ser 1 o más")

    try:
        if argumentos.frase is not None:
            validar(argumentos.frase)  # antes de conectar
        servidor, topic = configuracion_kafka()
        productor = crear_productor(servidor, topic)
        try:
            if argumentos.frase is None:
                enviar_desde_consola(productor, topic)
            else:
                enviar_repetida(productor, topic, argumentos.frase, veces)
        finally:
            productor.close(timeout=5)
    except KeyboardInterrupt:
        print()
        # En el modo interactivo Ctrl+C es la forma normal de terminar
        if argumentos.frase is not None:
            sys.exit(130)
    except (MensajeInvalido, RuntimeError, KafkaError) as error:
        sys.exit(f"Error: {error}")


if __name__ == "__main__":
    main()
