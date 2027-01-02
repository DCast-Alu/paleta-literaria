"""Lo común al productor y al consumidor: configuración y validación."""
import os

# Límite que indicó el profesor. Son caracteres, no bytes
MAXIMO_CARACTERES = 8000


class MensajeInvalido(ValueError):
    """El mensaje no se puede guardar."""


def configuracion_kafka():
    """Devuelve (servidor, topic) a partir de las variables de entorno."""
    variables = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC")
    faltan = [nombre for nombre in variables if not os.environ.get(nombre)]
    if faltan:
        raise RuntimeError(
            f"Faltan variables de entorno: {', '.join(faltan)}. "
            "Ejecuta antes 'source entorno.sh' en la carpeta del proyecto."
        )
    return tuple(os.environ[nombre] for nombre in variables)


def validar(mensaje):
    """Comprueba un mensaje (bytes o str) y devuelve su texto, sin modificarlo.

    Los errores no incluyen el mensaje: se guardan en tracking, que tampoco
    admite el carácter NUL.
    """
    if mensaje is None:
        raise MensajeInvalido("el mensaje es nulo")
    try:
        # Un str también puede traer caracteres sueltos que no son UTF-8
        if isinstance(mensaje, str):
            mensaje = mensaje.encode("utf-8")
        texto = mensaje.decode("utf-8")
    except UnicodeError as error:
        raise MensajeInvalido("el mensaje no es UTF-8 válido") from error
    if not texto.strip():
        raise MensajeInvalido("el mensaje está vacío o solo tiene espacios")
    if "\x00" in texto:  # PostgreSQL no lo admite en una columna TEXT
        raise MensajeInvalido("el mensaje contiene el carácter NUL")
    if len(texto) > MAXIMO_CARACTERES:
        raise MensajeInvalido(
            f"el mensaje tiene {len(texto)} caracteres (máximo {MAXIMO_CARACTERES})"
        )
    return texto
