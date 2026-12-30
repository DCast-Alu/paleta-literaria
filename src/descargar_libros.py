"""Descarga de Project Gutenberg los libros del catálogo que falten.

Uso (tras 'source entorno.sh'):

    python src/descargar_libros.py

Ante la duda, error: un libro solo se guarda si está completo y es el del
catálogo. Los que ya están no se descargan ni se modifican, pero se validan.
Es un paso previo a DBO: no se registra en la tabla tracking.
"""
import csv
import http.client
import os
import re
import ssl
import sys
import tempfile
import time
import unicodedata
import urllib.error
import urllib.request
from pathlib import Path

# Rutas desde la raíz del proyecto, para que no dependan del directorio actual
RAIZ = Path(__file__).resolve().parent.parent
CATALOGO = RAIZ / "data" / "source" / "catalogo.csv"
DESTINO = RAIZ / "data" / "source" / "txt"

URL_BASE = "https://www.gutenberg.org"
AGENTE = "descargador-libros/1.0"  # genérico: sin datos personales
# Las columnas _gutenberg solo se rellenan si allí el título o el autor difieren
COLUMNAS = ["ebook", "genero", "fichero", "titulo", "autor", "traductor",
            "titulo_gutenberg", "autor_gutenberg"]

PAUSA = 5  # segundos entre dos peticiones
TIMEOUT = 60
ESPERAS = (10, 30)  # antes del segundo y del tercer intento


class AccesoRechazado(Exception):
    """El sitio no admite la descarga automática: no se hacen más peticiones."""


def leer_catalogo(catalogo):
    """Devuelve los libros del catálogo, comprobado entero antes de usarlo."""
    with open(catalogo, encoding="utf-8-sig", newline="") as f:
        lector = csv.DictReader(f, strict=True)
        if lector.fieldnames != COLUMNAS:
            raise ValueError(f"El catálogo debe tener las columnas {','.join(COLUMNAS)}")
        libros = list(lector)
    if not libros:
        raise ValueError("El catálogo está vacío")

    ids, rutas = set(), set()
    for numero, libro in enumerate(libros, start=2):
        donde = f"Catálogo, línea {numero}"
        # DictReader usa None cuando sobran o faltan campos
        if None in libro or None in libro.values():
            raise ValueError(f"{donde}: número de campos incorrecto")
        if not re.fullmatch(r"[1-9][0-9]*", libro["ebook"]):
            raise ValueError(f"{donde}: el id '{libro['ebook']}' no es un número")
        for columna in ("genero", "fichero"):
            nombre = libro[columna]
            # ingest_txt ignora lo que empieza por "." y rechaza lo que empieza por "_"
            if (not nombre or nombre.startswith((".", "_")) or ".." in nombre
                    or any(c in nombre for c in "/\\\0")):
                raise ValueError(f"{donde}: {columna} no válido: '{nombre}'")
        if not libro["fichero"].endswith(".txt"):
            raise ValueError(f"{donde}: el fichero debe acabar en .txt")
        if not _normalizar(libro["titulo"]) or not _normalizar(libro["autor"]):
            raise ValueError(f"{donde}: falta el título o el autor")

        # macOS no distingue mayúsculas en los nombres de fichero
        ruta = unicodedata.normalize("NFC", f"{libro['genero']}/{libro['fichero']}").casefold()
        if libro["ebook"] in ids:
            raise ValueError(f"{donde}: el id {libro['ebook']} está repetido")
        if ruta in rutas:
            raise ValueError(f"{donde}: la ruta {ruta} está repetida")
        ids.add(libro["ebook"])
        rutas.add(ruta)
    return libros


def _normalizar(texto):
    """Quita mayúsculas, tildes y puntuación para comparar títulos y autores."""
    sin_tildes = (c for c in unicodedata.normalize("NFKD", texto) if not unicodedata.combining(c))
    return " ".join(re.sub(r"[\W_]+", " ", "".join(sin_tildes).casefold()).split())


def _campo(cabecera, nombre):
    """Valor de una línea 'Nombre: valor', con sus continuaciones sangradas."""
    valores = re.findall(rf"^{nombre}:[ \t]*(.*(?:\n[ \t]+\S.*)*)", cabecera, re.MULTILINE)
    if len(valores) != 1:
        raise ValueError(f"la cabecera tiene {len(valores)} líneas '{nombre}:'")
    return " ".join(valores[0].split())


def validar(contenido, libro):
    """Lanza ValueError si los bytes no son el libro completo del catálogo."""
    try:
        texto = contenido.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise ValueError(f"no es UTF-8 válido: {error}") from error
    texto = texto.replace("\r\n", "\n")  # solo para comprobar: no se guarda así

    marcas = {
        tipo: list(re.finditer(
            rf"^\*\*\* ?{tipo} OF TH(?:E|IS) PROJECT GUTENBERG EBOOK\b.*\*\*\*[ \t]*$",
            texto, re.MULTILINE))
        for tipo in ("START", "END")
    }
    for tipo, encontradas in marcas.items():
        if len(encontradas) != 1:
            raise ValueError(f"hay {len(encontradas)} marcas '*** {tipo} OF' (¿está truncado?)")
    if marcas["START"][0].start() > marcas["END"][0].start():
        raise ValueError("la marca END está antes que la marca START")

    cabecera = texto[: marcas["START"][0].start()]
    ids = re.findall(r"\[(?:eBook|EBook|EText) #(\d+)\]", cabecera)
    if ids != [libro["ebook"]]:
        raise ValueError(f"se esperaba [eBook #{libro['ebook']}] y la cabecera tiene {ids}")

    campos = [
        ("Title", libro["titulo_gutenberg"] or libro["titulo"]),
        ("Author", libro["autor_gutenberg"] or libro["autor"]),
    ]
    if libro["traductor"]:
        campos.append(("Translator", libro["traductor"]))
    # Se informan todas las diferencias a la vez
    distintos = []
    for nombre, esperado in campos:
        real = _campo(cabecera, nombre)
        if _normalizar(real) != _normalizar(esperado):
            distintos.append(f"{nombre}: Gutenberg dice '{real}' y se esperaba '{esperado}'")
    if distintos:
        raise ValueError("; ".join(distintos))

    idioma = _campo(cabecera, "Language")
    if idioma != "Spanish":
        raise ValueError(f"el idioma es '{idioma}' y no 'Spanish'")


def _pedir(url, timeout):
    """Una petición. Devuelve los bytes tal como llegan."""
    peticion = urllib.request.Request(url, headers={"User-Agent": AGENTE})
    with urllib.request.urlopen(peticion, timeout=timeout) as respuesta:
        contenido = respuesta.read()
        anunciado = respuesta.headers.get("Content-Length")
    if anunciado is not None and int(anunciado) != len(contenido):
        raise http.client.IncompleteRead(contenido)
    return contenido


def descargar_url(url, pausa=PAUSA, timeout=TIMEOUT, esperar=time.sleep):
    """Pide la URL y reintenta solo si el error puede ser pasajero."""
    for intento in range(len(ESPERAS) + 1):
        ultimo = intento == len(ESPERAS)
        try:
            return _pedir(url, timeout)
        except urllib.error.HTTPError as error:
            error.close()
            if error.code == 403:
                raise AccesoRechazado(f"HTTP 403 en {url}") from error
            if error.code != 429 and error.code < 500:
                raise
            pedido = error.headers.get("Retry-After", "")
            espera = int(pedido) if pedido.isdigit() else 0
            # Si sigue pidiendo que paremos, o que esperemos mucho, se para
            if error.code == 429 and (ultimo or espera > 120):
                raise AccesoRechazado(f"HTTP 429 (demasiadas peticiones) en {url}") from error
            if ultimo:
                raise
        except (urllib.error.URLError, http.client.HTTPException, OSError) as error:
            # Un certificado no válido no se arregla reintentando
            if ultimo or isinstance(getattr(error, "reason", None), ssl.SSLCertVerificationError):
                raise
            espera = 0
        esperar(max(ESPERAS[intento], espera, pausa))


def guardar(contenido, ruta):
    """Escribe en un temporal que no es .txt y lo renombra al final."""
    ruta.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporal = tempfile.mkstemp(dir=ruta.parent, prefix=".descarga_", suffix=".part")
    try:
        with os.fdopen(descriptor, "wb") as f:
            f.write(contenido)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(temporal, 0o644)  # mkstemp lo crea solo para el propietario
        os.replace(temporal, ruta)
    finally:
        # Si se ha renombrado ya no existe; si algo falla (o Ctrl+C), se borra
        Path(temporal).unlink(missing_ok=True)


def descargar_libros(catalogo=CATALOGO, destino=DESTINO, url_base=URL_BASE,
                     pausa=PAUSA, timeout=TIMEOUT, esperar=time.sleep):
    """Descarga los libros que faltan y valida los que ya están.

    Devuelve (descargados, presentes, fallos); fallos es {ruta: motivo}.
    """
    descargados, presentes, fallos = [], [], {}
    pedidos = 0
    rechazo = None
    for libro in leer_catalogo(catalogo):
        nombre = f"{libro['genero']}/{libro['fichero']}"
        ruta = Path(destino) / nombre
        try:
            # lexists: un enlace roto tampoco se sobrescribe
            if os.path.lexists(ruta):
                validar(ruta.read_bytes(), libro)
                presentes.append(nombre)
                print(f"ya estaba   {nombre}", flush=True)
                continue
            if rechazo:
                raise AccesoRechazado(f"no se ha pedido tras el rechazo: {rechazo}")
            if pedidos:
                esperar(pausa)
            pedidos += 1
            url = f"{url_base}/cache/epub/{libro['ebook']}/pg{libro['ebook']}.txt"
            contenido = descargar_url(url, pausa, timeout, esperar)
            validar(contenido, libro)
            guardar(contenido, ruta)
            descargados.append(nombre)
            print(f"descargado  {nombre} ({len(contenido)} bytes)", flush=True)
        except Exception as error:  # un libro que falla no impide los demás
            if isinstance(error, AccesoRechazado):
                rechazo = rechazo or str(error)
            fallos[nombre] = f"eBook {libro['ebook']}: {error}"
            print(f"ERROR       {nombre}: {fallos[nombre]}", flush=True)
    return descargados, presentes, fallos


def main():
    try:
        descargados, presentes, fallos = descargar_libros()
    except KeyboardInterrupt:
        print("Interrumpido. Los libros ya guardados están completos.", file=sys.stderr)
        return 130
    print(f"\nDescargados: {len(descargados)}. Ya estaban: {len(presentes)}. "
          f"Con error: {len(fallos)}.")
    for nombre, motivo in fallos.items():
        print(f"  {nombre}: {motivo}", file=sys.stderr)
    return 1 if fallos else 0


if __name__ == "__main__":
    sys.exit(main())
