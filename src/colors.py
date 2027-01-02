"""Detector de colores: busca la palabra pegada a cada color, antes o después.

Es el mismo para los libros y para las frases sueltas. Python puro: recibe un
texto ya limpio y no depende de Spark ni de la base de datos.
"""
import re
import unicodedata
from typing import NamedTuple


def _oa(raiz):
    """Las cuatro variantes de un color que cambia de género y número."""
    return [raiz + final for final in ("o", "a", "os", "as")]


FORMAS = {
    "negro": _oa("negr"), "blanco": _oa("blanc"), "rojo": _oa("roj"),
    "verde": ["verde", "verdes"], "azul": ["azul", "azules"],
    "amarillo": _oa("amarill"), "gris": ["gris", "grises"], "rosa": ["rosa", "rosas"],
    "morado": _oa("morad"), "violeta": ["violeta", "violetas"],
    "dorado": _oa("dorad"), "plateado": _oa("platead"), "pardo": _oa("pard"),
    "marrón": ["marrón", "marrones", "marron"],
    "rubio": _oa("rubi"), "castaño": _oa("castañ"),
}
# De cada forma ("negras") a su color ("negro")
COLORES = {forma: color for color, formas in FORMAS.items() for forma in formas}
# Colores que también nombran una cosa (una flor, un árbol o su fruto). Junto a
# otro color cuentan como palabra: "rosa blanca" es (rosa, blanco)
AMBIGUOS = frozenset({"rosa", "violeta", "castaño"})

# Se usan igual en plural: "manchas violeta"
INVARIABLES = frozenset({"rosa", "violeta"})
# Terminan en -s pero son singulares (o valen para los dos números)
SINGULARES_EN_S = frozenset("""
mies cutis paraguas dios tos iris venus res mes gas as atlas oasis brindis crisis
éxtasis lunes martes miércoles jueves viernes lis anís compás interés país
""".split())
# No es una cosa: "conchas de color rosa" habla de las conchas
PALABRA_COLOR = frozenset({"color", "colores"})

# Artículos, preposiciones, pronombres, adverbios y verbos auxiliares: no son
# cosas que puedan tener un color. "á", "é", "ó" y "ú" son ortografía antigua
FUNCIONALES = frozenset("""
el la los las lo un una unos unas al del
a á ante bajo cabe con contra de desde durante en entre hacia hasta mediante para
por según segun sin so sobre tras
y e é o ó u ú ni que qué pero mas sino aunque porque pues si como cuando mientras
donde adonde conque
yo tú tu él ella ello ellos ellas nosotros vosotros usted ustedes me te se nos os
le les mí mi ti sí consigo conmigo contigo
mis tus su sus nuestro nuestra nuestros nuestras vuestro vuestra vuestros vuestras
mío mía míos mías tuyo tuya suyo suya suyos suyas
este esta estos estas ese esa esos esas aquel aquella aquellos aquellas esto eso
aquello éste ésta éstos éstas ése ésa aquél aquélla
quien quienes quién cual cuales cuál cuyo cuya cuyos cuyas cuanto cuanta cuantos
cuantas cuánto cuánta
algo alguien algún alguno alguna algunos algunas nada nadie ningún ninguno ninguna
cada todo toda todos todas
otro otra otros otras mismo misma mismos mismas tal tales tanto tanta tantos tantas
mucho mucha muchos muchas
poco poca pocos pocas varios varias demás cierto cierta ciertos ciertas cualquier
cualquiera ambos ambas
dos tres cuatro cinco seis siete ocho nueve diez cien mil
muy más tan no ya aún aun así también tampoco siempre nunca jamás ahora entonces
luego después antes bien mal
aquí allí allá acá ahí casi sólo solo apenas medio quizá quizás acaso además
todavía pronto tarde hoy ayer
cerca lejos dentro fuera arriba abajo encima debajo delante detrás menos
ser soy eres es somos sois son era eras éramos eran fui fuiste fue fué fuimos
fueron sido siendo sea seas sean será serán sería serían fuese fuesen
estar estoy estás está estamos están estaba estabas estaban estuvo estuvieron
estado esté estén estando
haber he has ha hemos han hay había habías habían hubo hubiera hubiese habrá habría
haya hayan habido
""".split())

# Marcas de cursiva, negrita y cabecera de los TXT
MARCAS = re.compile(r"[_=#]")
# Una frase acaba en . ! ? … si lo que sigue empieza por mayúscula
CORTE_FRASE = re.compile(r"(?<=[.!?…])[\"»”')\]]*\s+(?=[¿¡\"«“(\-—]*[A-ZÁÉÍÓÚÑ])")
# Una palabra (solo letras) o cualquier otro signo, que corta
TOKEN = re.compile(r"([^\W\d_]+)|\S")


class Hallazgo(NamedTuple):
    palabra: str  # en minúsculas, tal como está escrita
    color: str    # el color en masculino singular
    frase: str


def frases_de(texto):
    """Separa en párrafos (línea en blanco), une sus líneas y corta en frases."""
    # NFC: una tilde escrita como carácter aparte partiría la palabra
    texto = unicodedata.normalize("NFC", texto).replace("\r\n", "\n").replace("\r", "\n")
    texto = MARCAS.sub("", texto)
    for parrafo in re.split(r"\n[^\S\n]*\n", texto):
        parrafo = " ".join(parrafo.split())
        if parrafo:
            yield from CORTE_FRASE.split(parrafo)


def _tramos(frase):
    """Secuencias de palabras, como están escritas, sin ningún signo en medio."""
    tramo = []
    for encontrado in TOKEN.finditer(frase):
        if encontrado.group(1):
            tramo.append(encontrado.group(1))
        elif tramo:
            yield tramo
            tramo = []
    if tramo:
        yield tramo


def _es_candidata(palabra):
    if len(palabra) < 2 or palabra in FUNCIONALES or palabra in PALABRA_COLOR:
        return False
    return palabra not in COLORES or COLORES[palabra] in AMBIGUOS


def _es_apellido(forma, es_la_primera):
    """Pardo es también un apellido (Emilia Pardo Bazán).

    Lo es con mayúscula, salvo que solo la lleve por abrir la frase.
    """
    return forma == "PARDO" or (forma == "Pardo" and not es_la_primera)


def _concuerdan(palabra, forma_color):
    """Comprueba el número: en "jaulas doradas animan", "animan" no es la cosa."""
    if forma_color in INVARIABLES or palabra in SINGULARES_EN_S:
        return True
    color_plural = forma_color.endswith("s") and forma_color != "gris"
    return color_plural == palabra.endswith("s")


def _anterior(tramo, i):
    """Posición de la palabra de antes, saltando "color": conchas de color rosa.

    Puede ser -1 si no hay ninguna.
    """
    j = i - 1
    if j > 0 and tramo[j] == "de" and tramo[j - 1] in PALABRA_COLOR:
        j -= 1  # alas color de rosa
    if j >= 0 and tramo[j] in PALABRA_COLOR:
        j -= 1
        if j >= 0 and tramo[j] == "de":
            j -= 1
    return j


def detectar(texto):
    """Devuelve un Hallazgo por cada palabra pegada a un color.

    Si hay candidata a los dos lados del color, son dos hallazgos.
    """
    hallazgos = []
    for frase in frases_de(texto):
        for n_tramo, formas in enumerate(_tramos(frase)):
            tramo = [forma.lower() for forma in formas]
            for i, palabra in enumerate(tramo):
                color = COLORES.get(palabra)
                if color is None or _es_apellido(formas[i], n_tramo == i == 0):
                    continue
                # "rosa" y "violeta" suelen ser la flor o un nombre: son color en
                # "carne rosa", no en "frescas rosas" ni en "Rosa dormía"
                if color in INVARIABLES and formas[i] != color:
                    continue
                lados = [_anterior(tramo, i)]
                if color not in AMBIGUOS:
                    lados.append(i + 1)
                for j in lados:
                    if (
                        0 <= j < len(tramo)
                        and _es_candidata(tramo[j])
                        and _concuerdan(tramo[j], palabra)
                    ):
                        hallazgos.append(Hallazgo(tramo[j], color, frase))
    return hallazgos
