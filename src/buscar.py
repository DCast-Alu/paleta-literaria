"""Consulta el staging de los libros, en los dos sentidos.

Uso:

    python src/buscar.py ojos                  # con qué colores aparece "ojos"
    python src/buscar.py verde                 # qué palabras aparecen en verde
    python src/buscar.py ojos --frases 5       # además, ejemplos con su libro
    python src/buscar.py rosa --como palabra   # fuerza el sentido de la búsqueda
"""
import argparse
import re
import sys
import unicodedata

import pandas as pd

from colors import AMBIGUOS, COLORES, FORMAS
from rutas import STAGING_LIBROS, ultima_carga

GENEROS = ["novela", "cuentos", "poesia", "terror"]
POCOS_CASOS = 10


def singular(palabra, vocabulario):
    """Devuelve el singular de un plural, solo si ese singular está en el vocabulario."""
    if len(palabra) < 3 or not palabra.endswith("s"):
        return palabra
    if palabra.endswith("ces") and palabra[:-3] + "z" in vocabulario:
        return palabra[:-3] + "z"  # luces -> luz
    if palabra.endswith("es"):
        raiz = palabra[:-2]
        if raiz and raiz[-1] in "lrndzjysx":
            con_tilde = re.sub(
                r"([aeiou])([lrndzjys])$",
                lambda m: "áéíóú"["aeiou".index(m[1])] + m[2],
                raiz,
            )
            sin_tilde = raiz.translate(str.maketrans("áéíóú", "aeiou"))
            # árboles -> árbol, corazones -> corazón, jóvenes -> joven
            for candidata in (raiz, con_tilde, sin_tilde):
                if candidata in vocabulario:
                    return candidata
    if palabra[-2] in "aeiouáéó" and palabra[:-1] in vocabulario:
        return palabra[:-1]  # ojos -> ojo
    return palabra


def leer_staging(carpeta):
    """Lee la última carga de staging. Devuelve (DataFrame, carpeta leída)."""
    origen = ultima_carga(carpeta)
    if origen is None:
        raise FileNotFoundError(
            f"No hay staging de libros en {carpeta}. Ejecuta antes: python src/staging.py"
        )
    return pd.read_parquet(origen, columns=["libro", "genero", "palabra", "color", "frase"]), origen


def filtrar(datos, termino, como):
    """Devuelve (filas encontradas con la columna 'grupo', formas buscadas)."""
    # El singular se calcula con las palabras del staging y la buscada
    vocabulario = set(datos["palabra"]) | {termino}
    grupos = {palabra: singular(palabra, vocabulario) for palabra in vocabulario}
    if como == "color":
        filas = datos[datos["color"] == COLORES[termino]]
        formas = FORMAS[COLORES[termino]]
    else:
        formas = sorted(p for p, grupo in grupos.items() if grupo == grupos[termino])
        filas = datos[datos["palabra"].isin(formas)]
    return filas.assign(grupo=filas["palabra"].map(grupos)), formas


def tabla(filas, columna, top):
    """Recuento por 'columna' y género, de más a menos, con una fila de totales."""
    cuenta = pd.crosstab(filas[columna], filas["genero"])
    generos = GENEROS + sorted(set(cuenta.columns) - set(GENEROS))
    cuenta = cuenta.reindex(columns=generos, fill_value=0)
    cuenta.insert(0, "total", cuenta.sum(axis=1))
    # Con el mismo total, por orden alfabético
    cuenta = cuenta.sort_index().sort_values("total", ascending=False, kind="stable")
    totales = cuenta.sum()
    resto = cuenta.iloc[top:] if top else cuenta.iloc[:0]
    if top:
        cuenta = cuenta.iloc[:top]
    if len(resto):
        cuenta.loc[f"(otras {len(resto)})"] = resto.sum()
    cuenta.loc["TOTAL"] = totales
    cuenta.index.name = cuenta.columns.name = None
    return cuenta.to_string()


def ejemplos(filas, cuantos):
    """Elige frases repartidas entre libros (siempre las mismas)."""
    filas = filas.drop_duplicates(["libro", "genero", "frase"])
    filas = filas.sort_values(["genero", "libro", "frase"])
    turno = filas.groupby(["genero", "libro"]).cumcount()
    return filas.assign(turno=turno).sort_values("turno", kind="stable").head(cuantos)


def informe(datos, termino, como=None, frases=0, top=20):
    """Texto con el resultado de la búsqueda."""
    es_color = termino in COLORES
    como = como or ("color" if es_color else "palabra")
    filas, formas = filtrar(datos, termino, como)
    lineas = []
    if como == "color":
        titulo = f"Color «{COLORES[termino]}» (formas: {', '.join(formas)})"
    else:
        titulo = f"Palabra «{termino}» (formas: {', '.join(formas)})"
    lineas.append(titulo)

    if es_color and COLORES[termino] in AMBIGUOS and como == "color":
        lineas.append(
            f"Aviso: «{termino}» también puede ser una cosa. "
            f"Para buscarla así: --como palabra"
        )
    if filas.empty:
        lineas.append("No hay ningún resultado en el staging.")
        if es_color and como == "palabra" and COLORES[termino] not in AMBIGUOS:
            lineas.append(
                f"«{termino}» está en la lista de colores, y el detector no guarda un color "
                f"como palabra de otro: no tiene paleta. Para verlo como color: --como color"
            )
        return "\n".join(lineas)

    lineas.append("")
    lineas.append(tabla(filas, "grupo", top) if como == "color" else tabla(filas, "color", 0))
    if len(filas) < POCOS_CASOS:
        lineas.append(f"\nAviso: hay muy pocos casos ({len(filas)}); no bastan para comparar.")
    if frases:
        lineas.append("\nEjemplos:")
        for fila in ejemplos(filas, frases).itertuples():
            lineas.append(
                f"- [{fila.genero} · {fila.libro}] ({fila.palabra} / {fila.color}) {fila.frase}"
            )
    return "\n".join(lineas)


def _positivo(texto):
    numero = int(texto)
    if numero < 0:
        raise argparse.ArgumentTypeError("no puede ser negativo")
    return numero


def main(argumentos=None, carpeta=STAGING_LIBROS):
    analizador = argparse.ArgumentParser(description="Busca una palabra o un color en los libros.")
    analizador.add_argument("termino", help="una palabra (ojos) o un color (verde)")
    analizador.add_argument("--como", choices=["palabra", "color"], help="fuerza el sentido")
    analizador.add_argument("--frases", type=_positivo, default=0, metavar="N", help="ejemplos")
    analizador.add_argument(
        "--top", type=_positivo, default=20, metavar="N",
        help="palabras que se muestran de un color (0: todas)",
    )
    opciones = analizador.parse_args(argumentos)
    termino = unicodedata.normalize("NFC", opciones.termino).strip().lower()
    if not re.fullmatch(r"[^\W\d_]+", termino):
        sys.exit("Error: escribe una sola palabra, sin espacios, cifras ni signos.")
    if opciones.como == "color" and termino not in COLORES:
        sys.exit(f"Error: «{termino}» no es un color de la lista: {', '.join(FORMAS)}.")
    try:
        datos, origen = leer_staging(carpeta)
    except (OSError, ValueError) as error:
        sys.exit(f"Error: {error}")
    print(f"Staging: {origen.name}")
    print(informe(datos, termino, opciones.como, opciones.frases, opciones.top))


if __name__ == "__main__":
    main()
