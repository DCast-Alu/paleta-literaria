"""Pruebas del detector de colores. Python puro: no necesitan ningún servicio."""
import unicodedata

import pytest

from colors import COLORES, FORMAS, detectar, frases_de


def pares(texto):
    return [(h.palabra, h.color) for h in detectar(texto)]


# Texto de recuento conocido: cada línea comprueba una regla
TEXTO = (
    "Tenía los ojos negros.\r\n"          # orden directo
    "Sus NEGROS Ojos brillaban.\r\n"      # orden inverso y mayúsculas
    "El cielo, azul como nunca.\r\n"      # la coma corta
    "El azul del cielo era puro.\r\n"     # el artículo no se salta
    "Vio la casa\r\nblanca a lo lejos.\r\n"  # línea partida
    "Los _verdes_ campos.\r\n"            # cursiva
    "Miró el mar\r\n\r\nGris quedó todo.\r\n"  # el párrafo corta
    "Llevaba guantes amarillos viejos.\r\n"   # candidata a los dos lados
    "Era un verde azul rarísimo.\r\n"     # color junto a color
)


def test_texto_de_recuento_conocido():
    assert pares(TEXTO) == [
        ("ojos", "negro"),
        ("ojos", "negro"),
        ("casa", "blanco"),
        ("campos", "verde"),
        ("quedó", "gris"),
        ("guantes", "amarillo"),
        ("viejos", "amarillo"),
        ("rarísimo", "azul"),
    ]


def test_rosa_violeta_y_castano_tambien_son_cosas():
    assert pares("Una rosa blanca.") == [("rosa", "blanco")]
    assert pares("Violetas azules.") == [("violetas", "azul")]
    assert pares("Cabello castaño dorado.") == [("cabello", "castaño"), ("castaño", "dorado")]


@pytest.mark.parametrize("texto", [
    "Habló don Manuel Pardo ayer.", "EMILIA PARDO BAZÁN", "Vino, Pardo dijo.", "PARDO BAZÁN",
])
def test_pardo_como_apellido_no_es_un_color(texto):
    assert pares(texto) == []


def test_pardo_como_color_si_cuenta():
    assert pares("El sayo pardo.") == [("sayo", "pardo")]
    assert pares("Pardo sayo llevaba.") == [("sayo", "pardo")]  # mayúscula de inicio
    assert pares("Tierras Pardas.") == [("tierras", "pardo")]   # solo se filtra "Pardo"


@pytest.mark.parametrize("texto, esperado", [
    ("Las conchas de color rosa.", [("conchas", "rosa")]),
    ("Sus alas color de rosa.", [("alas", "rosa")]),
    ("Una cera color rosa.", [("cera", "rosa")]),
    ("El color verde.", []),
    ("El rubio color de la llama.", []),
])
def test_color_no_es_la_cosa(texto, esperado):
    assert pares(texto) == esperado


@pytest.mark.parametrize("texto, esperado", [
    ("De carne rosa.", [("carne", "rosa")]),
    ("Unas manchas violeta.", [("manchas", "violeta")]),
    ("Pelo castaño.", [("pelo", "castaño")]),
    ("Frescas rosas.", []),
    ("Una rosa pálida.", []),
    ("Gritaba Rosa.", []),
    ("Violeta parecía triste.", []),
    ("Un castaño seco.", []),
])
def test_rosa_violeta_y_castano_solo_con_la_cosa_delante(texto, esperado):
    assert pares(texto) == esperado


def test_palabra_y_color_concuerdan_en_numero():
    assert pares("En jaulas doradas animan la casa.") == [("jaulas", "dorado")]
    assert pares("Visten parda estameña.") == [("visten", "pardo"), ("estameña", "pardo")]
    assert pares("La rubia mies y un paraguas azul.") == [("mies", "rubio"), ("paraguas", "azul")]
    assert pares("El pelo gris y las nubes grises.") == [("pelo", "gris"), ("nubes", "gris")]


def test_la_frase_es_la_que_contiene_el_par():
    assert [h.frase for h in detectar("Llovía. La casa\nblanca y _sola_. Fin.")] == [
        "La casa blanca y sola."
    ]


@pytest.mark.parametrize("signo", [",", ".", ";", ":", "-", "—", "«", "»", "(", "¿", "!", "…", "'", "1"])
def test_cualquier_signo_corta(signo):
    assert pares(f"mar {signo} azul") == []


@pytest.mark.parametrize("intermedia", ["el", "de", "del", "muy", "y", "tan", "su"])
def test_las_palabras_funcionales_no_se_saltan(intermedia):
    assert pares(f"azul {intermedia} mar") == []
    assert pares(f"mar {intermedia} azul") == []


def test_cincuenta_frases_iguales_dan_cincuenta():
    assert pares("El mar azul.\n" * 50) == [("mar", "azul")] * 50
    assert sum(len(detectar("mar azul")) for _ in range(50)) == 50


def test_son_dieciseis_colores_con_sus_variantes():
    assert len(FORMAS) == 16
    for forma, color in COLORES.items():
        cosa = "cosas" if forma.endswith("s") and forma != "gris" else "cosa"
        # "rosas" y "violetas" son las flores
        esperado = [] if forma in ("rosas", "violetas") else [(cosa, color)]
        assert pares(f"{cosa} {forma}") == esperado
    for forma, color in [("rubias", "rubio"), ("castaños", "castaño"), ("marrones", "marrón"),
                         ("grises", "gris"), ("pardas", "pardo")]:
        assert COLORES[forma] == color


def test_la_palabra_se_guarda_como_esta_escrita_y_en_minusculas():
    assert pares("OJOS Verdes") == [("ojos", "verde")]


def test_tilde_escrita_como_caracter_aparte():
    assert pares(unicodedata.normalize("NFD", "corazón marrón")) == [("corazón", "marrón")]


def test_sin_texto_no_hay_hallazgos():
    assert pares("") == pares("  \n\n ") == []
    assert list(frases_de("Uno. Dos.")) == ["Uno.", "Dos."]
