"""Pruebas del buscador. Usan un staging inventado: no necesitan ningún servicio."""
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

import buscar

SRC = Path(__file__).resolve().parent.parent / "src"

FILAS = (
    [("a", "novela", "ojos", "negro", "Ojos negros.")] * 7
    + [("b", "poesia", "ojo", "verde", "Ojo verde.")] * 4
    + [("b", "poesia", "luz", "verde", "Luz verde.")]
    + [("c", "terror", "luces", "rojo", "Luces rojas.")]
    + [("c", "terror", "corazones", "negro", "Corazones negros.")]
    + [("a", "novela", "corazón", "rojo", "Corazón rojo.")]
    + [("a", "novela", "mejillas", "rosa", "Mejillas rosa.")]
    + [("b", "poesia", "rosas", "blanco", "Rosas blancas.")]
)


@pytest.fixture
def carpeta(tmp_path):
    columnas = ["libro", "genero", "palabra", "color", "frase"]
    for fecha, filas in (("2000-01-01", FILAS[:1]), ("2000-01-02", FILAS)):
        destino = tmp_path / f"fecha_carga={fecha}"
        destino.mkdir()
        pd.DataFrame(filas, columns=columnas).to_parquet(destino / "parte.parquet")
    return tmp_path


def salida(capsys, carpeta, *argumentos):
    buscar.main(list(argumentos), carpeta)
    return capsys.readouterr().out


def lineas(texto):
    """Cada línea sin espacios repetidos, para comparar las tablas."""
    return [" ".join(linea.split()) for linea in texto.splitlines()]


@pytest.mark.parametrize("termino", ["ojos", "ojo", "OJOS"])
def test_paleta_agrupa_singular_y_plural(capsys, carpeta, termino):
    texto = lineas(salida(capsys, carpeta, termino))
    assert "Staging: fecha_carga=2000-01-02" in texto
    assert "total novela cuentos poesia terror" in texto
    assert texto.index("negro 7 7 0 0 0") < texto.index("verde 4 0 0 4 0")
    assert "TOTAL 11 7 0 4 0" in texto


@pytest.mark.parametrize("termino", ["luz", "luces", "corazón", "corazones"])
def test_plurales_que_cambian_la_raiz(capsys, carpeta, termino):
    assert "TOTAL 2" in "\n".join(lineas(salida(capsys, carpeta, termino)))


@pytest.mark.parametrize("termino", ["verde", "Verdes"])
def test_color_en_cualquier_variante(capsys, carpeta, termino):
    texto = lineas(salida(capsys, carpeta, termino))
    assert "ojo 4 0 0 4 0" in texto and "luz 1 0 0 1 0" in texto
    assert "TOTAL 5 0 0 5 0" in texto
    assert any("muy pocos casos" in linea for linea in texto)


def test_top_resume_el_resto(capsys, carpeta):
    texto = lineas(salida(capsys, carpeta, "negro", "--top", "1"))
    assert "ojo 7 7 0 0 0" in texto  # la palabra sale en singular
    assert "(otras 1) 1 0 0 0 1" in texto
    assert "TOTAL 8 7 0 0 1" in texto


def test_ambiguo_avisa_y_se_puede_forzar(capsys, carpeta):
    como_color = salida(capsys, carpeta, "rosa")
    assert "--como palabra" in como_color and "mejillas" in como_color
    como_palabra = salida(capsys, carpeta, "rosa", "--como", "palabra")
    assert "blanco 1 0 0 1 0" in lineas(como_palabra)
    # Un color que no nombra una cosa no tiene paleta
    verde = salida(capsys, carpeta, "verde", "--como", "palabra")
    assert "No hay ningún resultado" in verde and "no tiene paleta" in verde


def test_frases_con_su_libro_y_repartidas(capsys, carpeta):
    texto = salida(capsys, carpeta, "ojos", "--frases", "5")
    # Una por libro y sin repetir frase
    assert texto.count("- [") == 2
    assert "- [novela · a] (ojos / negro) Ojos negros." in texto
    assert "- [poesia · b] (ojo / verde) Ojo verde." in texto


def test_sin_resultados(capsys, carpeta):
    assert "No hay ningún resultado" in salida(capsys, carpeta, "submarino")


@pytest.mark.parametrize(
    "argumentos, mensaje",
    [(["dos palabras"], "una sola palabra"), (["ojos", "--como", "color"], "no es un color")],
)
def test_terminos_no_validos(carpeta, argumentos, mensaje):
    with pytest.raises(SystemExit, match=mensaje):
        buscar.main(argumentos, carpeta)


def test_sin_staging_dice_que_ejecutar(tmp_path):
    with pytest.raises(SystemExit, match="python src/staging.py"):
        buscar.main(["ojos"], tmp_path)


def test_no_arranca_spark_ni_postgres():
    codigo = "import sys, buscar; assert not {'pyspark', 'psycopg2'} & set(sys.modules)"
    subprocess.run([sys.executable, "-c", codigo], cwd=SRC, check=True)
