"""Pruebas de la descarga de libros, contra un servidor local.

Nunca se conecta con Gutenberg, no espera de verdad y no necesita servicios.
"""
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import descargar_libros as dl

CABECERA = "ebook,genero,fichero,titulo,autor,traductor,titulo_gutenberg,autor_gutenberg\n"


def texto_libro(ebook, titulo="Título", autor="Autora Pérez", traductor="", idioma="Spanish"):
    lineas = [
        f"The Project Gutenberg eBook of {titulo}", "",
        f"Title: {titulo}", "", f"Author: {autor}", "",
        *([f"Translator: {traductor}", ""] if traductor else []),
        f"Release date: May 1, 2005 [eBook #{ebook}]", "",
        f"Language: {idioma}", "",
        f"*** START OF THE PROJECT GUTENBERG EBOOK {titulo.upper()} ***", "",
        "La niña miró el cielo azul.", "",
        f"*** END OF THE PROJECT GUTENBERG EBOOK {titulo.upper()} ***", "",
        "Licencia.", "",
    ]
    # Con BOM y CRLF, para comprobar que se guardan los bytes exactos
    return "\r\n".join(lineas).encode("utf-8-sig")


class Servidor(ThreadingHTTPServer):
    """respuestas: {id: [(estado, cuerpo, cabeceras), ...]}; la última se repite."""

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Manejador)
        self.respuestas = {}
        self.peticiones = []  # (id, User-Agent)

    def poner(self, ebook, *respuestas):
        self.respuestas[str(ebook)] = [
            (200, r, {}) if isinstance(r, bytes) else r for r in respuestas
        ]


class Manejador(BaseHTTPRequestHandler):
    def do_GET(self):
        ebook = self.path.split("/")[-2]
        assert self.path == f"/cache/epub/{ebook}/pg{ebook}.txt"
        self.server.peticiones.append((ebook, self.headers["User-Agent"]))
        cola = self.server.respuestas.get(ebook, [(404, b"", {})])
        estado, cuerpo, cabeceras = cola.pop(0) if len(cola) > 1 else cola[0]
        self.send_response(estado)
        for nombre, valor in {"Content-Length": str(len(cuerpo)), **cabeceras}.items():
            self.send_header(nombre, valor)
        self.end_headers()
        self.wfile.write(cuerpo)

    def log_message(self, *argumentos):
        pass


@pytest.fixture
def servidor(monkeypatch):
    # Que un proxy del entorno no intercepte las peticiones locales
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with Servidor() as s:
        hilo = threading.Thread(target=s.serve_forever, args=(0.01,))
        hilo.start()
        yield s
        s.shutdown()
        hilo.join()


def catalogo(tmp_path, *filas):
    ruta = tmp_path / "catalogo.csv"
    ruta.write_text(CABECERA + "".join(f + "\n" for f in filas), encoding="utf-8")
    return ruta


def fila(ebook, nombre=None):
    return f"{ebook},novela,{nombre or f'l{ebook}'}.txt,Título,Autora Pérez,,,"


def ejecutar(tmp_path, servidor, *filas):
    esperas = []
    resultado = dl.descargar_libros(
        catalogo(tmp_path, *filas), tmp_path / "txt",
        f"http://127.0.0.1:{servidor.server_port}", pausa=2, timeout=5,
        esperar=esperas.append,
    )
    return (*resultado, esperas)


def en_disco(tmp_path):
    """Todo lo que hay en la carpeta de libros, temporales incluidos."""
    return sorted(
        p.relative_to(tmp_path / "txt").as_posix()
        for p in (tmp_path / "txt").rglob("*") if p.is_file()
    )


def test_guarda_los_bytes_exactos_y_no_repite_la_peticion(tmp_path, servidor):
    servidor.poner(1, texto_libro(1))
    servidor.poner(2, texto_libro(2))

    descargados, presentes, fallos, esperas = ejecutar(tmp_path, servidor, fila(1), fila(2))

    assert (len(descargados), presentes, fallos) == (2, [], {})
    assert (tmp_path / "txt/novela/l1.txt").read_bytes() == texto_libro(1)
    assert en_disco(tmp_path) == ["novela/l1.txt", "novela/l2.txt"]
    assert esperas == [2]  # una pausa entre las dos peticiones
    assert {agente for _, agente in servidor.peticiones} == {dl.AGENTE}

    servidor.peticiones.clear()
    descargados, presentes, fallos, esperas = ejecutar(tmp_path, servidor, fila(1), fila(2))
    assert (descargados, len(presentes), fallos, esperas) == ([], 2, {}, [])
    assert servidor.peticiones == []


def test_presente_no_valido_no_se_sobrescribe(tmp_path, servidor):
    servidor.poner(1, texto_libro(1))
    ruta = tmp_path / "txt/novela/l1.txt"
    ruta.parent.mkdir(parents=True)
    ruta.write_bytes(b"a medias")

    _, _, fallos, _ = ejecutar(tmp_path, servidor, fila(1))

    assert list(fallos) == ["novela/l1.txt"]
    assert ruta.read_bytes() == b"a medias"
    assert servidor.peticiones == []


BUENO = texto_libro(17340)


@pytest.mark.parametrize("cuerpo, mensaje", [
    (BUENO[: BUENO.index(b"*** END")], "END OF"),
    (BUENO.replace(b"*** START", b"*** OTRA"), "START OF"),
    (texto_libro(1734), "eBook #17340"),
    (texto_libro(173400), "eBook #17340"),
    (texto_libro(17340, titulo="Título segunda parte"), "Title"),
    (texto_libro(17340, autor="Otro Autor"), "Author"),
    (texto_libro(17340, idioma="English"), "idioma"),
    (BUENO.replace("niña".encode(), "niña".encode("latin-1")), "UTF-8"),
    (b"<html>error</html>", "START OF"),
])
def test_no_se_guarda_un_libro_dudoso(tmp_path, servidor, cuerpo, mensaje):
    servidor.poner(17340, cuerpo)

    _, _, fallos, _ = ejecutar(tmp_path, servidor, fila(17340))

    assert mensaje in fallos["novela/l17340.txt"]
    assert not (tmp_path / "txt").exists()


def test_titulo_y_autor_toleran_tildes_y_puntuacion(tmp_path, servidor):
    servidor.poner(1, texto_libro(1, titulo="TITULO.", autor="autora perez"))
    assert ejecutar(tmp_path, servidor, fila(1))[2] == {}


@pytest.mark.parametrize("real, gutenberg, error", [
    # Con las columnas _gutenberg rellenas se compara con ellas
    (("Título: subtítulo", "condesa de Autora Pérez"),
     ("Título: subtítulo", "condesa de Autora Pérez"), None),
    # Otro título u otro autor se sigue rechazando
    (("Otro libro", "condesa de Autora Pérez"),
     ("Título: subtítulo", "condesa de Autora Pérez"), "se esperaba 'Título: subtítulo'"),
    (("Título: subtítulo", "Otro Autor"),
     ("Título: subtítulo", "condesa de Autora Pérez"), "se esperaba 'condesa de Autora Pérez'"),
    # Rellena, ya no vale el dato de la columna normal
    (("Título", "Autora Pérez"), ("Título: subtítulo", ""), "se esperaba 'Título: subtítulo'"),
    # Vacías, se usan titulo y autor
    (("Título", "Autora Pérez"), ("", ""), None),
    (("Título: subtítulo", "Autora Pérez"), ("", ""), "se esperaba 'Título'"),
])
def test_columnas_gutenberg(tmp_path, servidor, real, gutenberg, error):
    servidor.poner(1, texto_libro(1, titulo=real[0], autor=real[1]))
    registro = "1,novela,a.txt,Título,Autora Pérez,," + ",".join(gutenberg)

    fallos = ejecutar(tmp_path, servidor, registro)[2]

    if error:
        assert error in fallos["novela/a.txt"]
        assert not (tmp_path / "txt").exists()
    else:
        assert fallos == {}


def test_traductor(tmp_path, servidor):
    filas = "1,terror,a.txt,Título,Autora Pérez,N. Tasin,,"
    servidor.poner(1, texto_libro(1, traductor="Otra Persona"))
    assert "Translator" in ejecutar(tmp_path, servidor, filas)[2]["terror/a.txt"]
    servidor.poner(1, texto_libro(1, traductor="N. Tasin"))
    assert ejecutar(tmp_path, servidor, filas)[2] == {}


def test_respuesta_cortada_se_reintenta_y_no_se_guarda(tmp_path, servidor):
    # El servidor anuncia más bytes de los que envía
    servidor.poner(1, (200, texto_libro(1), {"Content-Length": "100000"}))

    _, _, fallos, esperas = ejecutar(tmp_path, servidor, fila(1))

    assert "IncompleteRead" in fallos["novela/l1.txt"]
    assert (len(servidor.peticiones), esperas) == (3, list(dl.ESPERAS))
    assert not (tmp_path / "txt").exists()


def test_404_no_se_reintenta_y_no_impide_el_resto(tmp_path, servidor):
    servidor.poner(2, texto_libro(2))

    descargados, _, fallos, _ = ejecutar(tmp_path, servidor, fila(1), fila(2))

    assert descargados == ["novela/l2.txt"]
    assert "404" in fallos["novela/l1.txt"]
    assert [ebook for ebook, _ in servidor.peticiones] == ["1", "2"]
    assert en_disco(tmp_path) == ["novela/l2.txt"]


def test_503_se_reintenta(tmp_path, servidor):
    servidor.poner(1, (503, b"", {}), texto_libro(1))

    descargados, _, fallos, esperas = ejecutar(tmp_path, servidor, fila(1))

    assert (descargados, fallos) == (["novela/l1.txt"], {})
    assert (len(servidor.peticiones), esperas) == (2, [dl.ESPERAS[0]])


@pytest.mark.parametrize("estado, intentos", [(403, 1), (429, 3)])
def test_rechazo_del_sitio_detiene_las_peticiones(tmp_path, servidor, estado, intentos):
    servidor.poner(1, (estado, b"", {}))
    servidor.poner(2, texto_libro(2))

    descargados, _, fallos, _ = ejecutar(tmp_path, servidor, fila(1), fila(2))

    assert descargados == [] and len(fallos) == 2
    assert [ebook for ebook, _ in servidor.peticiones] == ["1"] * intentos


@pytest.mark.parametrize("error", [KeyboardInterrupt, OSError])
def test_sin_temporales_si_falla_al_guardar(tmp_path, monkeypatch, error):
    def romper(*argumentos):
        raise error

    monkeypatch.setattr(dl.os, "replace", romper)
    with pytest.raises(error):
        dl.guardar(b"texto", tmp_path / "txt/novela/l1.txt")
    assert en_disco(tmp_path) == []


@pytest.mark.parametrize("filas, mensaje", [
    ([], "vacío"),
    (["x,novela,a.txt,T,A,,,"], "no es un número"),
    ([fila(1), fila(1, "otro")], "id 1 está repetido"),
    ([fila(1, "a"), fila(2, "A")], "ruta .* repetida"),
    (["1,..,a.txt,T,A,,,"], "genero no válido"),
    (["1,a/b,a.txt,T,A,,,"], "genero no válido"),
    (["1,novela,../a.txt,T,A,,,"], "fichero no válido"),
    (["1,novela,a\\b.txt,T,A,,,"], "fichero no válido"),
    (["1,novela,a.pdf,T,A,,,"], "acabar en .txt"),
    (["1,novela,a.txt,,A,,,"], "título o el autor"),
    (["1,novela,a.txt,T,A"], "campos"),
    (["1,novela,a.txt,T,A,,,,sobra"], "campos"),
])
def test_catalogo_no_valido(tmp_path, filas, mensaje):
    with pytest.raises(ValueError, match=mensaje):
        dl.leer_catalogo(catalogo(tmp_path, *filas))


def test_catalogo_sin_columnas_y_el_real(tmp_path):
    ruta = tmp_path / "c.csv"
    ruta.write_text("ebook,titulo\n1,a\n")
    with pytest.raises(ValueError, match="columnas"):
        dl.leer_catalogo(ruta)
    assert len(dl.leer_catalogo(dl.CATALOGO)) == 20


@pytest.mark.parametrize("fallos, codigo", [({}, 0), ({"a": "motivo"}, 1)])
def test_codigo_de_salida(monkeypatch, fallos, codigo):
    monkeypatch.setattr(dl, "descargar_libros", lambda: ([], [], fallos))
    assert dl.main() == codigo
