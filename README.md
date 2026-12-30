# De qué color son las cosas en los libros

**¿Con qué colores describen los libros en español palabras como *ojos*, *cielo*, *mar* o *noche*, y cambia según el género literario?**

Por ejemplo, al encontrar «ojos negros» en una novela se anota la palabra *ojos*, el color *negro*, la frase y el género. Con muchos libros, cada palabra tendrá su paleta de colores, comparable entre géneros.

Es una práctica individual de Big Data.

> **Estado actual:** están hechos el entorno (Spark, Kafka y PostgreSQL), la tabla de tracking, la descarga de los libros y su carga a Parquet. El resto de lo que se describe a continuación es el **diseño previsto**, todavía sin implementar. Ver [Estado](#estado).

## Cómo funcionará

Habrá dos vías de entrada que comparten el mismo detector de colores:

- **Libros (batch):** ficheros TXT, que Spark lee y guarda en Parquet.
- **Frases (streaming):** un productor enviará frases a Kafka y un consumidor las guardará en PostgreSQL.

```mermaid
flowchart LR
    subgraph hecho["Hecho"]
        T["Libros TXT"] --> S["Spark"] --> D[("DBO: Parquet")]
    end
    subgraph previsto["Diseño previsto"]
        P["Frases (productor)"] --> K["Kafka"] --> C["Consumidor"] --> PG[("DBO: PostgreSQL<br/>una sola fila")]
        D --> STG[("Staging: Parquet<br/>detector de colores")]
        PG --> STG
        STG --> R["Paleta por palabra y género"]
    end
```

### Capas

- **DBO:** el dato tal y como llega. Los libros se guardan en Parquet, organizados por fuente y fecha de carga. No se transforman para conservar siempre una copia fiel del original, desde la que poder rehacer los pasos siguientes.
- **Staging:** aquí se aplicarán las reglas: limpiar el texto (por ejemplo, la cabecera y la licencia de Project Gutenberg), separarlo en frases y detectar los colores. Convierte texto no estructurado en filas con libro, género, palabra, color y frase.

### Descarga de los libros

```bash
source entorno.sh
python src/descargar_libros.py
```

Lee `data/source/catalogo.csv` y descarga de Project Gutenberg solo los libros que falten, de uno en uno y con pausas. No necesita Kafka ni PostgreSQL.

- Un libro solo se guarda si es UTF-8, tiene las marcas de inicio y fin de Gutenberg, está en español y su número de eBook, título, autor y traductor (si consta) son los esperados.
- Se guarda tal como llega, sin transformar.
- Los que ya están no se vuelven a descargar, pero se validan. Si uno no es válido, se avisa y no se sobrescribe.
- Si un libro falla, sigue con los demás y termina con error. Si Gutenberg rechaza el acceso, deja de hacer peticiones.

### Carga de los libros

```bash
source entorno.sh
python src/ingest_txt.py
```

Lee `data/source/txt/<genero>/*.txt` y escribe en `datalake/dbo/txt/fuente=libros/fecha_carga=AAAA-MM-DD/`, con una fila por libro y tres columnas: `genero` (la carpeta), `fichero` y `texto` (el contenido exacto, con sus saltos de línea).

- Carga los libros que haya en la carpeta: no comprueba que estén todos los del catálogo. Antes hay que ejecutar la descarga y que termine sin errores.
- Repetir la carga el mismo día la sustituye; las de otros días no se tocan.
- Antes de escribir se comprueba que hay libros y que ninguno está vacío, fuera de su carpeta de género o en otra codificación que no sea UTF-8.
- Se escribe en una carpeta temporal, que sustituye a la anterior solo cuando están todos los libros. Si algo falla, se conserva la carga anterior.
- `fecha_carga` es la `load_date` del tracking, que está en UTC.

### Kafka

Kafka servirá para **validar el detector con recuentos conocidos**: si se envía 50 veces una frase con «mar azul», el recuento debe dar 50.

La tabla DBO de Kafka tendrá **una sola fila**, porque solo representa el último mensaje recibido: cada mensaje nuevo sustituirá al anterior (`TRUNCATE` + `INSERT`). Cada mensaje pasará después a staging, donde se irán acumulando.

### Tracking

Una tabla en PostgreSQL, común a todos los procesos, registra cada ejecución: identificador y fecha de carga, capa, paso y fuente, filas, tamaño, instantes de inicio y fin, estado (`en_curso`, `ok` o `error`) y mensaje de error.

La fila se abre al empezar el proceso, como `en_curso`, y se cierra al terminar, también si falla o se interrumpe con Ctrl+C. Si el proceso muere de golpe y no puede cerrarla, la siguiente ejecución del mismo proceso la marca como `error`. Las horas las pone el reloj de PostgreSQL (en el contenedor, en UTC).

La tabla se crea una vez, con los servicios arrancados (repetirlo no borra nada):

```bash
source entorno.sh
python src/tracking.py
```

Un proceso la usa así (con `src/` en la ruta de importación, como ocurre al ejecutar un programa de esa carpeta):

```python
from tracking import registrar_carga

with registrar_carga(layer="dbo", step="ingest_txt", source="libros") as carga:
    # ... trabajo del proceso; carga.id_carga ya está disponible
    carga.rows = 3
    carga.size_bytes = 1024
```

Para consultar las últimas ejecuciones (usuario y base de datos son los de `.env`):

```bash
docker compose exec postgres psql -U paleta -d paleta \
  -c "SELECT * FROM tracking ORDER BY id_carga DESC LIMIT 10"
```

## Fuente de datos

Libros en español en formato TXT, obtenidos de [Project Gutenberg](https://www.gutenberg.org/). La lista está en `data/source/catalogo.csv`: 20 libros de cuatro géneros, unas 830.000 palabras.

El repositorio incluye dos como muestra, *Marianela* y *Cuentos de amor de locura y de muerte*, tal como se descargaron. Los otros 18 se obtienen con `src/descargar_libros.py` y no se guardan en git.

En el catálogo, `titulo_gutenberg` y `autor_gutenberg` solo se rellenan cuando Gutenberg usa otro nombre (por ejemplo, con subtítulo). Sirven para comprobar la descarga; `titulo` y `autor` son los nombres propios del proyecto.

| Género | eBook | Libro | Autor |
|---|---|---|---|
| Novela | [17340](https://www.gutenberg.org/ebooks/17340) | *Marianela* | Benito Pérez Galdós |
| Novela | [18005](https://www.gutenberg.org/ebooks/18005) | *Los pazos de Ulloa* | Emilia Pardo Bazán |
| Novela | [14944](https://www.gutenberg.org/ebooks/14944) | *La barraca* | Vicente Blasco Ibáñez |
| Novela | [17223](https://www.gutenberg.org/ebooks/17223) | *Pepita Jiménez* | Juan Valera |
| Novela | [46182](https://www.gutenberg.org/ebooks/46182) | *Sonata de otoño; Sonata de invierno* | Ramón del Valle-Inclán |
| Cuentos | [13507](https://www.gutenberg.org/ebooks/13507) | *Cuentos de amor de locura y de muerte* | Horacio Quiroga |
| Cuentos | [55514](https://www.gutenberg.org/ebooks/55514) | *Cuentos de amor* | Emilia Pardo Bazán |
| Cuentos | [75814](https://www.gutenberg.org/ebooks/75814) | *En tranvía* | Emilia Pardo Bazán |
| Cuentos | [62361](https://www.gutenberg.org/ebooks/62361) | *El Señor y los demás son cuentos* | Leopoldo Alas «Clarín» |
| Cuentos | [27736](https://www.gutenberg.org/ebooks/27736) | *La condenada* | Vicente Blasco Ibáñez |
| Poesía | [72665](https://www.gutenberg.org/ebooks/72665) | *Romancero gitano* | Federico García Lorca |
| Poesía | [75703](https://www.gutenberg.org/ebooks/75703) | *Libro de poemas* | Federico García Lorca |
| Poesía | [68525](https://www.gutenberg.org/ebooks/68525) | *Poesías completas* | Antonio Machado |
| Poesía | [47650](https://www.gutenberg.org/ebooks/47650) | *Prosas profanas* | Rubén Darío |
| Poesía | [50341](https://www.gutenberg.org/ebooks/50341) | *Cantos de vida y esperanza* | Rubén Darío |
| Poesía | [70984](https://www.gutenberg.org/ebooks/70984) | *En las orillas del Sar* | Rosalía de Castro |
| Terror | [46196](https://www.gutenberg.org/ebooks/46196) | *Cuentos clásicos del Norte, primera serie* | Edgar Allan Poe (traducción) |
| Terror | [62627](https://www.gutenberg.org/ebooks/62627) | *El caso extraño del Doctor Jekyll* | Robert Louis Stevenson (traducción) |
| Terror | [65689](https://www.gutenberg.org/ebooks/65689) | *Las fuerzas extrañas* | Leopoldo Lugones |
| Terror | [29799](https://www.gutenberg.org/ebooks/29799) | *Los espectros* | Leonid Andréyev (traducción) |

### Criterios de selección

- **El género se asigna por libro**, no por relato o poema. Por eso no está *Azul...*, de Rubén Darío, que mezcla cuentos y poemas.
- **Ningún libro debe dominar su género.** *La Regenta* tiene más palabras que las cinco novelas elegidas juntas.
- **Derechos:** estar en Project Gutenberg significa que el libro es de dominio público en Estados Unidos; en otros países hay que comprobarlo. Se han evitado autores que podrían conservar derechos en España, como Pío Baroja. Los de los traductores no se han comprobado.

### Limitaciones del corpus

- Los géneros tienen tamaños distintos (la poesía, unas 104.000 palabras; la novela, unas 294.000), así que se compararán proporciones y no recuentos.
- Tres de los cuatro libros de terror son traducciones: sus colores dependen también de quien tradujo.
- La frontera entre géneros no es exacta. Varios cuentos de Quiroga son de terror, y no todos los relatos de *Los espectros* lo son.
- Son 20 libros: los resultados describen este corpus, no toda la literatura en español.

## Tecnologías

| Tecnología | Para qué se usa |
|---|---|
| Python 3.12 | Lenguaje del proyecto |
| Apache Spark (PySpark), sobre Java 17 | Leer los libros y escribir y leer Parquet |
| Parquet (pyarrow) | Formato de almacenamiento del *data lake* |
| Apache Kafka (modo KRaft) y kafka-python | Envío y recepción de las frases |
| PostgreSQL 16 y psycopg2 | DBO de las frases y tabla de tracking |
| pandas | Consulta de resultados (previsto) |
| pytest | Pruebas |
| Docker Compose | Levantar Kafka y PostgreSQL |

## Estado

| Fase | Contenido | Estado |
|---|---|---|
| F0 | Entorno: Docker, topic de Kafka y dependencias | Hecho |
| F1 | Tabla de tracking | Hecho |
| F2 | Descarga de los libros y carga de los TXT a DBO | Hecho |
| F3 | Comparativa TXT / Parquet | Pendiente |
| F4 | De Kafka a DBO | Pendiente |
| F5 | Staging y detector de colores | Pendiente |
| F6 | Resultados y gráficas | Pendiente |

## Requisitos

- macOS con [Homebrew](https://brew.sh/) (es donde se ha probado, en Apple Silicon)
- Python 3.12
- Docker con Compose, arrancado
- Java 17

## Puesta en marcha desde cero

Desde la carpeta del proyecto:

```bash
# 1. Java 17 (no hace falta añadirlo al PATH: lo hace entorno.sh)
brew install openjdk@17

# 2. Entorno virtual y dependencias
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 3. Configuración local
cp .env.example .env

# 4. Kafka y PostgreSQL (el topic se crea solo)
docker compose up -d

# 5. Libros que faltan (unos 2 minutos)
source entorno.sh
python src/descargar_libros.py
```

Si el puerto 5432 o el 9092 están ocupados, cambia los puertos en `.env` antes del paso 4.

## Comprobación

```bash
docker compose ps -a      # kafka y postgres "healthy"; kafka-init "Exited (0)"
source entorno.sh         # activa .venv, define JAVA_HOME y carga .env (bash o zsh)
pytest -v                 # prueba el entorno, el tracking, la descarga y la carga de libros
```

`kafka-init` solo crea el topic y termina; que aparezca parado es lo correcto. Los servicios pueden tardar unos segundos en estar `healthy`. kafka-python muestra bastantes avisos `DeprecationWarning` durante las pruebas; no afectan al resultado.

Las pruebas de tolerancia a fallos de cada fase están en [CALIDAD.md](CALIDAD.md).

## Parada

```bash
docker compose down       # los datos se conservan en volúmenes de Docker
```

## Estructura

```
.
├── README.md
├── CALIDAD.md            # fallos provocados, resultados y lo que no se cubre
├── docker-compose.yml    # Kafka, creación del topic y PostgreSQL
├── requirements.txt      # dependencias de Python
├── entorno.sh            # prepara la terminal (source entorno.sh)
├── .env.example          # configuración de ejemplo (se copia a .env)
├── .gitignore
├── .gitattributes        # evita que git cambie los saltos de línea de los libros
├── pytest.ini            # para que las pruebas importen desde src/
├── data/source/
│   ├── catalogo.csv      # lista de los 20 libros
│   └── txt/              # libros originales, una carpeta por género
├── sql/
│   └── 01_tracking.sql   # definición de la tabla de tracking
├── src/
│   ├── conexion.py       # conexión a PostgreSQL
│   ├── descargar_libros.py # descarga de los libros que falten
│   ├── ingest_txt.py     # carga de los libros a Parquet
│   └── tracking.py       # registro de cada ejecución
└── tests/
    ├── test_descargar_libros.py # pruebas de la descarga
    ├── test_entorno.py   # pruebas del entorno
    ├── test_ingest_txt.py # pruebas de la carga de libros
    └── test_tracking.py  # pruebas del tracking
```
