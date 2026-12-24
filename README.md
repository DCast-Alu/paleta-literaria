# De qué color son las cosas en los libros

**¿Con qué colores describen los libros en español palabras como *ojos*, *cielo*, *mar* o *noche*, y cambia según el género literario?**

Por ejemplo, al encontrar «ojos negros» en una novela se anota la palabra *ojos*, el color *negro*, la frase y el género. Con muchos libros, cada palabra tendrá su paleta de colores, comparable entre géneros.

Es una práctica individual de Big Data.

> **Estado actual:** están hechos el entorno (Spark, Kafka y PostgreSQL), la tabla de tracking y la carga de los libros a Parquet. El resto de lo que se describe a continuación es el **diseño previsto**, todavía sin implementar. Ver [Estado](#estado).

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

### Carga de los libros

```bash
source entorno.sh
python src/ingest_txt.py
```

Lee `data/source/txt/<genero>/*.txt` y escribe en `datalake/dbo/txt/fuente=libros/fecha_carga=AAAA-MM-DD/`, con una fila por libro y tres columnas: `genero` (la carpeta), `fichero` y `texto` (el contenido exacto, con sus saltos de línea).

- Repetir la carga el mismo día la sustituye; las de otros días no se tocan.
- Antes de escribir se comprueba que hay libros y que todos son UTF-8 válido. Si no, la carga termina con error y se conserva la anterior.
- `fecha_carga` es la `load_date` del tracking, que está en UTC.

### Kafka

Kafka servirá para **validar el detector con recuentos conocidos**: si se envía 50 veces una frase con «mar azul», el recuento debe dar 50.

La tabla DBO de Kafka tendrá **una sola fila**, porque solo representa el último mensaje recibido: cada mensaje nuevo sustituirá al anterior (`TRUNCATE` + `INSERT`). Cada mensaje pasará después a staging, donde se irán acumulando.

### Tracking

Una tabla en PostgreSQL, común a todos los procesos, registra cada ejecución: identificador y fecha de carga, capa, paso y fuente, filas, tamaño, instantes de inicio y fin, estado (`en_curso`, `ok` o `error`) y mensaje de error.

La fila se abre al empezar el proceso, como `en_curso`, y se cierra al terminar, también si falla o se interrumpe con Ctrl+C. Las horas las pone el reloj de PostgreSQL (en el contenedor, en UTC).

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

Libros en español de dominio público en formato TXT, obtenidos de [Project Gutenberg](https://www.gutenberg.org/), de varios géneros. Se incluyen en el repositorio tal como se descargaron. La lista todavía no está cerrada; de momento hay dos:

| eBook | Libro | Autor | Género |
|---|---|---|---|
| [17340](https://www.gutenberg.org/ebooks/17340) | *Marianela* | Benito Pérez Galdós | novela |
| [13507](https://www.gutenberg.org/ebooks/13507) | *Cuentos de amor de locura y de muerte* | Horacio Quiroga | cuentos |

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
| F2 | Carga de los TXT a DBO | Hecho |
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
```

Si el puerto 5432 o el 9092 están ocupados, cambia los puertos en `.env` antes del paso 4.

## Comprobación

```bash
docker compose ps -a      # kafka y postgres "healthy"; kafka-init "Exited (0)"
source entorno.sh         # activa .venv, define JAVA_HOME y carga .env (bash o zsh)
pytest -v                 # prueba el entorno, el tracking y la carga de libros
```

`kafka-init` solo crea el topic y termina; que aparezca parado es lo correcto. Los servicios pueden tardar unos segundos en estar `healthy`. kafka-python muestra bastantes avisos `DeprecationWarning` durante las pruebas; no afectan al resultado.

## Parada

```bash
docker compose down       # los datos se conservan en volúmenes de Docker
```

## Estructura

```
.
├── README.md
├── docker-compose.yml    # Kafka, creación del topic y PostgreSQL
├── requirements.txt      # dependencias de Python
├── entorno.sh            # prepara la terminal (source entorno.sh)
├── .env.example          # configuración de ejemplo (se copia a .env)
├── .gitignore
├── .gitattributes        # evita que git cambie los saltos de línea de los libros
├── pytest.ini            # para que las pruebas importen desde src/
├── data/source/txt/      # libros originales, una carpeta por género
├── sql/
│   └── 01_tracking.sql   # definición de la tabla de tracking
├── src/
│   ├── conexion.py       # conexión a PostgreSQL
│   ├── ingest_txt.py     # carga de los libros a Parquet
│   └── tracking.py       # registro de cada ejecución
└── tests/
    ├── test_entorno.py   # pruebas del entorno
    ├── test_ingest_txt.py # pruebas de la carga de libros
    └── test_tracking.py  # pruebas del tracking
```
