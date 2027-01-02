# De qué color son las cosas en los libros

**¿Con qué colores describen los libros en español palabras como *ojos*, *cielo*, *mar* o *noche*, y cambia según el género literario?**

Por ejemplo, al encontrar «ojos negros» en una novela se anota la palabra *ojos*, el color *negro*, la frase y el género. Con muchos libros, cada palabra tendrá su paleta de colores, comparable entre géneros.

Es una práctica individual de Big Data.

> **Estado actual:** están hechos el entorno (Spark, Kafka y PostgreSQL), la tabla de tracking, la descarga de los libros, su carga a Parquet, la comparativa entre TXT y Parquet, el paso de las frases de Kafka a PostgreSQL, el staging de los libros con el detector de colores y un buscador. El resto de lo que se describe a continuación es el **diseño previsto**, todavía sin implementar. Ver [Estado](#estado).

## Cómo funcionará

Hay dos vías de entrada, que compartirán el mismo detector de colores:

- **Libros (batch):** ficheros TXT, que Spark lee y guarda en Parquet.
- **Frases (streaming):** un productor envía frases a Kafka y un consumidor guarda la última en PostgreSQL.

```mermaid
flowchart LR
    subgraph hecho["Hecho"]
        T["Libros TXT"] --> S["Spark"] --> D[("DBO: Parquet")]
        P["Frases (productor)"] --> K["Kafka"] --> C["Consumidor"] --> PG[("DBO: PostgreSQL<br/>una sola fila")]
        D --> STG[("Staging de los libros: Parquet<br/>detector de colores")]
        STG --> B["Buscador"]
    end
    subgraph previsto["Diseño previsto"]
        PG --> SK[("Staging de las frases<br/>mismo detector")]
        STG --> R["Paleta por palabra y género"]
    end
```

### Capas

- **DBO:** el dato tal y como llega. Los libros se guardan en Parquet, organizados por fuente y fecha de carga; de las frases, PostgreSQL guarda solo la última. No se transforman para conservar siempre una copia fiel del original, desde la que poder rehacer los pasos siguientes.
- **Staging:** aquí se aplican las reglas: limpiar el texto (por ejemplo, la cabecera y la licencia de Project Gutenberg), separarlo en frases y detectar los colores. Hecho para los libros; falta para las frases de Kafka. Convierte texto no estructurado en filas con libro, género, palabra, color y frase.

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
- Se guarda en un solo fichero Parquet con compresión `zstd`. El motivo está en [Decisiones](#decisiones-y-por-qué).
- Repetir la carga el mismo día la sustituye; las de otros días no se tocan.
- Antes de escribir se comprueba que hay libros y que ninguno está vacío, fuera de su carpeta de género o en otra codificación que no sea UTF-8.
- Se escribe en una carpeta temporal, que sustituye a la anterior solo cuando están todos los libros. Si algo falla, se conserva la carga anterior.
- `fecha_carga` es la `load_date` del tracking, que está en UTC.

### Comparativa de TXT y Parquet

```bash
source entorno.sh
python src/comparativa.py
```

Escribe y lee los libros en seis formatos y registra cada medida en `tracking`, de donde sale la tabla final. Tarda unos 17 segundos y trabaja en una carpeta temporal: no toca la carga de DBO.

Resultado del 31-12-2026 con los 20 libros (mediana de 6 repeticiones):

| Formato | Tamaño (bytes) | Frente al TXT | Escribir | Leer todo | Leer solo poesía |
|---|---|---|---|---|---|
| TXT | 5.626.157 | 100 % | 0,124 s | 0,024 s | 0,025 s |
| Parquet único, `snappy` | 3.564.549 | 63 % | 0,073 s | 0,047 s | 0,048 s |
| **Parquet único, `zstd`** (elegido) | **1.989.462** | **35 %** | 0,078 s | 0,047 s | 0,053 s |
| Parquet único, `gzip` | 2.174.110 | 39 % | 0,232 s | 0,049 s | 0,049 s |
| Parquet por género, `snappy` | 3.578.341 | 64 % | 0,111 s | 0,049 s | 0,045 s |
| Parquet por género, `zstd` | 2.154.301 | 38 % | 0,116 s | 0,044 s | 0,045 s |

- **Tamaño:** `zstd` ocupa un 44 % menos que `snappy`, la compresión que Spark usa por defecto.
- **Escritura:** el fichero único es el más rápido, salvo con `gzip`. `zstd` tarda unos 5 ms más que `snappy`.
- **Lectura:** el TXT se lee antes. La explicación probable es que, con tan pocos datos, no compensa el trabajo de abrir y descomprimir Parquet.
- **Leer un solo género:** particionado, basta con abrir los ficheros de ese género (297.425 bytes con `zstd`), pero con este corpus apenas cambia el tiempo.

Cómo se mide:

- Antes de medir, los libros se dejan en memoria y se hace una vuelta de calentamiento. No se cuenta el arranque de Spark ni la lectura del origen.
- En cada repetición empieza un formato distinto, para no favorecer a ninguno.
- En cada vuelta se comprueba que el texto recuperado es idéntico al original.
- El TXT ocupa 20 bytes más que los originales: Spark añade un salto de línea a cada libro.

Los tiempos son de un solo equipo, incluyen unos 5 ms del propio registro y los ficheros recién escritos probablemente se leen de la memoria del sistema. Sirven para decidir con este corpus, no para volúmenes grandes.

### Staging de los libros

```bash
source entorno.sh
python src/staging.py
```

Lee la última carga de DBO y escribe en `datalake/staging/libros/fecha_carga=AAAA-MM-DD/` una fila por cada palabra pegada a un color, con las columnas `libro`, `genero`, `palabra`, `color`, `frase` e `id_carga`. Con los 20 libros salen 1.778 filas.

Cómo funciona el detector (`src/colors.py`):

- Busca 16 colores con sus variantes (*negro*, *negra*, *negros*, *negras*): negro, blanco, rojo, verde, azul, amarillo, gris, rosa, morado, violeta, dorado, plateado, pardo, marrón, rubio y castaño.
- Anota la palabra que está justo antes o justo después: «ojos negros» y «negros ojos». Si hay una a cada lado, son dos filas.
- **No hay una lista de palabras:** vale cualquiera, salvo artículos, preposiciones, pronombres y similares.
- Un signo de puntuación o un cambio de párrafo cortan la búsqueda.
- Palabra y color tienen que concordar en número: en «jaulas doradas animan», *animan* se descarta.
- La palabra «color» se salta: «conchas de color rosa» da *conchas*. «El color verde» no da nada.
- *Rosa*, *violeta* y *castaño* solo son color si la cosa va justo delante: «carne rosa» sí; «frescas rosas», no.
- «Pardo» con mayúscula se toma por el apellido (Emilia Pardo Bazán), salvo al empezar una frase.
- *Rosa*, *violeta* y *castaño* también nombran cosas: «rosa blanca» se anota como la palabra *rosa* en blanco.

Después se aplican las **correcciones a mano** de `data/source/correcciones.csv`. Se leyeron las 2.041 filas que daba el detector y se quitaron las 263 en las que la palabra no era la cosa de ese color: verbos («falda gris *parecía*»), tonos («rubio *ceniza*»), apellidos (Pedro Dorado) o *morada* en el sentido de casa. Cada corrección indica el libro, la palabra, el color y un fragmento de la frase. Si alguna deja de encajar, la carga se detiene: hay que revisarla.

Como en DBO, repetir la carga el mismo día la sustituye y un fallo conserva la anterior. Si a un libro le faltan las marcas de Gutenberg, no se escribe nada.

Limitaciones de la regla:

- No detecta «los ojos eran negros» ni «el azul del cielo».
- Los sentidos figurados cuentan: «viejo verde», «negra suerte».
- Las correcciones a mano solo valen para estos 20 libros. Con un libro nuevo habría que revisar sus filas, y las frases de Kafka solo pasan por el detector.
- Se pierden algunos casos buenos, como «senos rosas» o «rayas verde y rosa».
- Una frase escrita entera en mayúsculas pierde el color *pardo*.
- Muchas palabras tienen pocos casos: *ojos* aparece 56 veces y *mar*, solo 3.

### Buscador

```bash
source entorno.sh
python src/buscar.py ojos
python src/buscar.py verde
python src/buscar.py ojos --frases 5
python src/buscar.py rosa --como palabra
```

- `ojos`: de palabra a color.
- `verde`: de color a palabra.
- `--frases 5`: añade cinco ejemplos con su libro.
- `--como palabra`: busca la flor, no el color.

Consulta la última carga de staging y muestra el recuento total y por género. Junta singular y plural, y avisa si hay menos de 10 casos. No necesita Kafka ni PostgreSQL.

```
Palabra «ojos» (formas: ojo, ojos)

        total  novela  cuentos  poesia  terror
negro      24       8       11       5       0
azul       20       6        7       3       4
verde       5       0        4       1       0
...
TOTAL      56      16       24      10       6
```

### Frases por Kafka

En una terminal, el consumidor, que escucha hasta que se pulsa Ctrl+C:

```bash
source entorno.sh
python src/consumer.py
```

En otra, el productor:

```bash
source entorno.sh
python src/producer.py
python src/producer.py "El mar azul" --veces 50
```

El primero pide frases por consola; el segundo repite una frase 50 veces.

La tabla `kafka_dbo` tiene **una sola fila**, el último mensaje recibido: cada mensaje sustituye al anterior (`TRUNCATE` + `INSERT` en la misma transacción). Guarda el texto sin cambios, su topic, partición y offset, y la hora de llegada. Para verla:

```bash
docker compose exec postgres psql -U paleta -d paleta -c "SELECT * FROM kafka_dbo"
```

- Cada mensaje es una carga en `tracking`, con su tamaño en bytes.
- El consumidor confirma un mensaje a Kafka solo después de guardarlo. Si se corta antes, lo vuelve a recibir al arrancar.
- Si falla PostgreSQL o Kafka, el consumidor termina con un error. Al arrancarlo de nuevo, sigue por donde iba.
- Tras un corte brusco (`kill -9`), el siguiente arranque tarda unos 10 segundos en retomar los mensajes: es lo que espera Kafka para dar por perdido al anterior.
- No se guardan los mensajes vacíos, los de más de 8.000 caracteres, los que no son UTF-8 ni los que tienen el carácter NUL. El productor no los envía; si llegan por otra vía, el consumidor los anota como `error` en `tracking` y sigue.

Está previsto que cada mensaje pase después a staging, donde se irán acumulando. Servirá para **validar el detector con recuentos conocidos**: si se envía 50 veces una frase con «mar azul», el recuento debe dar 50.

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

## Decisiones y por qué

El criterio es que el proyecto sea fiable y ligero, y que cada decisión tenga un motivo, aunque la opción elegida cueste algo más de trabajo.

| Decisión | Alternativa | Por qué | Límite |
|---|---|---|---|
| DBO en un solo fichero Parquet por carga | Particionar por género, o lo que reparta Spark (9 ficheros) | Ocupa menos, se escribe antes y es más fácil de comprobar. El género ya es una columna | Lo escribe una sola tarea: con muchos GB habría que repartirlo |
| Compresión `zstd` | `snappy` o `gzip` | Es la que menos ocupa de las tres, y se lee en un tiempo similar. No pierde datos ni necesita instalar nada | Solo se ha probado su nivel por defecto |
| DBO sin transformar | Limpiar el texto al cargarlo | Si una regla falla, se corrige y se rehace desde el original | Guarda también la cabecera y la licencia de Gutenberg |
| Una fila por libro | Una fila por línea | Conserva el orden y el contenido exactos | Cada libro tiene que caber en memoria |
| Escribir aparte y sustituir al final | Sobrescribir directamente | Un fallo a mitad no borra la carga anterior | Mientras escribe, ocupa el doble |
| Detener la carga ante un fichero dudoso | Saltarlo y seguir | Un error visible es mejor que un resultado incompleto | Un solo fichero malo para toda la carga |
| Tracking en PostgreSQL, común a todo | Un fichero de log por proceso | Se consulta con SQL; de ahí sale la comparativa | Sin PostgreSQL no se puede cargar |
| Dos libros en git y 18 por descarga | Incluir los 20 | El repositorio pesa poco y aun así trae una muestra | Los otros 18 dependen de que Gutenberg esté disponible |
| Validar cada libro al descargarlo | Confiar en la descarga | Evita guardar un libro equivocado o cortado | Si Gutenberg cambia un título, hay que actualizar el catálogo |
| Género asignado por libro | Por relato o poema | Es sencillo y se puede revisar a mano | No recoge los libros que mezclan géneros |
| Confirmar cada mensaje a Kafka después de guardarlo | Que Kafka lo confirme solo cada pocos segundos | Un corte no pierde mensajes | Un mensaje puede llegar dos veces. En DBO no importa; staging tendrá que evitar duplicados |
| Descartar los mensajes no válidos y dejar constancia | Detener el consumidor | Si se detuviera, volvería a recibir el mismo mensaje en cada arranque y no avanzaría | El mensaje descartado no se guarda, solo el motivo |
| Guardar cualquier palabra pegada a un color | Una lista fija de palabras | Se puede buscar la que se quiera sin volver a leer los libros, y son pocas filas | Entran también palabras que no son cosas, y hay que filtrarlas |
| Corregir a mano con un fichero que se aplica en cada carga | Borrar las filas del Parquet | Las correcciones no se pierden al repetir la carga y cualquiera puede ver qué se quitó | Cada libro nuevo hay que revisarlo |
| Solo la palabra pegada al color | Saltar artículos y preposiciones | En una muestra de 60 pares, acertaron 44 de 46 pegados y 2 de 14 con salto («cielo azul sin nubes» daba *nubes* azules) | Se pierde «el azul del cielo» |
| Descartar «Pardo» con mayúscula | Filtrar toda palabra con mayúscula | En los 20 libros, todos eran el apellido. Un filtro general borraría versos que empiezan por «Blanca» | No cubre otros apellidos ni nombres |
| Guardar la palabra como está escrita y agrupar al consultar | Pasarla a singular en staging | El detector sirve igual para una frase suelta, y se puede cambiar la agrupación sin repetir la carga | El buscador tiene que agrupar cada vez |
| Kafka y PostgreSQL en Docker | Instalarlos en el equipo | Se reproducen igual en otro ordenador | Hay que tener Docker arrancado |

Los motivos de la selección de libros están en [Criterios de selección](#criterios-de-selección).

## Tecnologías

| Tecnología | Para qué se usa |
|---|---|
| Python 3.12 | Lenguaje del proyecto |
| Apache Spark (PySpark), sobre Java 17 | Leer los libros y escribir y leer Parquet |
| Parquet (pyarrow) | Formato de almacenamiento del *data lake* |
| Apache Kafka (modo KRaft) y kafka-python | Envío y recepción de las frases |
| PostgreSQL 16 y psycopg2 | DBO de las frases y tabla de tracking |
| pandas | Buscador de palabras y colores |
| pytest | Pruebas |
| Docker Compose | Levantar Kafka y PostgreSQL |

## Estado

| Fase | Contenido | Estado |
|---|---|---|
| F0 | Entorno: Docker, topic de Kafka y dependencias | Hecho |
| F1 | Tabla de tracking | Hecho |
| F2 | Descarga de los libros y carga de los TXT a DBO | Hecho |
| F3 | Comparativa TXT / Parquet | Hecho |
| F4 | De Kafka a DBO | Hecho |
| F5 | Detector de colores, staging de los libros y buscador | Hecho |
| F5 | Staging de las frases de Kafka | Pendiente |
| F6 | Resultados y gráficas | Pendiente |

## Requisitos

- macOS con [Homebrew](https://brew.sh/) (es donde se ha probado, en Apple Silicon)
- Python 3.12
- Docker con Compose, arrancado
- Java 17

## Puesta en marcha desde cero

Desde la carpeta del proyecto:

1. Java 17. No hace falta añadirlo al PATH: lo hace `entorno.sh`.

   ```bash
   brew install openjdk@17
   ```

2. Entorno virtual y dependencias.

   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```

3. Configuración local.

   ```bash
   cp .env.example .env
   ```

4. Kafka y PostgreSQL. El topic se crea solo.

   ```bash
   docker compose up -d
   ```

5. Libros que faltan (unos 2 minutos).

   ```bash
   source entorno.sh
   python src/descargar_libros.py
   ```

Si el puerto 5432 o el 9092 están ocupados, cambia los puertos en `.env` antes del paso 4.

## Comprobación

```bash
docker compose ps -a
source entorno.sh
pytest -v
```

- `docker compose ps -a`: `kafka` y `postgres` deben estar `healthy`, y `kafka-init`, `Exited (0)`.
- `source entorno.sh`: activa `.venv`, define `JAVA_HOME` y carga `.env` (en bash o zsh).
- `pytest -v`: pasa las pruebas de todas las partes del proyecto.

`kafka-init` solo crea el topic y termina; que aparezca parado es lo correcto. Los servicios pueden tardar unos segundos en estar `healthy`. kafka-python muestra bastantes avisos `DeprecationWarning` durante las pruebas; no afectan al resultado.

Las pruebas de tolerancia a fallos de cada fase están en [CALIDAD.md](CALIDAD.md).

## Parada

```bash
docker compose down
```

Los datos se conservan en volúmenes de Docker.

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
│   ├── correcciones.csv  # parejas quitadas a mano
│   └── txt/              # libros originales, una carpeta por género
├── sql/
│   ├── 01_tracking.sql   # definición de la tabla de tracking
│   └── 02_kafka_dbo.sql  # definición de la tabla de la última frase
├── src/
│   ├── buscar.py         # busca por palabra o por color
│   ├── colors.py         # detector de colores
│   ├── comparativa.py    # compara TXT y Parquet
│   ├── conexion.py       # conexión a PostgreSQL
│   ├── consumer.py       # guarda en PostgreSQL la última frase
│   ├── descargar_libros.py # descarga de los libros que falten
│   ├── ingest_txt.py     # carga de los libros a Parquet
│   ├── mensajes.py       # configuración y validación de las frases
│   ├── producer.py       # envía frases a Kafka
│   ├── rutas.py          # rutas compartidas del data lake
│   ├── staging.py        # de los libros a la tabla de colores
│   └── tracking.py       # registro de cada ejecución
└── tests/
    ├── test_buscar.py    # pruebas del buscador
    ├── test_colors.py    # pruebas del detector
    ├── test_comparativa.py # pruebas de la comparativa
    ├── test_descargar_libros.py # pruebas de la descarga
    ├── test_entorno.py   # pruebas del entorno
    ├── test_ingest_txt.py # pruebas de la carga de libros
    ├── test_kafka_dbo.py # pruebas de Kafka a PostgreSQL
    ├── test_staging.py   # pruebas del staging de los libros
    └── test_tracking.py  # pruebas del tracking
```
