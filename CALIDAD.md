# Revisión de calidad

Fallos provocados a propósito en cada fase, qué ocurrió y qué queda sin cubrir.

## F2 · Carga de los libros a Parquet (24-12-2026)

**Resultado:** cinco defectos corregidos. Pasan las 27 pruebas del proyecto, 15 de ellas de esta fase.

### Defectos encontrados y corregidos

| Defecto | Antes | Ahora |
|---|---|---|
| Fallo a mitad de la escritura | Se perdía la carga anterior del día | Se escribe en una carpeta temporal y solo se sustituye la anterior cuando la nueva está completa |
| Nombres con `[ ] { } * ?` | Spark los tomaba por comodines: con `a1.txt` y `a[1].txt` cargaba dos veces el primero y ninguna el segundo | Se carga cada fichero una vez |
| Libros omitidos sin avisar | Los `.TXT`, los vacíos y los colocados fuera de su carpeta de género se ignoraban | Los `.TXT` se cargan; el resto detiene la carga con un error que nombra el fichero |
| Recuento del tracking | Contaba los ficheros de entrada | Cuenta las filas escritas, tras comprobar que están todos los libros |
| Registro sin cerrar tras un corte | La fila del tracking se quedaba en `en_curso` para siempre | La siguiente ejecución del mismo proceso la marca como `error`, sin hora de fin porque no se conoce |

### Casos probados

| Caso | Resultado | Prueba automática |
|---|---|---|
| Spark falla al escribir | Carga anterior intacta; tracking en `error` | Sí |
| Proceso matado con `kill -9` al escribir | Carga anterior intacta; la siguiente ejecución limpia los restos y carga bien. La fila del tracking pasa a `error` en la siguiente ejecución | No, manual (el cambio a `error`, sí) |
| Corte justo al sustituir una carga por otra | La siguiente ejecución recupera la anterior | Sí, simulado |
| PostgreSQL inaccesible al empezar | Error claro; no se escribe nada | Sí |
| PostgreSQL inaccesible al terminar | Error; los datos quedan escritos y la fila en `en_curso` hasta la siguiente ejecución | No, manual |
| Fichero que no es UTF-8, vacío o mal colocado | Error; carga anterior intacta | Sí |
| Fichero sin permiso de lectura | Error antes de escribir | No, manual |
| Repetir la carga del mismo día | La sustituye sin duplicar ni tocar otros días | Sí |
| Dos cargas a la vez | 7 intentos, todos correctos | No, manual |
| Volumen: 200 libros sintéticos (80 MB) | Correcto en unos 6 s | No, manual |
| Los 20 libros del catálogo | 20 filas idénticas byte a byte a los TXT, en unos 7 s | No, manual |

### Calidad de los datos cargados

Con los dos libros de muestra: 2 filas, sin nulos, vacíos ni duplicados, texto idéntico byte a byte al TXT, y filas y tamaño iguales a los registrados en el tracking.

### Lo que no se cubre

- Si PostgreSQL cae justo al terminar, la carga es válida pero acabará marcada como `error`. Se prefiere una falsa alarma a dar por buena una carga dudosa.
- No hay bloqueo entre cargas simultáneas. No han fallado al probarlas, pero no está garantizado. Mientras coinciden, la primera aparece como `error`; al terminar pone su estado real.
- Durante un instante, al sustituir una carga por otra, la carpeta del día no existe.
- No se ha probado con el disco lleno ni con un corte de luz.

## Descarga de los libros (30-12-2026)

**Resultado:** los 20 libros del catálogo están descargados y validados. Pasan las 68 pruebas del proyecto, 41 de ellas de la descarga.

En la primera ejecución se rechazaron 8 libros porque Gutenberg usa otro título o autor (subtítulos, «condesa de Emilia Pardo Bazán»...). No se relajó la comprobación: el nombre de Gutenberg se anotó en dos columnas nuevas del catálogo.

### Casos probados

| Caso | Resultado | Prueba automática |
|---|---|---|
| Libro que no es el esperado: cada libro real comparado con los datos de los otros 19 | Rechazados los 380 cruces | No, manual (con libros de prueba, sí) |
| Los 20 libros cortados a la mitad, vacíos, en latin-1 o sustituidos por una página HTML | Rechazados todos | No, manual (con libros de prueba, casi todos) |
| Libros cortados al 94 % | Rechazados 10. En los otros 10 el corte cae en la licencia, tras la marca de fin: la obra está entera | No, manual |
| Conexión cortada a mitad | Se reintenta; no se guarda nada | Sí |
| Error 404 | No se reintenta; siguen los demás libros | Sí |
| Error 503 | Se reintenta con espera | Sí |
| Gutenberg rechaza el acceso (403, o 429 repetido) | No se hacen más peticiones | Sí |
| Fallo o Ctrl+C al guardar | No quedan ficheros a medias | Sí |
| Proceso matado con `kill -9` al guardar | Queda un temporal `.part`, pero ningún `.txt` a medias | No, manual |
| Libro ya presente pero no válido | Error; no se sobrescribe | Sí |
| Segunda ejecución con los 20 libros | Ninguna petición a la red | No, manual (con libros de prueba, sí) |
| Carga de los 20 libros descargados, en una carpeta temporal | 20 filas idénticas byte a byte a los TXT | No, manual |

### Lo que no se cubre

- Los temporales `.part` que deja un `kill -9` no se borran solos. Ni git ni la carga los tienen en cuenta.
- No está pensado para dos descargas a la vez.
- No se revisan los errores de escaneado del texto.
- Si Gutenberg cambia el título o el autor de un libro, su descarga dará error hasta actualizar el catálogo.
- La carga a Parquet no compara con el catálogo: si faltan libros, no avisa.

## F3 · Comparativa de TXT y Parquet (31-12-2026)

**Resultado:** sin defectos. Pasan las 77 pruebas del proyecto, 8 de ellas de la comparativa y una nueva de la carga. DBO pasa a un solo fichero con `zstd`.

### Casos probados

| Caso | Resultado | Prueba automática |
|---|---|---|
| Texto recuperado en los seis formatos | Idéntico a los 20 originales en todas las vueltas | Sí, y también en cada ejecución |
| Texto alterado a propósito en cada formato | Se detecta y la comparativa se detiene | Sí |
| Compresión y número de ficheros reales | Los esperados en cada formato | Sí |
| Medidas de otra ejecución en `tracking` | No entran en la tabla | Sí |
| Fallo durante una medida | Queda como `error`; no quedan temporales | Sí |
| Ctrl+C a mitad | Igual que el anterior | No, manual (con la versión de tres formatos) |
| Proceso matado con `kill -9` | Queda una carpeta temporal del sistema y una fila `en_curso`, que pasa a `error` al repetir esa medida | No, manual (con la versión de tres formatos) |
| Repetir la comparativa | Dos ejecuciones con los seis formatos: mismos tamaños y mismas conclusiones | No, manual |
| Carga real con `zstd` | 1 fichero, 20 filas idénticas byte a byte a los TXT; la carga del 24-12, intacta | No, manual (con libros de prueba, sí) |

### Lo que no se cubre

- Los tiempos son de un solo equipo y de 5,6 MB. No se ha medido con volúmenes grandes ni sin la caché del sistema.
- Cada medida incluye unos 5 ms del registro en PostgreSQL. Pesa sobre todo en las lecturas, que duran entre 25 y 50 ms.
- No se han probado otros niveles de `zstd`.
- La carga del 24-12 sigue en `snappy` y en dos ficheros. Se lee igual, porque cada fichero Parquet indica su compresión.
- La carpeta temporal que deja un `kill -9` no la borra el programa.

## F4 · De Kafka a PostgreSQL (02-01-2027)

**Resultado:** un defecto corregido. Pasan las 91 pruebas del proyecto, 14 de ellas de esta fase. Además, se enviaron 254 mensajes al topic real, con cortes a propósito: se guardaron todos y `kafka_dbo` siguió con una sola fila.

### Defecto encontrado y corregido

| Defecto | Antes | Ahora |
|---|---|---|
| Espera tras un corte brusco | El consumidor nuevo parecía colgado: Kafka esperaba hasta 45 s (valor por defecto) para dar por perdido al anterior | Espera 10 s; retomó los mensajes en 11 s |

### Casos probados

| Caso | Resultado | Prueba automática |
|---|---|---|
| Varios mensajes distintos | Una sola fila, la del último | Sí |
| 50 repeticiones de una frase | 50 cargas `ok` en `tracking` y una fila, con el offset 49 | Sí |
| Tildes, comillas, emoji y espacios al principio y al final | Texto idéntico | Sí |
| Falla el `INSERT` después del `TRUNCATE` | Se conserva la fila anterior; el mensaje se procesa al rearrancar | Sí |
| Mensaje nulo, vacío, con NUL, de más de 8.000 caracteres o que no es UTF-8 | No se guarda; queda como `error` y se sigue con el siguiente | Sí |
| Tabla bloqueada por otra sesión | Error a los 10 s; el mensaje no se pierde | Sí |
| Rearrancar el consumidor | No repite lo ya confirmado | Sí |
| Topic inexistente o Kafka apagado al empezar | Error claro | Sí (con Kafka apagado, solo el productor) |
| Ctrl+C | Salida limpia en los dos programas | Sí |
| Consumidor matado con `kill -9` mientras llegaban mensajes, dos veces | No se perdió ninguno. El que estaba a medias quedó como `error` y se volvió a procesar | No, manual |
| PostgreSQL apagado con el consumidor escuchando | Termina con error; al rearrancar guarda el mensaje pendiente | No, manual |
| Kafka apagado con el consumidor escuchando | Termina con error; al rearrancar sigue por donde iba | No, manual |
| Un mensaje que tarda 20 s en procesarse | Kafka no expulsa al consumidor ni repite el mensaje | No, manual |

### Lo que no se cubre

- Si el corte ocurre después de guardar y antes de confirmar, el mensaje se procesa dos veces. En DBO no cambia el resultado, pero en `tracking` aparecen dos cargas.
- El consumidor no se reinicia solo: si termina con error, hay que arrancarlo a mano.
- No se ha probado con dos consumidores a la vez. Con una sola partición, solo trabajaría uno.
- No se ha medido cuántos mensajes por segundo admite. Cada uno abre varias conexiones a PostgreSQL: suficiente para frases escritas a mano, no para un volumen grande.

## F5 · Detector, staging de los libros y buscador (02-01-2027)

**Resultado:** cinco defectos corregidos. Pasan las 168 pruebas del proyecto. La carga real tiene 1.778 filas de los 20 libros, sin nulos.

### Defectos encontrados y corregidos

| Defecto | Antes | Ahora |
|---|---|---|
| Buscar *rosa*, *violeta* o *castaño* como cosa | Siempre salía vacío: el detector no guardaba un color como palabra | «Rosa blanca» se guarda como *rosa* en blanco; *rosa* tiene 20 casos |
| Apellido Pardo contado como color | 34 de las 69 filas de *pardo* eran el apellido | «Pardo» con mayúscula se descarta, salvo al empezar una frase. Se quitaron esas 34 filas y ninguna más |
| *Rosa*, *violeta* y *castaño* confundidos con la flor, el árbol o un nombre | «Frescas rosas» o «gritaba Rosa» contaban como color | Solo son color con la cosa justo delante |
| «Conchas de color rosa» | Se guardaba *color* | Se guarda *conchas* |
| Verbos pegados al color | «Jaulas doradas animan» guardaba también *animan* | Palabra y color tienen que concordar en número |

### Casos probados

| Caso | Resultado | Prueba automática |
|---|---|---|
| Texto de recuento conocido | Coincide exactamente | Sí |
| 50 frases iguales | 50 hallazgos | Sí, sin pasar por Kafka |
| Comparación con un recuento previo hecho con otro programa | Con las primeras reglas, antes de las mejoras, estaban sus 2.128 pares. Solo se añaden los 24 de *rosa* y *violeta* como cosa y los de *rubio* y *castaño*, que no se contaban | No, manual |
| Fallo al escribir, o faltan filas | Carga anterior intacta; tracking en `error` | Sí |
| Proceso matado con `kill -9` al escribir | Carga anterior intacta; la siguiente ejecución limpia los restos y carga bien | No, manual |
| Libro sin las marcas de Gutenberg | Error que lo nombra; no se escribe nada | Sí |
| Repetir la carga del mismo día | La sustituye: mismas filas y mismo tamaño | Sí, y también con la carga real |
| Corrección que no encaja, con datos vacíos o con otras columnas | Error; no se escribe nada | Sí |
| Buscar sin staging, sin resultados o con un término no válido | Mensaje claro | Sí |

### Calidad de los resultados

Al revisar 15 frases de *rosa*, solo una era claramente correcta: el resto eran flores, nombres o la palabra «color». Se cambiaron las reglas y se leyeron todas las filas, no una muestra:

| Paso | Filas |
|---|---|
| Detector inicial, con el filtro de Pardo | 2.252 |
| Con las reglas nuevas (número, «color», *rosa*, *violeta* y *castaño*) | 2.041 |
| Tras quitar 263 a mano | 1.778 |

- Antes de la revisión sobraban, por tanto, unas 470 filas: más del 20 %.
- *Rosa* pasa de 135 filas a 33; *violeta*, a 14, y *castaño*, a 7.
- La carga real coincide fila a fila con la lista revisada.
- La revisión la hizo una IA leyendo cada pareja con unas pocas palabras de contexto. Puede quedar algún error.

### Lo que no se cubre

- No se ha medido cuántos pares se pierden por usar solo la palabra pegada.
- Las reglas nuevas pierden algún caso bueno, como «senos rosas», «repis azul» o «rayas verde y rosa».
- Siguen contando las portadas, índices y anuncios de los propios libros, como «El gato negro» en un índice.
- Un libro nuevo no tiene correcciones: habría que leer sus filas.
- No se ha probado con un volumen mayor que los 20 libros.
