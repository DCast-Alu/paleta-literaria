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
