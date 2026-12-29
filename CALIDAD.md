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
