-- Tabla de tracking: una fila por cada ejecución de cualquier proceso.
-- Se puede ejecutar varias veces: si la tabla ya existe, no hace nada.
CREATE TABLE IF NOT EXISTS tracking (
    id_carga    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- lo genera la base de datos
    load_date   DATE        NOT NULL,   -- fecha de carga
    layer       TEXT        NOT NULL,   -- capa: dbo, staging...
    step        TEXT        NOT NULL,   -- paso o proceso concreto
    source      TEXT        NOT NULL,   -- fuente de los datos: libros, kafka...
    rows        BIGINT,                 -- filas o líneas procesadas
    size_bytes  BIGINT,                 -- tamaño en bytes
    start_date  TIMESTAMPTZ NOT NULL,   -- cuándo empezó
    end_date    TIMESTAMPTZ,            -- cuándo terminó (vacío mientras corre o si se cortó de golpe)
    status      TEXT        NOT NULL CHECK (status IN ('en_curso', 'ok', 'error')),
    error_msg   TEXT                    -- solo si terminó con error
);
