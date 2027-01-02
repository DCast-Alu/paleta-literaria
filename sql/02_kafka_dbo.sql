-- DBO de Kafka: una sola fila con el último mensaje recibido (TRUNCATE + INSERT).
-- Se puede ejecutar varias veces: si la tabla ya existe, no hace nada.
CREATE TABLE IF NOT EXISTS kafka_dbo (
    mensaje       TEXT        NOT NULL,   -- texto tal como llegó, sin transformar
    topic         TEXT        NOT NULL,   -- topic de Kafka
    particion     INTEGER     NOT NULL,   -- partición del topic
    kafka_offset  BIGINT      NOT NULL,   -- posición del mensaje en la partición
    recibido_en   TIMESTAMPTZ NOT NULL    -- cuándo lo guardó el consumidor
);
