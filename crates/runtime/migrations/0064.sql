DO $pending_age$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=64 THEN RETURN; END IF;
    -- One indexed seek per nonempty source, independent of the number of
    -- retries and pending records. The leading column still serves cascades.
    CREATE INDEX IF NOT EXISTS dead_origin_age ON amqp.dead_letters(queue_id,died);
    DROP INDEX IF EXISTS amqp.dead_origin;
    UPDATE amqp.schema_version SET version=64;
END
$pending_age$;
