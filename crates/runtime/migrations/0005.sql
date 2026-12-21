DO $maintenance$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=5 THEN RETURN; END IF;
    CREATE UNIQUE INDEX segments_end ON amqp.segments(end_seq);
    CREATE FUNCTION amqp.maintain_segments(after_seq bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET lock_timeout = '10ms' AS $fn$
    DECLARE
        high_water bigint;
        candidate amqp.segments%ROWTYPE;
    BEGIN
        -- Read the frontier after serializing with other instances. A lost
        -- response is safe to retry even when the previous DDL committed.
        IF current_setting('transaction_isolation') <> 'read committed' THEN
            RAISE EXCEPTION 'maintenance requires read committed';
        END IF;
        IF NOT pg_try_advisory_xact_lock(1634562416,2) THEN RETURN -1; END IF;
        SELECT last_value INTO high_water FROM amqp.message_seq;
        IF (SELECT max(end_seq) FROM amqp.segments) - high_water <= 65536 THEN
            LOCK TABLE ONLY amqp.messages IN ACCESS EXCLUSIVE MODE NOWAIT;
            PERFORM amqp.prepare_segment();
            RETURN after_seq;
        END IF;

        -- Walk past pins. Zero wraps the next pass to the oldest range.
        SELECT * INTO candidate FROM amqp.segments
            WHERE first_seq > after_seq ORDER BY first_seq LIMIT 1;
        IF NOT FOUND OR candidate.end_seq > high_water THEN RETURN 0; END IF;
        -- Avoid locking the parent exclusively just to rediscover a pin.
        -- reclaim_segment repeats both tests under lock before dropping.
        IF NOT EXISTS (SELECT 1 FROM amqp.outstanding
                       WHERE seq>=candidate.first_seq AND seq<candidate.end_seq)
           AND NOT EXISTS (SELECT 1 FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id
                           LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                           WHERE m.seq>=candidate.first_seq AND m.seq<candidate.end_seq
                           AND (d.queue_id IS NULL OR m.seq>d.cursor_seq)) THEN
            PERFORM amqp.reclaim_segment(candidate.first_seq);
        END IF;
        RETURN candidate.first_seq;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=5;
END
$maintenance$;
