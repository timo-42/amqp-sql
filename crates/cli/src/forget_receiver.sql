    host bigint;
    saved amqp.durable_sources%ROWTYPE;
BEGIN
    -- Follow subscribe_durable's host lock and recheck the exact generation.
    SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=requested FOR NO KEY UPDATE;
    SELECT * INTO STRICT saved FROM amqp.durable_sources
        WHERE vhost=host AND owner_id=own AND token=tok FOR UPDATE;
    IF EXISTS(SELECT FROM amqp.subscriptions WHERE owner_id=own AND token=tok FOR UPDATE) THEN
        RAISE EXCEPTION 'registration cleanup incomplete';
    END IF;
    PERFORM FROM amqp.dispatch WHERE queue_id=saved.queue_id FOR UPDATE;
    IF (SELECT count(*)>8 OR bool_or(queue_id<>saved.queue_id OR delivery IS NULL OR
            saved.checkpoint IS NOT NULL OR get_byte(saved.config,0)<>2 OR epoch<>0 OR provisional)
        FROM (SELECT queue_id,delivery,epoch,provisional FROM amqp.outstanding
              WHERE source_owner=own AND source_token=tok LIMIT 9) claims) THEN
        RAISE EXCEPTION 'delivery recovery incomplete';
    END IF;
    -- The forget_work trigger returns parked claims and updates dispatch atomically.
    DELETE FROM amqp.durable_sources WHERE vhost=host AND owner_id=own AND token=tok;
    IF NOT FOUND THEN RAISE EXCEPTION 'receiver disappeared'; END IF;
END $$;
COMMIT;
