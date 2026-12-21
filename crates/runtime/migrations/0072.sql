-- An acquired stream record is provisional until the coordinator discharges.
DO $stream_acquisition$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=72 THEN RETURN; END IF;
    CREATE OR REPLACE FUNCTION amqp.abort_stream(own bigint,tok bigint,recv bigint,delivery_tag bigint,pos bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE saved boolean;
    BEGIN
        -- Lock durable_sources before subscriptions to match subscribe_durable / close_source.
        PERFORM 1 FROM amqp.durable_sources
          WHERE owner_id=own AND token=tok AND vhost=amqp.active_vhost() FOR UPDATE;

        UPDATE amqp.subscriptions s SET stream_pos=least(s.stream_pos,pos)
          FROM amqp.queues q WHERE s.owner_id=own AND s.token=tok AND s.stream_pos IS NOT NULL
          AND s.queue_id=q.id AND q.vhost=amqp.active_vhost() AND s.expires>clock_timestamp()
          AND pos>=0 RETURNING s.persistent INTO STRICT saved;

        DELETE FROM amqp.retired r WHERE r.owner_id=own AND r.receiver=recv AND r.tag=delivery_tag
          AND (NOT saved OR (r.source_token=tok AND r.source_offset=pos));
        IF NOT FOUND THEN RAISE EXCEPTION 'missing stream acquisition'; END IF;

        -- Slots may have been reused in any order. All subsequent acquisitions
        -- belong to this same transaction. Earlier outstanding holes survive.
        IF saved THEN
            UPDATE amqp.durable_sources d SET checkpoint=least(d.checkpoint,pos),
              pending=ARRAY(SELECT p FROM unnest(d.pending) p WHERE p<pos ORDER BY p)
            WHERE d.owner_id=own AND d.token=tok AND d.vhost=amqp.active_vhost();
            IF NOT FOUND THEN RAISE EXCEPTION 'lost durable source'; END IF;
        END IF;
        RETURN 1;
    END
    $f$;
    UPDATE amqp.schema_version SET version=72;
END
$stream_acquisition$;
