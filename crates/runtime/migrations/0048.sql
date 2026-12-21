DO $recovery$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=48 THEN RETURN; END IF;
    -- Negative boundaries reserve every tag through the absolute value.
    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint, failed boolean, held bigint[])
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        ceiling bigint;
        item record;
        total bigint:=0;
        matched boolean:=false;
    BEGIN
        IF receiver_id<=0 OR last_tag<0 OR (last_tag=0 AND NOT many) OR maximum<=0 THEN
            RAISE EXCEPTION 'invalid settlement';
        END IF;
        IF held IS NULL OR cardinality(held)>32 OR array_position(held,NULL) IS NOT NULL THEN
            RAISE EXCEPTION 'invalid delivery reservations';
        END IF;
        SELECT -least(0,min(boundary)) INTO ceiling FROM unnest(held) boundary;
        -- Serialize with deletion before deciding whether each tag is live
        -- or retired. All locks use the same increasing order as publish.
        PERFORM queue_id FROM amqp.dispatch WHERE queue_id IN
            (SELECT queue_id FROM amqp.outstanding WHERE receiver=receiver_id
             AND delivery IS NOT NULL AND tag>ceiling AND tag<>ALL(held) AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag))))
            ORDER BY queue_id FOR UPDATE;
        WITH cleared AS (
            DELETE FROM amqp.retired r WHERE r.receiver=receiver_id AND r.owner_id=finish_deliveries.owner_id
                AND r.tag>ceiling AND r.tag<>ALL(held) AND r.expires>clock_timestamp() AND (r.tag=last_tag OR (many AND (last_tag=0 OR r.tag<last_tag)))
            RETURNING r.tag
        ) SELECT count(*),coalesce(bool_or(tag=last_tag),false) INTO total,matched FROM cleared;
        IF total>maximum THEN RAISE EXCEPTION 'delivery limit exceeded'; END IF;
        FOR item IN SELECT queue_id,epoch,delivery,tag FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL
              AND tag>ceiling AND tag<>ALL(held) AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag)))
            ORDER BY queue_id,tag LIMIT maximum+1
        LOOP
            IF total>=maximum OR NOT amqp.settle(item.queue_id,owner_id,item.epoch,item.delivery,retry,failed) THEN
                RAISE EXCEPTION 'invalid delivery';
            END IF;
            UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=item.queue_id AND leased=0;
            matched:=matched OR item.tag=last_tag;
            total:=total+1;
        END LOOP;
        IF last_tag<>0 AND NOT matched THEN RAISE EXCEPTION 'unknown delivery tag'; END IF;
        settled:=total;
        -- Compare only deadlines from this receiver's monotonic clock.
        SELECT deadline_ns,tag INTO oldest,due_tag FROM (
            (SELECT deadline_ns,tag FROM amqp.outstanding WHERE receiver=receiver_id
                AND delivery IS NOT NULL ORDER BY deadline_ns,tag LIMIT 1)
            UNION ALL
            (SELECT deadline_ns,tag FROM amqp.retired WHERE receiver=receiver_id AND expires>clock_timestamp()
                ORDER BY deadline_ns,tag LIMIT 1)
        ) head ORDER BY deadline_ns,tag LIMIT 1;
        RETURN NEXT;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint, failed boolean DEFAULT NULL)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint) LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $fn$
        SELECT * FROM amqp.finish_deliveries($1,$2,$3,$4,$5,$6,$7,'{}'::bigint[])
    $fn$;

    UPDATE amqp.schema_version SET version=48;
END
$recovery$;
