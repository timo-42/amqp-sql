-- Continues the migration transaction under the same advisory lock.
DO $delivery$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=2 THEN RETURN; END IF;
    ALTER TABLE amqp.outstanding ADD COLUMN receiver bigint,
        ADD COLUMN tag bigint, ADD COLUMN issued_ns bigint, ADD COLUMN expires timestamptz;
    CREATE UNIQUE INDEX channel_tags ON amqp.outstanding(receiver,tag)
        WHERE delivery IS NOT NULL AND receiver IS NOT NULL;
    CREATE INDEX delivery_expiry ON amqp.outstanding(queue_id,expires)
        WHERE delivery IS NOT NULL;

    -- Channel identifiers come from a noncycling sequence. Even a reconnect
    -- using the same socket slot and channel number gets a fresh identifier.
    CREATE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        q bigint;
        fence bigint;
        released bigint;
        item record;
        instant timestamptz;
    BEGIN
        code:=0;
        receiver:=receiver_id;
        SELECT t.id INTO q FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=qname;
        IF NOT FOUND THEN code:=404; RETURN NEXT; RETURN; END IF;
        fence:=amqp.acquire(q,owner_id,60000);
        IF fence IS NULL THEN code:=506; RETURN NEXT; RETURN; END IF;
        -- A busy queue can keep its lease indefinitely. Also expire individual
        -- deliveries whose client disappeared while cleanup was unavailable.
        instant:=clock_timestamp();
        UPDATE amqp.outstanding SET delivery=NULL WHERE queue_id=q
            AND delivery IS NOT NULL AND expires<=instant;
        GET DIAGNOSTICS released = ROW_COUNT;
        IF released>0 THEN
            UPDATE amqp.dispatch SET ready=ready+released,leased=leased-released WHERE queue_id=q;
        END IF;
        SELECT * INTO item FROM amqp.claim(q,owner_id,fence,automatic);
        IF FOUND THEN
            IF octet_length(item.properties)::bigint+octet_length(item.body)>capacity
               OR octet_length(item.properties)::bigint+20>frame_limit THEN
                RAISE EXCEPTION 'message exceeds negotiated limits';
            END IF;
            IF NOT automatic THEN
                IF receiver=0 THEN receiver:=nextval('amqp.instance_id'); END IF;
                UPDATE amqp.outstanding SET receiver=pull.receiver,tag=next_tag,issued_ns=issued,
                    expires=clock_timestamp()+interval '60 seconds'
                    WHERE delivery=item.delivery_id;
                IF NOT FOUND THEN RAISE EXCEPTION 'missing delivery'; END IF;
            END IF;
            again:=item.redelivered;
            left_count:=item.remaining;
            exchange_name:=item.exchange_name;
            routing_key:=item.routing_key;
            properties:=item.properties;
            body:=item.body;
        END IF;
        UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=q AND leased=0;
        RETURN NEXT;
    END
    $fn$;

    CREATE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint)
    RETURNS TABLE(settled bigint,oldest bigint) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        item record;
        total bigint:=0;
        matched boolean:=false;
    BEGIN
        IF receiver_id<=0 OR last_tag<0 OR (last_tag=0 AND NOT many) OR maximum<=0 THEN
            RAISE EXCEPTION 'invalid settlement';
        END IF;
        FOR item IN SELECT queue_id,epoch,delivery,tag FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL
              AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag)))
            ORDER BY queue_id,tag LIMIT maximum+1
        LOOP
            IF total>=maximum OR NOT amqp.settle(item.queue_id,owner_id,item.epoch,item.delivery,retry) THEN
                RAISE EXCEPTION 'invalid delivery';
            END IF;
            UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=item.queue_id AND leased=0;
            matched:=matched OR item.tag=last_tag;
            total:=total+1;
        END LOOP;
        IF last_tag<>0 AND NOT matched THEN RAISE EXCEPTION 'unknown delivery tag'; END IF;
        settled:=total;
        -- Echo only the originating process's monotonic clock sample.
        SELECT issued_ns INTO oldest FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL ORDER BY tag LIMIT 1;
        RETURN NEXT;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=2;
END
$delivery$;
