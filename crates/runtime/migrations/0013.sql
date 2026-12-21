DO $absolute$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=13 THEN RETURN; END IF;
    -- The original property is independent of the effective queue deadline.
    ALTER TABLE amqp.messages ADD COLUMN absolute_ms bigint;
    DROP FUNCTION amqp.publish_graph, amqp.publish_named, amqp.publish, amqp.pull, amqp.claim;

    CREATE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        host bigint;
        previous bigint;
        targets bigint;
        locked bigint;
        bytes bigint;
        expired bigint;
        body_size bigint:=octet_length(p_body);
        accepted bigint[];
        instant timestamptz;
        absolute_deadline timestamptz;
    BEGIN
        SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
            WHERE id=p_publisher FOR UPDATE;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 THEN
            RAISE EXCEPTION 'invalid expiration';
        END IF;
        IF p_absolute IS NULL OR p_absolute NOT BETWEEN -1 AND 9007199254740991 THEN
            RAISE EXCEPTION 'invalid absolute expiration';
        END IF;
        IF p_absolute>=0 THEN
            -- Whole 24-hour periods avoid local calendar/DST adjustments.
            -- Keep the fractional day exact even at the timestamp limit.
            absolute_deadline:=timestamptz 'epoch'+(p_absolute/86400000)*interval '24 hours'
                               +(p_absolute%86400000)*interval '1 millisecond';
        END IF;
        IF p_seq IS NULL OR p_seq < 1 THEN RAISE EXCEPTION 'invalid publish sequence'; END IF;
        IF p_seq <= previous THEN RETURN false; END IF;
        IF p_seq <> previous+1 THEN RAISE EXCEPTION 'publish sequence gap'; END IF;
        IF p_queues IS NULL OR array_position(p_queues,NULL) IS NOT NULL THEN
            RAISE EXCEPTION 'missing publish target';
        END IF;
        SELECT count(DISTINCT target) INTO targets FROM unnest(p_queues) AS t(target);
        -- Lock the entire target set in order before expiring any head.
        WITH held AS MATERIALIZED (
            SELECT queue_id,head_expires FROM amqp.dispatch WHERE queue_id=ANY(p_queues)
                AND vhost=host ORDER BY queue_id FOR UPDATE
        ) SELECT count(*),sum(CASE WHEN head_expires<=clock_timestamp()
                    THEN amqp.expire_ready(queue_id) ELSE 0 END) INTO locked,expired FROM held;
        IF locked<>targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        bytes:=octet_length(p_properties)::bigint+body_size;
        -- Keep the global storage ceiling atomic. Queue-specific rejection
        -- skips only the full targets and returns a negative confirmation.
        SELECT count(*),coalesce(array_agg(queue_id) FILTER (WHERE NOT reject_publish
             OR ((max_length IS NULL OR ready<max_length)
             AND (max_bytes IS NULL OR ready_bytes<=max_bytes-body_size))),'{}'::bigint[])
          INTO locked,accepted FROM (
            SELECT * FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND vhost=host
              AND (live_bytes<=byte_limit-bytes OR max_length IS NOT NULL OR max_bytes IS NOT NULL)
          ) d;
        IF locked<>targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        instant:=clock_timestamp();
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at,absolute_ms)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                least(absolute_deadline,instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond'),
                nullif(p_absolute,-1)
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0 OR p_absolute>=0
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher;
        RETURN cardinality(accepted)=targets;
    END
    $fn$;

    CREATE FUNCTION amqp.publish_named(sender bigint, sequence_number bigint, targets bigint[],
                  source_id bigint, expected_revision bigint, exchange_name bytea,
                  routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        PERFORM id FROM amqp.exchanges WHERE id=source_id AND revision=expected_revision
            AND NOT internal AND convert_to(name,'UTF8')=exchange_name FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,targets,exchange_name,routing_key,properties,body,p_ttl,p_absolute);
    END
    $fn$;

    CREATE FUNCTION amqp.publish_graph(sender bigint, sequence_number bigint, targets bigint[],
                  versions bigint[], exchange_name bytea, routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE host bigint; matched bigint;
    BEGIN
        IF cardinality(versions)=2 THEN
            RETURN amqp.publish_named(sender,sequence_number,targets,versions[1],versions[2],
                                      exchange_name,routing_key,properties,body,p_ttl,p_absolute);
        END IF;
        IF versions IS NULL OR cardinality(versions)<4 OR cardinality(versions)%2<>0 THEN
            RAISE EXCEPTION 'invalid routing snapshot';
        END IF;
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR SHARE;
        SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
            JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
            WHERE i<>1 OR (NOT e.internal AND convert_to(e.name,'UTF8')=exchange_name);
        IF matched<>cardinality(versions)/2 THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,ARRAY(SELECT DISTINCT q FROM unnest(targets) q),
                            exchange_name,routing_key,properties,body,p_ttl,p_absolute);
    END
    $fn$;

    CREATE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint;
        bytes bigint := 0;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.head_expires<=clock_timestamp() THEN
            PERFORM amqp.expire_ready(p_queue);
            state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        END IF;
        IF state.ready=0 THEN RETURN; END IF;
        IF state.head_expires IS NOT NULL THEN
            ttl_left:=least(4294967295,ceil(extract(epoch FROM state.head_expires-clock_timestamp())*1000))::bigint;
            IF ttl_left<=0 THEN RETURN; END IF;
        END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        SELECT o.seq INTO chosen FROM amqp.outstanding o
            WHERE o.queue_id=p_queue AND o.delivery IS NULL ORDER BY o.seq LIMIT 1;
        redelivered := FOUND;
        IF NOT redelivered THEN
            SELECT m.seq INTO STRICT chosen FROM amqp.messages m
                WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq ORDER BY m.seq LIMIT 1;
            state.cursor_seq := chosen;
        END IF;
        SELECT m.exchange_name,m.routing_key,m.properties,m.body,m.absolute_ms
            INTO STRICT exchange_name,routing_key,properties,body,absolute_ms
            FROM amqp.messages m WHERE m.seq=chosen AND m.queue_id=p_queue;
        IF p_auto_ack THEN
            IF redelivered THEN
                DELETE FROM amqp.outstanding WHERE queue_id=p_queue AND seq=chosen;
            END IF;
            bytes := octet_length(properties)::bigint + octet_length(body);
        ELSE
            state.leased := state.leased+1;
            delivery_id := nextval('amqp.delivery_id');
            IF redelivered THEN
                UPDATE amqp.outstanding SET delivery=delivery_id,epoch=p_epoch
                    WHERE queue_id=p_queue AND seq=chosen;
            ELSE
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,delivery,body_bytes)
                    VALUES(p_queue,chosen,p_epoch,delivery_id,octet_length(body));
            END IF;
        END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            ready_bytes=ready_bytes-octet_length(body),live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
        RETURN NEXT;
    END
    $fn$;

    CREATE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        q bigint;
        fence bigint;
        released bigint; returned_bytes bigint;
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
        WITH expired AS (
            UPDATE amqp.outstanding SET delivery=NULL WHERE queue_id=q
                AND delivery IS NOT NULL AND expires<=instant RETURNING body_bytes
        ) SELECT count(*),coalesce(sum(body_bytes),0) INTO released,returned_bytes FROM expired;
        IF released>0 THEN
            UPDATE amqp.dispatch SET ready=ready+released,ready_bytes=ready_bytes+returned_bytes,leased=leased-released WHERE queue_id=q;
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
            ttl_left:=item.ttl_left;
            absolute_ms:=item.absolute_ms;
        END IF;
        UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=q AND leased=0;
        RETURN NEXT;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=13;
END
$absolute$;
