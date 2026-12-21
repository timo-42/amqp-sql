DO $priority$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=14 THEN RETURN; END IF;
    ALTER TABLE amqp.subscriptions ADD COLUMN priority bigint NOT NULL DEFAULT 0,
        ADD COLUMN ready_until timestamptz NOT NULL DEFAULT '-infinity',
        ADD COLUMN last_turn bigint NOT NULL DEFAULT 0;
    -- At one billion turns/s this sequence lasts more than 292 years.
    CREATE SEQUENCE amqp.consumer_turn AS bigint NO CYCLE CACHE 1;
    CREATE INDEX subscription_priority ON amqp.subscriptions(queue_id,priority DESC,last_turn,owner_id,token);
    DROP FUNCTION amqp.subscribe, amqp.subscription_queue;

    CREATE OR REPLACE FUNCTION amqp.subscribe(p_name text,p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,p_exclusive boolean DEFAULT false,p_priority bigint DEFAULT 0)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint; automatic boolean; instant timestamptz; ready timestamptz;
    BEGIN
        SELECT t.id,t.auto_delete INTO q,automatic FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        instant:=clock_timestamp();
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q
                   AND expires>instant AND (p_exclusive OR exclusive_consumer))
            THEN RETURN 403; END IF;
        IF automatic AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q)
           AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant)
            THEN RETURN 404; END IF;
        -- A sole consumer needs only the ordinary registration lease.
        -- On contention, bound its advantage even if its broker has stalled.
        ready:='infinity';
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant) THEN
            ready:=instant+interval '2 seconds';
            UPDATE amqp.subscriptions SET ready_until=ready WHERE queue_id=q
                AND expires>instant AND ready_until='infinity';
        END IF;
        INSERT INTO amqp.subscriptions(owner_id,token,client,channel,queue_id,expires,exclusive_consumer,priority,ready_until)
            VALUES(p_owner,p_token,p_client,p_channel,q,
            instant+interval '60 seconds',p_exclusive,p_priority,ready);
        UPDATE amqp.queues SET idle_until=NULL WHERE id=q AND idle_until IS NOT NULL;
        RETURN 0;
    END
    $fn$;

    -- Readiness expires independently of ownership. A stalled connection
    -- must not suppress a lower-priority consumer for an entire lease.
    CREATE FUNCTION amqp.subscription_queue(p_owner bigint,p_token bigint,p_ready boolean DEFAULT true)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint; until_time timestamptz; active timestamptz; instant timestamptz;
    BEGIN
        SELECT queue_id,expires,ready_until INTO q,until_time,active FROM amqp.subscriptions
            WHERE owner_id=p_owner AND token=p_token;
        instant:=clock_timestamp();
        IF NOT FOUND OR until_time<=instant THEN RETURN 0; END IF;
        IF until_time<=instant+interval '30 seconds'
           OR (p_ready AND active<=instant+interval '1 second')
           OR (NOT p_ready AND active<>'-infinity') THEN
            PERFORM id FROM amqp.queues WHERE id=q FOR NO KEY UPDATE;
            IF NOT FOUND THEN RETURN 0; END IF;
            instant:=clock_timestamp();
            UPDATE amqp.subscriptions SET
                expires=CASE WHEN expires<=instant+interval '30 seconds'
                    THEN instant+interval '60 seconds' ELSE expires END,
                ready_until=CASE WHEN NOT p_ready THEN '-infinity'
                    WHEN EXISTS (SELECT 1 FROM amqp.subscriptions peer WHERE peer.queue_id=q
                        AND (peer.owner_id,peer.token)<>(p_owner,p_token) AND peer.expires>instant)
                    THEN instant+interval '2 seconds' ELSE 'infinity' END
                WHERE owner_id=p_owner AND token=p_token AND expires>instant;
            IF NOT FOUND THEN RETURN 0; END IF;
        END IF;
        RETURN q;
    END
    $fn$;

    DROP FUNCTION amqp.pull;
    CREATE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint,
                              p_token bigint DEFAULT NULL)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        q bigint;
        fence bigint;
        released bigint; returned_bytes bigint;
        item record;
        pinned bigint;
        winner record;
        instant timestamptz;
    BEGIN
        code:=0;
        receiver:=receiver_id;
        SELECT t.id INTO q FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=qname;
        IF NOT FOUND THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF p_token IS NOT NULL THEN
            -- Serialize selection with the claim. An active lease makes
            -- subscribers on other dispatchers ineligible until release.
            SELECT CASE WHEN lease_until>clock_timestamp() THEN lease_owner END
                INTO STRICT pinned FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
            IF pinned IS NOT NULL AND pinned<>owner_id THEN RETURN NEXT; RETURN; END IF;
            instant:=clock_timestamp();
            SELECT s.owner_id,s.token,s.priority INTO winner FROM amqp.subscriptions s
                WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                    AND (pinned IS NULL OR s.owner_id=pinned)
                ORDER BY s.priority DESC,s.last_turn,s.owner_id,s.token LIMIT 1;
            IF NOT FOUND OR winner.owner_id<>owner_id OR winner.token<>p_token THEN
                RETURN NEXT; RETURN;
            END IF;
        END IF;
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
            IF p_token IS NOT NULL THEN
                -- Only competing consumers need a round-robin update.
                UPDATE amqp.subscriptions mine SET last_turn=nextval('amqp.consumer_turn')
                  WHERE mine.owner_id=pull.owner_id AND mine.token=p_token
                    AND EXISTS (SELECT 1 FROM amqp.subscriptions peer
                        WHERE peer.queue_id=q AND peer.priority=winner.priority
                          AND (peer.owner_id,peer.token)<>(pull.owner_id,p_token));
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

    UPDATE amqp.schema_version SET version=14;
END
$priority$;
