DO $limits$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=10 THEN RETURN; END IF;
    -- Existing queues have no length arguments. Leave their ready byte
    -- counter NULL so upgrade needs no scan of the immutable message log.
    ALTER TABLE amqp.dispatch
        ADD COLUMN max_length bigint CHECK (max_length>=0),
        ADD COLUMN max_bytes bigint CHECK (max_bytes>=0),
        ADD COLUMN reject_publish boolean NOT NULL DEFAULT false,
        ADD COLUMN ready_bytes bigint CHECK (ready_bytes>=0),
        ADD CONSTRAINT byte_tracking CHECK ((max_bytes IS NULL)=(ready_bytes IS NULL));
    ALTER TABLE amqp.outstanding ADD COLUMN body_bytes bigint NOT NULL DEFAULT 0 CHECK (body_bytes>=0);

    DROP FUNCTION amqp.open_queue;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_length IS NULL OR p_bytes IS NULL OR p_overflow IS NULL
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 1 THEN
            RAISE EXCEPTION 'invalid length arguments';
        END IF;
        IF p_length>=0 OR p_bytes>=0 OR p_overflow>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow);
        END IF;
        qname:=CASE WHEN p_name='' AND NOT p_passive THEN 'amq.gen-'||gen_random_uuid()::text ELSE p_name END;
        PERFORM amqp.queue_access(qname,p_owner,p_client,CASE WHEN p_passive THEN 'passive' ELSE 'declare' END);
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND (SELECT count(*) FROM amqp.queues WHERE vhost=host)>=p_max THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,args,p_limit,p_leased);
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0) THEN
                UPDATE amqp.dispatch SET max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow=1
                    WHERE queue_id=qid;
            END IF;
            IF p_exclusive AND owned IS NULL THEN
                UPDATE amqp.queues SET exclusive_owner=p_owner,exclusive_client=p_client,
                    exclusive_until=clock_timestamp()+interval '60 seconds' WHERE id=qid;
            END IF;
        END IF;
        SELECT ready INTO STRICT ready_count FROM amqp.dispatch WHERE queue_id=qid;
        SELECT count(*) INTO consumers FROM amqp.subscriptions WHERE queue_id=qid AND expires>statement_timestamp();
        RETURN NEXT;
    END
    $fn$;


    -- Dispatch is locked before publication, settlement and lease recovery.
    -- Returned deliveries precede the unread range. Never modify message rows.
    CREATE FUNCTION amqp.trim_ready() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE chosen bigint; body_size bigint; stored_size bigint;
    BEGIN
        IF NEW.ready=0 THEN
            IF NEW.max_bytes IS NOT NULL THEN NEW.ready_bytes:=0; END IF;
            RETURN NEW;
        END IF;
        IF NEW.reject_publish OR NEW.ready<=OLD.ready THEN RETURN NEW; END IF;
        -- Bound synchronous eviction even for a long prefix of empty bodies.
        -- Lease recovery may restore a full configured delivery window.
        -- Its returned prefix can be larger than the normal append budget.
        FOR step IN 1..CASE WHEN NEW.leased<OLD.leased THEN greatest(256,OLD.max_leased)
                            ELSE 256 END LOOP
            IF (NEW.max_length IS NULL OR NEW.ready<=NEW.max_length)
               AND (NEW.max_bytes IS NULL OR NEW.ready_bytes<=NEW.max_bytes) THEN
                RETURN NEW;
            END IF;
            SELECT seq INTO chosen FROM amqp.outstanding
                WHERE queue_id=NEW.queue_id AND delivery IS NULL ORDER BY seq LIMIT 1;
            IF FOUND THEN
                DELETE FROM amqp.outstanding WHERE queue_id=NEW.queue_id AND seq=chosen;
            ELSE
                SELECT seq INTO STRICT chosen FROM amqp.messages
                    WHERE queue_id=NEW.queue_id AND seq>NEW.cursor_seq ORDER BY seq LIMIT 1;
                NEW.cursor_seq:=chosen;
            END IF;
            SELECT octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT body_size,stored_size FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=chosen;
            NEW.ready:=NEW.ready-1;
            NEW.ready_bytes:=NEW.ready_bytes-body_size;
            NEW.live_bytes:=NEW.live_bytes-stored_size;
        END LOOP;
        IF NEW.ready>NEW.max_length OR NEW.ready_bytes>NEW.max_bytes THEN
            RAISE EXCEPTION 'queue eviction budget exhausted' USING ERRCODE='AQ506';
        END IF;
        RETURN NEW;
    END
    $fn$;
    CREATE TRIGGER trim_ready BEFORE UPDATE OF ready ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.max_length IS NOT NULL OR NEW.max_bytes IS NOT NULL)
        EXECUTE FUNCTION amqp.trim_ready();

    CREATE OR REPLACE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        host bigint;
        previous bigint;
        targets bigint;
        locked bigint;
        bytes bigint;
        body_size bigint:=octet_length(p_body);
        accepted bigint[];
    BEGIN
        SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
            WHERE id=p_publisher FOR UPDATE;
        IF p_seq IS NULL OR p_seq < 1 THEN RAISE EXCEPTION 'invalid publish sequence'; END IF;
        IF p_seq <= previous THEN RETURN false; END IF;
        IF p_seq <> previous+1 THEN RAISE EXCEPTION 'publish sequence gap'; END IF;
        IF p_queues IS NULL OR array_position(p_queues,NULL) IS NOT NULL THEN
            RAISE EXCEPTION 'missing publish target';
        END IF;
        bytes := octet_length(p_properties)::bigint + octet_length(p_body);
        SELECT count(DISTINCT target) INTO targets FROM unnest(p_queues) AS t(target);
        -- Keep the global storage ceiling atomic. Queue-specific rejection
        -- skips only the full targets and returns a negative confirmation.
        SELECT count(*),coalesce(array_agg(queue_id) FILTER (WHERE NOT reject_publish
             OR ((max_length IS NULL OR ready<max_length)
             AND (max_bytes IS NULL OR ready_bytes<=max_bytes-body_size))),'{}'::bigint[])
          INTO locked,accepted FROM (
            SELECT * FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND vhost=host
              AND (live_bytes<=byte_limit-bytes OR max_length IS NOT NULL OR max_bytes IS NOT NULL)
            ORDER BY queue_id FOR UPDATE
          ) d;
        IF locked<>targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher;
        RETURN cardinality(accepted)=targets;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.acquire(p_queue bigint, p_owner bigint, p_ttl_ms bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        released bigint := 0; returned_bytes bigint := 0;
        instant timestamptz;
    BEGIN
        IF p_owner IS NULL OR p_owner <= 0 OR p_ttl_ms IS NULL OR p_ttl_ms NOT BETWEEN 1 AND 3600000 THEN
            RAISE EXCEPTION 'invalid lease parameters';
        END IF;
        SELECT d.*
          INTO STRICT state FROM amqp.dispatch d WHERE d.queue_id=p_queue FOR UPDATE;
        instant := clock_timestamp();
        IF state.lease_until > instant THEN
            IF state.lease_owner <> p_owner THEN RETURN NULL; END IF;
        ELSE
            state.lease_epoch := state.lease_epoch + 1;
            WITH expired AS (
                UPDATE amqp.outstanding SET delivery=NULL
                    WHERE queue_id=p_queue AND delivery IS NOT NULL RETURNING body_bytes
            ) SELECT count(*),coalesce(sum(body_bytes),0) INTO released,returned_bytes FROM expired;
        END IF;
        UPDATE amqp.dispatch SET lease_owner=p_owner, lease_epoch=state.lease_epoch,
            lease_until=instant + p_ttl_ms * interval '1 millisecond',
            ready=ready+released,ready_bytes=ready_bytes+returned_bytes,leased=leased-released WHERE queue_id=p_queue;
        RETURN state.lease_epoch;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.lock_dispatch(p_queue bigint, p_owner bigint, p_epoch bigint)
    RETURNS amqp.dispatch LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
    BEGIN
        SELECT d.*
          INTO STRICT state FROM amqp.dispatch d WHERE d.queue_id=p_queue FOR UPDATE;
        IF state.lease_owner IS DISTINCT FROM p_owner OR state.lease_epoch IS DISTINCT FROM p_epoch
           OR state.lease_until <= clock_timestamp() THEN
            RAISE EXCEPTION 'stale dispatch lease';
        END IF;
        RETURN state;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint;
        bytes bigint := 0;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.ready = 0 THEN RETURN; END IF;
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
        SELECT m.exchange_name,m.routing_key,m.properties,m.body
            INTO STRICT exchange_name,routing_key,properties,body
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

    CREATE OR REPLACE FUNCTION amqp.settle(p_queue bigint,p_owner bigint,p_epoch bigint,
                                p_delivery bigint,p_requeue boolean)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        chosen bigint;
        bytes bigint;
    BEGIN
        IF p_requeue IS NULL THEN RAISE EXCEPTION 'missing settlement outcome'; END IF;
        PERFORM amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF p_requeue THEN
            UPDATE amqp.outstanding SET delivery=NULL
                WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch RETURNING body_bytes INTO bytes;
            IF NOT FOUND THEN RETURN false; END IF;
            UPDATE amqp.dispatch SET ready=ready+1,ready_bytes=ready_bytes+bytes,leased=leased-1 WHERE queue_id=p_queue;
        ELSE
            DELETE FROM amqp.outstanding
                WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch
                RETURNING seq INTO chosen;
            IF NOT FOUND THEN RETURN false; END IF;
            SELECT octet_length(properties)::bigint + octet_length(body) INTO STRICT bytes
                FROM amqp.messages WHERE seq=chosen AND queue_id=p_queue;
            UPDATE amqp.dispatch SET live_bytes=live_bytes-bytes,leased=leased-1 WHERE queue_id=p_queue;
        END IF;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea)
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
        END IF;
        UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=q AND leased=0;
        RETURN NEXT;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=10;
END
$limits$;
