DO $expiry$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=11 THEN RETURN; END IF;
    -- Old messages have no recorded enqueue instant. Never infer one from
    -- an untrusted client timestamp or rewrite existing partitions.
    ALTER TABLE amqp.messages ADD COLUMN expires_at timestamptz;
    ALTER TABLE amqp.dispatch
        ADD COLUMN message_ttl bigint CHECK (message_ttl BETWEEN 0 AND 9007199254740991),
        ADD COLUMN has_expiry boolean NOT NULL DEFAULT false,
        ADD COLUMN head_expires timestamptz;
    CREATE INDEX due_heads ON amqp.dispatch(head_expires,queue_id) WHERE head_expires IS NOT NULL;

    -- PostgreSQL runs this after trim_ready in trigger name order. Refresh
    -- the index only when the deliverable head can have changed.
    CREATE FUNCTION amqp.update_head_expiry() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE returned bigint;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.head_expires:=NULL;
            NEW.has_expiry:=NEW.leased>0;
        ELSIF OLD.ready=0 OR NEW.cursor_seq<>OLD.cursor_seq OR NEW.leased<>OLD.leased
              OR NEW.ready<=OLD.ready THEN
            SELECT seq INTO returned FROM amqp.outstanding
                WHERE queue_id=NEW.queue_id AND delivery IS NULL ORDER BY seq LIMIT 1;
            IF FOUND THEN
                SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                    WHERE queue_id=NEW.queue_id AND seq=returned;
            ELSE
                SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                    WHERE queue_id=NEW.queue_id AND seq>NEW.cursor_seq ORDER BY seq LIMIT 1;
            END IF;
        END IF;
        RETURN NEW;
    END
    $fn$;
    CREATE TRIGGER update_head_expiry BEFORE UPDATE OF ready ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.has_expiry) EXECUTE FUNCTION amqp.update_head_expiry();

    CREATE FUNCTION amqp.expire_ready(q bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE d amqp.dispatch%ROWTYPE; removed bigint:=0; chosen bigint;
            returned boolean; deadline timestamptz; body_size bigint; stored_size bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        FOR step IN 1..64 LOOP
            EXIT WHEN d.ready=0;
            SELECT seq INTO chosen FROM amqp.outstanding
                WHERE queue_id=q AND delivery IS NULL ORDER BY seq LIMIT 1;
            returned:=FOUND;
            IF NOT returned THEN
                SELECT seq INTO STRICT chosen FROM amqp.messages
                    WHERE queue_id=q AND seq>d.cursor_seq ORDER BY seq LIMIT 1;
            END IF;
            SELECT expires_at,octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT deadline,body_size,stored_size FROM amqp.messages WHERE queue_id=q AND seq=chosen;
            EXIT WHEN deadline IS NULL OR deadline>clock_timestamp();
            IF returned THEN
                DELETE FROM amqp.outstanding WHERE queue_id=q AND seq=chosen;
            ELSE
                d.cursor_seq:=chosen;
            END IF;
            d.ready:=d.ready-1;
            d.ready_bytes:=d.ready_bytes-body_size;
            d.live_bytes:=d.live_bytes-stored_size;
            removed:=removed+1;
        END LOOP;
        IF removed>0 THEN
            UPDATE amqp.dispatch SET cursor_seq=d.cursor_seq,ready=d.ready,
                ready_bytes=d.ready_bytes,live_bytes=d.live_bytes WHERE queue_id=q;
        END IF;
        RETURN removed;
    END
    $fn$;

    CREATE FUNCTION amqp.sweep_expired() RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint;
    BEGIN
        SELECT queue_id INTO q FROM amqp.dispatch WHERE head_expires<=statement_timestamp()
            ORDER BY head_expires,queue_id LIMIT 1 FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        RETURN amqp.expire_ready(q);
    END
    $fn$;

    DROP FUNCTION amqp.open_queue, amqp.publish_graph, amqp.publish_named, amqp.publish,
                  amqp.pull, amqp.claim;
    CREATE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 OR p_length IS NULL OR p_bytes IS NULL OR p_overflow IS NULL
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 1 THEN
            RAISE EXCEPTION 'invalid length arguments';
        END IF;
        IF p_length>=0 OR p_bytes>=0 OR p_overflow>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow);
        END IF;
        IF p_ttl>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow)||int8send(p_ttl);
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
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_ttl>=0) THEN
                UPDATE amqp.dispatch SET message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow=1
                    WHERE queue_id=qid;
            END IF;
            IF p_exclusive AND owned IS NULL THEN
                UPDATE amqp.queues SET exclusive_owner=p_owner,exclusive_client=p_client,
                    exclusive_until=clock_timestamp()+interval '60 seconds' WHERE id=qid;
            END IF;
        END IF;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=qid AND head_expires<=clock_timestamp()) THEN
            PERFORM amqp.expire_ready(qid);
        END IF;
        SELECT ready INTO STRICT ready_count FROM amqp.dispatch WHERE queue_id=qid;
        SELECT count(*) INTO consumers FROM amqp.subscriptions WHERE queue_id=qid AND expires>statement_timestamp();
        RETURN NEXT;
    END
    $fn$;

    CREATE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea,p_ttl bigint DEFAULT -1)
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
    BEGIN
        SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
            WHERE id=p_publisher FOR UPDATE;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 THEN
            RAISE EXCEPTION 'invalid expiration';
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
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond'
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0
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
                  routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        PERFORM id FROM amqp.exchanges WHERE id=source_id AND revision=expected_revision
            AND NOT internal AND convert_to(name,'UTF8')=exchange_name FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,targets,exchange_name,routing_key,properties,body,p_ttl);
    END
    $fn$;

    CREATE FUNCTION amqp.publish_graph(sender bigint, sequence_number bigint, targets bigint[],
                  versions bigint[], exchange_name bytea, routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE host bigint; matched bigint;
    BEGIN
        IF cardinality(versions)=2 THEN
            RETURN amqp.publish_named(sender,sequence_number,targets,versions[1],versions[2],
                                      exchange_name,routing_key,properties,body,p_ttl);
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
                            exchange_name,routing_key,properties,body,p_ttl);
    END
    $fn$;

    CREATE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint)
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

    CREATE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint)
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
        END IF;
        UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=q AND leased=0;
        RETURN NEXT;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=11;
END
$expiry$;
