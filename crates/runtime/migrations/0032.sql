-- Queue type belongs to a queue identity, including after process restart.
DO $queue_types$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=32 THEN RETURN; END IF;
    ALTER TABLE amqp.dispatch ADD COLUMN IF NOT EXISTS quorum boolean NOT NULL DEFAULT false;
    ALTER TABLE amqp.outstanding ADD COLUMN IF NOT EXISTS return_order bigint;
    CREATE SEQUENCE IF NOT EXISTS amqp.return_order AS bigint NO CYCLE;
    CREATE INDEX IF NOT EXISTS quorum_returns ON amqp.outstanding(queue_id,return_order)
        WHERE delivery IS NULL AND return_order IS NOT NULL;

    -- The dispatch lock serializes returns, including lease recovery.
    CREATE OR REPLACE FUNCTION amqp.record_return() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=NEW.queue_id AND quorum) THEN
            NEW.return_order:=nextval('amqp.return_order');
        END IF;
        RETURN NEW;
    END
    $fn$;
    CREATE OR REPLACE TRIGGER record_return BEFORE UPDATE OF delivery ON amqp.outstanding
        FOR EACH ROW WHEN (OLD.delivery IS NOT NULL AND NEW.delivery IS NULL AND NEW.priority IS NOT NULL)
        EXECUTE FUNCTION amqp.record_return();

DROP FUNCTION IF EXISTS amqp.open_queue(text,boolean,boolean,bigint,bigint,bigint,bigint,boolean,boolean,bigint,bigint,bigint,bigint,bigint,bigint,boolean,bigint,bigint,text,bytea,bigint);
CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text, p_durable boolean, p_auto boolean, p_limit bigint, p_leased bigint, p_owner bigint, p_client bigint, p_exclusive boolean, p_passive boolean, p_max bigint, p_length bigint DEFAULT '-1'::integer, p_bytes bigint DEFAULT '-1'::integer, p_overflow bigint DEFAULT '-1'::integer, p_ttl bigint DEFAULT '-1'::integer, p_expires bigint DEFAULT '-1'::integer, p_single boolean DEFAULT false, p_priority bigint DEFAULT 0, p_delivery_limit bigint DEFAULT '-2'::integer, p_dlx text DEFAULT NULL::text, p_dead_key bytea DEFAULT NULL::bytea, p_timeout bigint DEFAULT NULL::bigint, p_quorum boolean DEFAULT false)
 RETURNS TABLE(qname text, ready_count bigint, qid bigint, consumers bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_timeout NOT BETWEEN 1 AND 4294967295 THEN RAISE EXCEPTION 'invalid consumer timeout'; END IF;
        IF octet_length(p_dlx)>255 OR octet_length(p_dead_key)>255
           OR (p_dlx IS NULL AND (p_dead_key IS NOT NULL OR p_overflow=2)) THEN
            RAISE EXCEPTION 'invalid dead letter arguments';
        END IF;
        IF p_delivery_limit IS NULL OR p_delivery_limit NOT BETWEEN -2 AND 2147483647 THEN
            RAISE EXCEPTION 'invalid delivery limit';
        END IF;
        IF p_priority IS NULL OR p_priority NOT BETWEEN 0 AND 255 THEN
            RAISE EXCEPTION 'invalid max priority';
        END IF;
        IF p_single IS NULL THEN RAISE EXCEPTION 'missing single active flag'; END IF;
        IF p_expires IS NULL OR (p_expires<>-1 AND p_expires NOT BETWEEN 1 AND 9007199254740991) THEN
            RAISE EXCEPTION 'invalid queue expiry';
        END IF;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 OR p_length IS NULL OR p_bytes IS NULL OR p_overflow IS NULL
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 2 THEN
            RAISE EXCEPTION 'invalid length arguments';
        END IF;
        IF p_quorum IS NULL THEN RAISE EXCEPTION 'missing queue type'; END IF;
        IF p_quorum THEN
            IF NOT p_passive AND (p_name='' OR NOT p_durable OR p_auto OR p_exclusive OR p_overflow=2) THEN
                RAISE EXCEPTION 'invalid quorum declaration';
            END IF;
            -- Fixed priority range. Keep omission distinct from an explicit
            -- delivery limit in the declaration equivalence check.
            p_priority:=31;
        END IF;
        IF p_length>=0 OR p_bytes>=0 OR p_overflow>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow);
        END IF;
        IF p_ttl>=0 OR p_expires>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow)||int8send(p_ttl);
        END IF;
        IF p_expires>=0 THEN args:=args||int8send(p_expires); END IF;
        -- Existing argument encodings have lengths divisible by eight.
        IF p_single THEN args:=args||boolsend(true); END IF;
        -- A two-byte suffix is distinct from the optional single active flag.
        IF p_priority>0 THEN args:=args||int2send(p_priority::smallint); END IF;
        -- Four-byte suffix is distinct from the existing 0..3 byte suffixes.
        IF p_delivery_limit<>-2 THEN args:=args||int4send(p_delivery_limit::int); END IF;
        qname:=CASE WHEN p_name='' AND NOT p_passive THEN 'amq.gen-'||gen_random_uuid()::text ELSE p_name END;
        PERFORM amqp.queue_access(qname,p_owner,p_client,CASE WHEN p_passive THEN 'passive' ELSE 'declare' END);
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND (SELECT quorum FROM amqp.dispatch WHERE queue_id=qid) IS DISTINCT FROM p_quorum THEN
                RAISE EXCEPTION 'queue type mismatch';
            END IF;
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND EXISTS (SELECT 1 FROM amqp.vhosts WHERE id=host
                    AND queue_count>=least(p_max,max_queues)) THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,args,p_limit,p_leased);
            IF owned IS NULL AND p_timeout IS NOT NULL THEN
                UPDATE amqp.queues SET consumer_timeout=p_timeout WHERE id=qid;
            ELSIF owned IS NOT NULL AND
                (SELECT consumer_timeout FROM amqp.queues WHERE id=qid) IS DISTINCT FROM p_timeout THEN
                RAISE EXCEPTION 'queue declaration mismatch';
            END IF;
            IF owned IS NULL AND p_dlx IS NOT NULL THEN
                INSERT INTO amqp.dead_sources(queue_id,exchange_name,routing_key,capacity)
                    VALUES(qid,p_dlx,p_dead_key,p_leased);
                UPDATE amqp.dispatch SET has_dlx=true,reject_dlx=p_overflow=2 WHERE queue_id=qid;
            ELSIF owned IS NOT NULL AND (
                (SELECT exchange_name FROM amqp.dead_sources WHERE queue_id=qid) IS DISTINCT FROM p_dlx
                OR (SELECT routing_key FROM amqp.dead_sources WHERE queue_id=qid) IS DISTINCT FROM p_dead_key
            ) THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF owned IS NULL AND p_single THEN
                UPDATE amqp.queues SET single_active=true WHERE id=qid;
            END IF;
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_ttl>=0 OR p_priority>0 OR p_delivery_limit<>-2) THEN
                UPDATE amqp.dispatch SET
                    quorum=p_quorum,
                    delivery_limit=CASE WHEN p_quorum AND p_delivery_limit=-2 THEN 20 ELSE nullif(p_delivery_limit,-2) END,
                    priority_heads=CASE WHEN p_priority>0 THEN array_fill(NULL::bigint,ARRAY[p_priority::int+1]) END,
                    message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow>=1
                    WHERE queue_id=qid;
            END IF;
            IF p_expires>0 THEN
                UPDATE amqp.queues SET idle_ms=p_expires,
                    idle_until=clock_timestamp()+p_expires*interval '1 millisecond'
                    WHERE id=qid AND (idle_ms IS NULL OR idle_until IS NOT NULL);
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
    $function$;

DROP FUNCTION IF EXISTS amqp.subscribe(text,bigint,bigint,bigint,bigint,boolean,bigint);
CREATE OR REPLACE FUNCTION amqp.subscribe(p_name text, p_owner bigint, p_token bigint, p_client bigint, p_channel bigint, p_exclusive boolean DEFAULT false, p_priority bigint DEFAULT 0, p_global boolean DEFAULT false)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE q bigint; automatic boolean; single_mode boolean; instant timestamptz; ready timestamptz;
    BEGIN
        SELECT t.id,t.auto_delete,t.single_active INTO q,automatic,single_mode FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.id=amqp.active_vhost() AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        IF p_global AND EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=q AND quorum) THEN
            RETURN 406;
        END IF;
        IF single_mode AND p_exclusive THEN RETURN 403; END IF;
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
        IF NOT single_mode AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant) THEN
            ready:=instant+interval '2 seconds';
            UPDATE amqp.subscriptions SET ready_until=ready WHERE queue_id=q
                AND expires>instant AND ready_until='infinity';
        END IF;
        INSERT INTO amqp.subscriptions(owner_id,token,client,channel,queue_id,expires,exclusive_consumer,priority,ready_until,last_turn)
            VALUES(p_owner,p_token,p_client,p_channel,q,
            instant+interval '60 seconds',p_exclusive,p_priority,ready,
            CASE WHEN single_mode THEN nextval('amqp.consumer_turn') ELSE 0 END);
        UPDATE amqp.queues SET idle_until=NULL WHERE id=q AND idle_until IS NOT NULL;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[], p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea, p_ttl bigint DEFAULT '-1'::integer, p_absolute bigint DEFAULT '-1'::integer, p_priority bigint DEFAULT 0, p_path text[] DEFAULT NULL::text[])
 RETURNS boolean
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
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
        IF p_path IS NULL THEN
            SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
                WHERE id=p_publisher AND vhost=amqp.active_vhost() FOR UPDATE;
        ELSE
            -- The locked outbox sequence fences internal publication.
            IF p_publisher<>0 OR cardinality(p_path)>16 THEN RAISE EXCEPTION 'invalid forwarding path'; END IF;
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
            previous:=p_seq-1;
        END IF;
        IF p_priority IS NULL OR p_priority NOT BETWEEN 0 AND 255 THEN RAISE EXCEPTION 'invalid priority'; END IF;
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
        IF cardinality(accepted)<targets THEN
            IF p_path IS NOT NULL THEN RAISE EXCEPTION 'dead letter destination rejected publish'; END IF;
            -- Negative queue ids isolate rejected copies from every live
            -- queue cursor. Only their outbox references pin these log rows.
            WITH rejected AS (
                INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
                SELECT nextval('amqp.message_seq'),-queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body
                FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND NOT queue_id=ANY(accepted) AND reject_dlx
                RETURNING seq,queue_id
            ) SELECT count(amqp.stage_letter(-queue_id,seq,'maxlen')) INTO locked FROM rejected;
        END IF;
        instant:=clock_timestamp();
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at,absolute_ms,priority,death_path)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                least(absolute_deadline,instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond'),
                nullif(p_absolute,-1),
                CASE WHEN quorum AND octet_length(p_properties)>=2 AND (get_byte(p_properties,0) & 8)=0 THEN 4
                     WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END,p_path
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0 OR p_absolute>=0
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        IF p_path IS NULL THEN UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher; END IF;
        RETURN cardinality(accepted)=targets;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.priority_head(d amqp.dispatch)
 RETURNS TABLE(chosen bigint, returned boolean, level bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE top_level bigint; cutoff bigint:=d.priority_cutoff;
    BEGIN
        IF d.quorum THEN
            SELECT o.seq,o.priority INTO chosen,level FROM amqp.outstanding o
                WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.return_order IS NOT NULL
                ORDER BY o.return_order LIMIT 1;
            returned:=FOUND;
            IF NOT returned THEN
                SELECT i-1,d.priority_heads[i] INTO STRICT level,chosen
                    FROM generate_subscripts(d.priority_heads,1,true) i
                    WHERE d.priority_heads[i] IS NOT NULL LIMIT 1;
            END IF;
            RETURN NEXT;
            RETURN;
        END IF;
        -- A cycle drains only the entries present at its first claim.
        -- On exhaustion the next selection considers all newer entries.
        IF cutoff IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM unnest(d.priority_heads) h WHERE h<=cutoff
        ) AND NOT EXISTS (
            SELECT 1 FROM amqp.outstanding o WHERE o.queue_id=d.queue_id
                AND o.delivery IS NULL AND o.seq<=cutoff
        ) THEN cutoff:=NULL; END IF;
        SELECT i-1 INTO top_level FROM generate_subscripts(d.priority_heads,1,true) i
            WHERE d.priority_heads[i] IS NOT NULL
              AND (cutoff IS NULL OR d.priority_heads[i]<=cutoff) LIMIT 1;
        SELECT o.seq,o.priority INTO chosen,level FROM amqp.outstanding o
            WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.priority IS NOT NULL
              AND (cutoff IS NULL OR o.seq<=cutoff)
            ORDER BY o.priority DESC,o.seq LIMIT 1;
        returned:=FOUND AND (top_level IS NULL OR level>=top_level);
        IF NOT returned THEN
            level:=top_level;
            chosen:=d.priority_heads[level+1];
        END IF;
        IF chosen IS NULL THEN RAISE EXCEPTION 'missing priority head'; END IF;
        RETURN NEXT;
    END
    $function$;


-- At most 32 unread heads and the first returned message. The earliest
-- expiry can be different from the deadline of the next delivery.
CREATE OR REPLACE FUNCTION amqp.quorum_deadline(d amqp.dispatch)
 RETURNS TABLE(chosen bigint, returned boolean, level bigint, deadline timestamptz)
 LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $fn$
    WITH heads AS (
        SELECT h.seq,false AS retry,h.ord-1 AS rank
            FROM unnest(d.priority_heads) WITH ORDINALITY AS h(seq,ord) WHERE h.seq IS NOT NULL
        UNION ALL
        (SELECT o.seq,true,o.priority FROM amqp.outstanding o
            WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.return_order IS NOT NULL
            ORDER BY o.return_order LIMIT 1)
    )
    -- Keep each lookup parameterized by both keys even for a deep queue.
    SELECT h.seq,h.retry,h.rank,m.expires_at FROM heads h
        CROSS JOIN LATERAL (
            SELECT expires_at FROM amqp.messages
            WHERE queue_id=d.queue_id AND seq=h.seq LIMIT 1
        ) m
        WHERE m.expires_at IS NOT NULL ORDER BY m.expires_at,h.seq LIMIT 1
 $fn$;

CREATE OR REPLACE FUNCTION amqp.update_head_expiry()
 RETURNS trigger
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE returned bigint;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.head_expires:=NULL;
            NEW.has_expiry:=NEW.leased>0;
        ELSIF NEW.quorum THEN
            SELECT h.deadline INTO NEW.head_expires FROM amqp.quorum_deadline(NEW) h;
        ELSIF NEW.priority_heads IS NOT NULL THEN
            SELECT h.chosen INTO STRICT returned FROM amqp.priority_head(NEW) h;
            SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=returned;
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
    $function$;

CREATE OR REPLACE FUNCTION amqp.expire_ready(q bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE d amqp.dispatch%ROWTYPE; removed bigint:=0; chosen bigint; level bigint;
            returned boolean; deadline timestamptz; body_size bigint; stored_size bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        FOR step IN 1..64 LOOP
            EXIT WHEN d.ready=0;
            IF d.quorum THEN
                SELECT * INTO chosen,returned,level,deadline FROM amqp.quorum_deadline(d);
                EXIT WHEN NOT FOUND OR deadline>clock_timestamp();
            ELSIF d.priority_heads IS NOT NULL THEN
                SELECT * INTO STRICT chosen,returned,level FROM amqp.priority_head(d);
            ELSE
                SELECT seq INTO chosen FROM amqp.outstanding
                    WHERE queue_id=q AND delivery IS NULL ORDER BY seq LIMIT 1;
                returned:=FOUND;
                IF NOT returned THEN
                    SELECT seq INTO STRICT chosen FROM amqp.messages
                        WHERE queue_id=q AND seq>d.cursor_seq ORDER BY seq LIMIT 1;
                END IF;
            END IF;
            SELECT expires_at,octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT deadline,body_size,stored_size FROM amqp.messages WHERE queue_id=q AND seq=chosen;
            EXIT WHEN deadline IS NULL OR deadline>clock_timestamp();
            IF returned THEN
                DELETE FROM amqp.outstanding WHERE queue_id=q AND seq=chosen;
            ELSIF d.priority_heads IS NOT NULL THEN
                d.priority_heads:=amqp.advance_priority(d,chosen,level);
            ELSE
                d.cursor_seq:=chosen;
            END IF;
            IF d.has_dlx THEN PERFORM amqp.stage_letter(q,chosen,'expired'); END IF;
            d.ready:=d.ready-1;
            d.ready_bytes:=d.ready_bytes-body_size;
            d.live_bytes:=d.live_bytes-stored_size;
            removed:=removed+1;
        END LOOP;
        IF removed>0 THEN
            UPDATE amqp.dispatch SET priority_heads=d.priority_heads,cursor_seq=d.cursor_seq,ready=d.ready,
                ready_bytes=d.ready_bytes,live_bytes=d.live_bytes WHERE queue_id=q;
        END IF;
        RETURN removed;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint; level bigint;
        bytes bigint := 0;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.head_expires<=clock_timestamp() THEN
            PERFORM amqp.expire_ready(p_queue);
            state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        END IF;
        IF state.ready=0 THEN RETURN; END IF;
        IF NOT state.quorum AND state.head_expires IS NOT NULL THEN
            ttl_left:=least(4294967295,ceil(extract(epoch FROM state.head_expires-clock_timestamp())*1000))::bigint;
            IF ttl_left<=0 THEN RETURN; END IF;
        END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        IF state.priority_heads IS NOT NULL THEN
            SELECT * INTO STRICT chosen,redelivered,level FROM amqp.priority_head(state);
            IF state.quorum THEN
                IF state.head_expires IS NOT NULL THEN
                    SELECT least(4294967295,ceil(extract(epoch FROM m.expires_at-clock_timestamp())*1000))::bigint
                        INTO ttl_left FROM amqp.messages m WHERE m.queue_id=p_queue AND m.seq=chosen AND m.expires_at IS NOT NULL;
                    IF ttl_left<=0 THEN RETURN; END IF;
                END IF;
            ELSIF state.priority_cutoff IS NULL OR chosen>state.priority_cutoff THEN
                SELECT m.seq INTO STRICT state.priority_cutoff FROM amqp.messages m
                    WHERE m.queue_id=p_queue ORDER BY m.seq DESC LIMIT 1;
            END IF;
            IF NOT redelivered THEN
                state.priority_heads:=amqp.advance_priority(state,chosen,level);
            END IF;
        ELSE
            SELECT o.seq INTO chosen FROM amqp.outstanding o
                WHERE o.queue_id=p_queue AND o.delivery IS NULL ORDER BY o.seq LIMIT 1;
            redelivered := FOUND;
            IF NOT redelivered THEN
                SELECT m.seq INTO STRICT chosen FROM amqp.messages m
                    WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq ORDER BY m.seq LIMIT 1;
                state.cursor_seq := chosen;
            END IF;
        END IF;
        SELECT m.exchange_name,m.routing_key,m.properties,m.body,m.absolute_ms
            INTO STRICT exchange_name,routing_key,properties,body,absolute_ms
            FROM amqp.messages m WHERE m.seq=chosen AND m.queue_id=p_queue;
        prior:=0;
        failed_count:=0;
        IF redelivered THEN
            -- Older rows record only that at least one return occurred.
            SELECT greatest(1,o.returns),o.failures INTO STRICT prior,failed_count
                FROM amqp.outstanding o WHERE o.queue_id=p_queue AND o.seq=chosen;
        END IF;
        IF state.delivery_limit IS NULL THEN failed_count:=-1; END IF;
        IF p_auto_ack THEN
            IF redelivered THEN
                DELETE FROM amqp.outstanding WHERE queue_id=p_queue AND seq=chosen;
            END IF;
            bytes := octet_length(properties)::bigint + octet_length(body);
        ELSE
            state.leased := state.leased+1;
            delivery_id := nextval('amqp.delivery_id');
            IF redelivered THEN
                UPDATE amqp.outstanding SET delivery=delivery_id,epoch=p_epoch,returns=prior
                    WHERE queue_id=p_queue AND seq=chosen;
            ELSE
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,delivery,body_bytes,priority)
                    VALUES(p_queue,chosen,p_epoch,delivery_id,octet_length(body),level);
            END IF;
        END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET priority_cutoff=state.priority_cutoff,
            priority_heads=state.priority_heads,cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            ready_bytes=ready_bytes-octet_length(body),live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
        RETURN NEXT;
    END
    $function$;

    UPDATE amqp.schema_version SET version=32;
END
$queue_types$;
