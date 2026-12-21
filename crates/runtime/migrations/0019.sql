DO $letters$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=19 THEN RETURN; END IF;
    ALTER TABLE amqp.messages ADD COLUMN death_path text[];
    ALTER TABLE amqp.dispatch ADD COLUMN has_dlx boolean NOT NULL DEFAULT false,
        ADD COLUMN reject_dlx boolean NOT NULL DEFAULT false;
    CREATE TABLE amqp.dead_sources (
        queue_id bigint PRIMARY KEY REFERENCES amqp.queues(id) ON DELETE CASCADE,
        exchange_name text NOT NULL CHECK(octet_length(exchange_name)<=255),
        routing_key bytea CHECK(octet_length(routing_key)<=255),
        capacity bigint NOT NULL CHECK(capacity>0),
        pending bigint NOT NULL DEFAULT 0 CHECK(pending BETWEEN 0 AND capacity)
    );
    CREATE TABLE amqp.dead_letters (
        seq bigint PRIMARY KEY,
        queue_id bigint NOT NULL REFERENCES amqp.dead_sources(queue_id) ON DELETE CASCADE,
        reason text NOT NULL CHECK(reason IN ('expired','rejected','maxlen','delivery_limit')),
        died timestamptz NOT NULL DEFAULT clock_timestamp(),
        due timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE INDEX dead_due ON amqp.dead_letters(due,seq);
    CREATE INDEX dead_origin ON amqp.dead_letters(queue_id);

    -- Only pointers are mutable. A full outbox rolls the source operation back.
    CREATE FUNCTION amqp.stage_letter(q bigint, item bigint, why text)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        UPDATE amqp.dead_sources SET pending=pending+1 WHERE queue_id=q AND pending<capacity;
        IF NOT FOUND THEN RAISE EXCEPTION 'dead letter capacity exhausted' USING ERRCODE='AQ506'; END IF;
        INSERT INTO amqp.dead_letters(seq,queue_id,reason) VALUES(item,q,why);
    END
    $fn$;

    DROP FUNCTION amqp.open_queue;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1,p_expires bigint DEFAULT -1,p_single boolean DEFAULT false,p_priority bigint DEFAULT 0,
        p_delivery_limit bigint DEFAULT -2,p_dlx text DEFAULT NULL,p_dead_key bytea DEFAULT NULL)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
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
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND (SELECT count(*) FROM amqp.queues WHERE vhost=host)>=p_max THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,args,p_limit,p_leased);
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
                    delivery_limit=nullif(p_delivery_limit,-2),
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
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.trim_ready() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE chosen bigint; returned boolean; level bigint; body_size bigint; stored_size bigint;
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
            IF NEW.priority_heads IS NOT NULL THEN
                SELECT * INTO STRICT chosen,returned,level FROM amqp.priority_head(NEW);
                IF NOT returned THEN
                    NEW.priority_heads:=amqp.advance_priority(NEW,chosen,level);
                END IF;
            ELSE
                SELECT seq INTO chosen FROM amqp.outstanding
                    WHERE queue_id=NEW.queue_id AND delivery IS NULL ORDER BY seq LIMIT 1;
                returned:=FOUND;
                IF NOT returned THEN
                    SELECT seq INTO STRICT chosen FROM amqp.messages
                        WHERE queue_id=NEW.queue_id AND seq>NEW.cursor_seq ORDER BY seq LIMIT 1;
                    NEW.cursor_seq:=chosen;
                END IF;
            END IF;
            IF returned THEN
                DELETE FROM amqp.outstanding WHERE queue_id=NEW.queue_id AND seq=chosen;
            END IF;
            SELECT octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT body_size,stored_size FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=chosen;
            IF NEW.has_dlx THEN PERFORM amqp.stage_letter(NEW.queue_id,chosen,'maxlen'); END IF;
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

    CREATE OR REPLACE FUNCTION amqp.expire_ready(q bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE d amqp.dispatch%ROWTYPE; removed bigint:=0; chosen bigint; level bigint;
            returned boolean; deadline timestamptz; body_size bigint; stored_size bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        FOR step IN 1..64 LOOP
            EXIT WHEN d.ready=0;
            IF d.priority_heads IS NOT NULL THEN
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
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.recover_leases(q bigint, cutoff timestamptz)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE cap bigint; forward boolean; discarded bigint:=0; removed_bytes bigint:=0;
            released bigint; returned_bytes bigint;
    BEGIN
        SELECT delivery_limit,has_dlx INTO STRICT cap,forward FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF cap>=0 THEN
            IF forward THEN
                PERFORM amqp.stage_letter(q,seq,'delivery_limit') FROM amqp.outstanding
                    WHERE queue_id=q AND delivery IS NOT NULL AND (cutoff IS NULL OR expires<=cutoff)
                      AND failures>=cap;
            END IF;
            WITH lost AS (
                DELETE FROM amqp.outstanding WHERE queue_id=q AND delivery IS NOT NULL
                    AND (cutoff IS NULL OR expires<=cutoff) AND failures>=cap RETURNING seq
            ) SELECT count(*),coalesce(sum(octet_length(m.body)::bigint+octet_length(m.properties)),0)
                INTO discarded,removed_bytes FROM lost JOIN amqp.messages m ON m.seq=lost.seq AND m.queue_id=q;
        END IF;
        WITH expired AS (
            UPDATE amqp.outstanding SET delivery=NULL,returns=least(4294967295,returns+1),
                failures=least(4294967295,failures+1)
                WHERE queue_id=q AND delivery IS NOT NULL AND (cutoff IS NULL OR expires<=cutoff)
                RETURNING body_bytes
        ) SELECT count(*),coalesce(sum(body_bytes),0) INTO released,returned_bytes FROM expired;
        IF released+discarded>0 THEN
            UPDATE amqp.dispatch SET ready=ready+released,ready_bytes=ready_bytes+returned_bytes,
                live_bytes=live_bytes-removed_bytes,leased=leased-released-discarded WHERE queue_id=q;
        END IF;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.settle(p_queue bigint,p_owner bigint,p_epoch bigint,
                                p_delivery bigint,p_requeue boolean,p_failed boolean DEFAULT NULL)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        chosen bigint; cap bigint; state amqp.dispatch;
        bytes bigint;
    BEGIN
        IF p_requeue IS NULL THEN RAISE EXCEPTION 'missing settlement outcome'; END IF;
        p_failed:=coalesce(p_failed,p_requeue);
        state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        cap:=state.delivery_limit;
        IF p_requeue THEN
            UPDATE amqp.outstanding SET delivery=NULL,returns=least(4294967295,returns+1),
                failures=least(4294967295,failures+p_failed::int)
                WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch
                  AND (NOT p_failed OR cap IS NULL OR cap<0 OR failures<cap)
                RETURNING body_bytes INTO bytes;
            IF FOUND THEN
                UPDATE amqp.dispatch SET ready=ready+1,ready_bytes=ready_bytes+bytes,leased=leased-1 WHERE queue_id=p_queue;
                RETURN true;
            END IF;
        END IF;
        -- A failed attempt above the configured limit settles the message.
        DELETE FROM amqp.outstanding
            WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch
            RETURNING seq INTO chosen;
        IF NOT FOUND THEN RETURN false; END IF;
        IF state.has_dlx AND p_failed THEN
            PERFORM amqp.stage_letter(p_queue,chosen,CASE WHEN p_requeue THEN 'delivery_limit' ELSE 'rejected' END);
        END IF;
        SELECT octet_length(properties)::bigint + octet_length(body) INTO STRICT bytes
            FROM amqp.messages WHERE seq=chosen AND queue_id=p_queue;
        UPDATE amqp.dispatch SET live_bytes=live_bytes-bytes,leased=leased-1 WHERE queue_id=p_queue;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint, failed boolean DEFAULT NULL)
    RETURNS TABLE(settled bigint,oldest bigint) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        item record;
        total bigint:=0;
        matched boolean:=false;
    BEGIN
        IF receiver_id<=0 OR last_tag<0 OR (last_tag=0 AND NOT many) OR maximum<=0 THEN
            RAISE EXCEPTION 'invalid settlement';
        END IF;
        -- Serialize with deletion before deciding whether each tag is live
        -- or retired. All locks use the same increasing order as publish.
        PERFORM queue_id FROM amqp.dispatch WHERE queue_id IN
            (SELECT queue_id FROM amqp.outstanding WHERE receiver=receiver_id
             AND delivery IS NOT NULL AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag))))
            ORDER BY queue_id FOR UPDATE;
        WITH cleared AS (
            DELETE FROM amqp.retired r WHERE r.receiver=receiver_id AND r.owner_id=finish_deliveries.owner_id
                AND r.expires>clock_timestamp() AND (r.tag=last_tag OR (many AND (last_tag=0 OR r.tag<last_tag)))
            RETURNING r.tag
        ) SELECT count(*),coalesce(bool_or(tag=last_tag),false) INTO total,matched FROM cleared;
        IF total>maximum THEN RAISE EXCEPTION 'delivery limit exceeded'; END IF;
        FOR item IN SELECT queue_id,epoch,delivery,tag FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL
              AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag)))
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
        -- Echo only the originating process's monotonic clock sample.
        SELECT issued_ns INTO oldest FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL ORDER BY tag LIMIT 1;
        oldest:=least(oldest,(SELECT issued_ns FROM amqp.retired WHERE receiver=receiver_id
            AND expires>clock_timestamp() ORDER BY tag LIMIT 1));
        RETURN NEXT;
    END
    $fn$;

    DROP FUNCTION amqp.publish;
    CREATE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1,p_priority bigint DEFAULT 0,
        p_path text[] DEFAULT NULL)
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
        IF p_path IS NULL THEN
            SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
                WHERE id=p_publisher FOR UPDATE;
        ELSE
            -- The locked outbox sequence fences internal publication.
            IF p_publisher<>0 OR cardinality(p_path)>16 THEN RAISE EXCEPTION 'invalid forwarding path'; END IF;
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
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
                CASE WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END,p_path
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
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.reclaim_segment(p_first bigint) RETURNS boolean
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        hi bigint;
    BEGIN
        IF current_setting('transaction_isolation') <> 'read committed' THEN
            RAISE EXCEPTION 'reclamation requires a fresh read committed snapshot';
        END IF;
        PERFORM pg_advisory_xact_lock(1634562416,2);
        SELECT end_seq INTO hi FROM amqp.segments WHERE first_seq=p_first;
        IF NOT FOUND OR (SELECT max(end_seq) FROM amqp.segments)=hi THEN RETURN false; END IF;
        LOCK TABLE ONLY amqp.messages IN ACCESS EXCLUSIVE MODE NOWAIT;
        IF (SELECT last_value FROM amqp.message_seq) < hi THEN RETURN false; END IF;
        IF EXISTS (SELECT 1 FROM amqp.dead_letters WHERE seq>=p_first AND seq<hi)
           OR EXISTS (SELECT 1 FROM amqp.outstanding WHERE seq>=p_first AND seq<hi)
           OR EXISTS (SELECT 1 FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                      WHERE m.seq>=p_first AND m.seq<hi AND (d.queue_id IS NULL OR CASE WHEN m.priority IS NULL THEN m.seq>d.cursor_seq
                            ELSE m.seq>=d.priority_heads[m.priority+1] END)) THEN
            RETURN false;
        END IF;
        EXECUTE format('DROP TABLE amqp.messages_%s',p_first);
        DELETE FROM amqp.segments WHERE first_seq=p_first;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.maintain_segments(after_seq bigint) RETURNS bigint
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
            PERFORM amqp.prepare_segment();
            RETURN after_seq;
        END IF;

        -- Walk past pins. Zero wraps the next pass to the oldest range.
        SELECT * INTO candidate FROM amqp.segments
            WHERE first_seq > after_seq ORDER BY first_seq LIMIT 1;
        IF NOT FOUND OR candidate.end_seq > high_water THEN RETURN 0; END IF;
        -- Avoid locking the parent exclusively just to rediscover a pin.
        -- reclaim_segment repeats both tests under lock before dropping.
        IF NOT EXISTS (SELECT 1 FROM amqp.dead_letters WHERE seq>=candidate.first_seq AND seq<candidate.end_seq)
           AND NOT EXISTS (SELECT 1 FROM amqp.outstanding
                       WHERE seq>=candidate.first_seq AND seq<candidate.end_seq)
           AND NOT EXISTS (SELECT 1 FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id
                           LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                           WHERE m.seq>=candidate.first_seq AND m.seq<candidate.end_seq
                           AND (d.queue_id IS NULL OR CASE WHEN m.priority IS NULL THEN m.seq>d.cursor_seq
                                 ELSE m.seq>=d.priority_heads[m.priority+1] END)) THEN
            PERFORM amqp.reclaim_segment(candidate.first_seq);
        END IF;
        RETURN candidate.first_seq;
    END
    $fn$;


    CREATE FUNCTION amqp.forward_letter(item bigint, targets bigint[], versions bigint[],
        names text[], props bytea, rank bigint, capacity bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; letter record; matched bigint; path text[]; selected bigint[];
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR SHARE;
        SELECT l.queue_id,l.reason,q.name,s.exchange_name,coalesce(s.routing_key,m.routing_key) AS key,
               m.body,m.death_path INTO letter
          FROM amqp.dead_letters l JOIN amqp.dead_sources s ON s.queue_id=l.queue_id
          JOIN amqp.queues q ON q.id=l.queue_id JOIN amqp.messages m ON m.seq=l.seq
          WHERE l.seq=item AND q.vhost=host AND abs(m.queue_id)=q.id FOR UPDATE OF l;
        IF NOT FOUND THEN RETURN 0; END IF;
        IF letter.exchange_name='' THEN
            targets:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=host AND name=ANY(names));
        ELSE
            IF versions IS NULL OR cardinality(versions)<2 OR cardinality(versions)%2<>0 THEN RETURN 0; END IF;
            SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
                JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
                WHERE i<>1 OR e.name=letter.exchange_name;
            IF matched<>cardinality(versions)/2 THEN RETURN 0; END IF;
        END IF;
        IF coalesce(cardinality(targets),0)=0 THEN RETURN 0; END IF;
        path:=CASE WHEN letter.reason='rejected' THEN '{}'::text[]
                   ELSE array_append(coalesce(letter.death_path,'{}'::text[]),letter.name) END;
        selected:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=host AND id=ANY(targets) AND NOT name=ANY(path));
        IF cardinality(path)<=16 AND cardinality(selected)>0 THEN
            IF octet_length(props)::bigint+octet_length(letter.body)>capacity THEN RETURN 0; END IF;
            PERFORM amqp.publish(0,item,selected,convert_to(letter.exchange_name,'UTF8'),letter.key,
                                 props,letter.body,-1,-1,rank,path);
        END IF;
        DELETE FROM amqp.dead_letters WHERE seq=item;
        UPDATE amqp.dead_sources SET pending=pending-1 WHERE queue_id=letter.queue_id;
        RETURN 1;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=19;
END
$letters$;
