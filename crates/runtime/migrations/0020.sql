DO $timeouts$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=20 THEN RETURN; END IF;
    ALTER TABLE amqp.queues ADD COLUMN consumer_timeout bigint CHECK(consumer_timeout BETWEEN 1 AND 4294967295);
    ALTER TABLE amqp.outstanding ADD COLUMN deadline_ns bigint;
    ALTER TABLE amqp.retired ADD COLUMN deadline_ns bigint;
    CREATE INDEX outstanding_deadlines ON amqp.outstanding(receiver,deadline_ns,tag) WHERE delivery IS NOT NULL;
    CREATE INDEX retired_deadlines ON amqp.retired(receiver,deadline_ns,tag);
    CREATE INDEX renewal_order ON amqp.dispatch(lease_owner,lease_until,queue_id) WHERE leased>0;

    -- Keep long consumer deadlines independent of the crash recovery lease.
    -- Never revive an expired generation. Leave locked dispatchers for the next sweep.
    CREATE FUNCTION amqp.renew_dispatch(p_owner bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE instant timestamptz:=statement_timestamp(); changed bigint;
    BEGIN
        WITH candidates AS (
            SELECT d.queue_id FROM amqp.dispatch d
            WHERE leased>0 AND lease_owner=p_owner AND lease_until>instant
                AND lease_until<=instant+interval '30 seconds'
                AND EXISTS (SELECT 1 FROM amqp.outstanding o WHERE o.queue_id=d.queue_id
                    AND o.delivery IS NOT NULL AND o.expires>d.lease_until AND o.deadline_ns-o.issued_ns>45000000000)
            ORDER BY lease_until,queue_id LIMIT 64 FOR UPDATE SKIP LOCKED
        )
        UPDATE amqp.dispatch d SET lease_until=instant+interval '60 seconds'
            FROM candidates c WHERE d.queue_id=c.queue_id AND d.lease_until>clock_timestamp();
        GET DIAGNOSTICS changed = ROW_COUNT;
        RETURN changed;
    END
    $fn$;

    DROP FUNCTION amqp.open_queue, amqp.pull, amqp.finish_deliveries;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1,p_expires bigint DEFAULT -1,p_single boolean DEFAULT false,p_priority bigint DEFAULT 0,
        p_delivery_limit bigint DEFAULT -2,p_dlx text DEFAULT NULL,p_dead_key bytea DEFAULT NULL,
        p_timeout bigint DEFAULT NULL)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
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

    CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint,
                              p_token bigint DEFAULT NULL, p_default_ms bigint DEFAULT 45000)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint,
                  prior bigint,failed_count bigint, timeout_ms bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        q bigint;
        fence bigint;
        item record;
        pinned bigint;
        winner record;
        single_mode boolean;
        instant timestamptz;
    BEGIN
        code:=0;
        receiver:=receiver_id;
        SELECT t.id,t.single_active,coalesce(t.consumer_timeout,p_default_ms) INTO q,single_mode,timeout_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=qname;
        IF NOT FOUND THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF p_token IS NOT NULL THEN
            -- Serialize selection with the claim. An active lease makes
            -- subscribers on other dispatchers ineligible until release.
            SELECT CASE WHEN lease_until>clock_timestamp() THEN lease_owner END
                INTO STRICT pinned FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
            IF pinned IS NOT NULL AND pinned<>owner_id THEN RETURN NEXT; RETURN; END IF;
            instant:=clock_timestamp();
            IF single_mode THEN
                -- Never skip a live active consumer for lack of credit.
                SELECT s.owner_id,s.token,s.priority,s.ready_until INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant
                    ORDER BY s.last_turn LIMIT 1;
            ELSE
                SELECT s.owner_id,s.token,s.priority,s.ready_until INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                        AND (pinned IS NULL OR s.owner_id=pinned)
                    ORDER BY s.priority DESC,s.last_turn,s.owner_id,s.token LIMIT 1;
            END IF;
            IF NOT FOUND OR winner.owner_id<>owner_id OR winner.token<>p_token
               OR winner.ready_until<=instant THEN
                RETURN NEXT; RETURN;
            END IF;
        END IF;
        fence:=amqp.acquire(q,owner_id,60000);
        IF fence IS NULL THEN code:=506; RETURN NEXT; RETURN; END IF;
        -- A busy queue can keep its lease indefinitely. Also expire individual
        -- deliveries whose client disappeared while cleanup was unavailable.
        instant:=clock_timestamp();
        IF EXISTS(SELECT 1 FROM amqp.outstanding WHERE queue_id=q
                  AND delivery IS NOT NULL AND expires<=instant) THEN
            PERFORM amqp.recover_leases(q,instant);
        END IF;
        SELECT * INTO item FROM amqp.claim(q,owner_id,fence,automatic);
        IF FOUND THEN
            prior:=item.prior;
            failed_count:=item.failed_count;
            IF octet_length(item.properties)::bigint+octet_length(item.body)>capacity
               OR octet_length(item.properties)::bigint+20+
                  (CASE WHEN failed_count>=0 THEN 56 ELSE 0 END)>frame_limit THEN
                RAISE EXCEPTION 'message exceeds negotiated limits';
            END IF;
            IF NOT automatic THEN
                IF timeout_ms IS NULL OR timeout_ms NOT BETWEEN 1 AND 4294967295 OR issued IS NULL OR issued<0 THEN
                    RAISE EXCEPTION 'invalid delivery timing';
                END IF;
                IF receiver=0 THEN receiver:=nextval('amqp.instance_id'); END IF;
                UPDATE amqp.outstanding SET receiver=pull.receiver,tag=next_tag,issued_ns=issued,
                    deadline_ns=issued+timeout_ms*1000000,
                    expires=clock_timestamp()+greatest(60000,timeout_ms+15000)*interval '1 millisecond'
                    WHERE delivery=item.delivery_id;
                IF NOT FOUND THEN RAISE EXCEPTION 'missing delivery'; END IF;
            END IF;
            IF p_token IS NOT NULL AND NOT single_mode THEN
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

    CREATE OR REPLACE FUNCTION amqp.clear_queue(p_name text,remove_queue boolean,unused boolean,empty_only boolean)
    RETURNS TABLE(code bigint,removed bigint) LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        host bigint;
        q bigint;
        state amqp.dispatch%ROWTYPE;
        remaining_bytes bigint;
        high_seq bigint;
        affected bigint[];
    BEGIN
        code:=0; removed:=0;
        IF remove_queue THEN
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        END IF;
        SELECT id INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR UPDATE;
        IF NOT FOUND THEN
            IF NOT remove_queue THEN code:=404; END IF;
            RETURN NEXT; RETURN;
        END IF;
        IF remove_queue AND unused AND EXISTS(SELECT 1 FROM amqp.subscriptions
            WHERE queue_id=q AND expires>clock_timestamp()) THEN
            code:=406; RETURN NEXT; RETURN;
        END IF;
        -- Match the publish lock order (exchange before dispatch).
        IF remove_queue THEN
            PERFORM id FROM amqp.exchanges WHERE id IN
                (SELECT source FROM amqp.bindings WHERE target_queue=q) ORDER BY id FOR UPDATE;
        END IF;
        SELECT * INTO STRICT state FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF empty_only AND state.ready>0 THEN code:=406; RETURN NEXT; RETURN; END IF;
        IF state.ready>4294967295 THEN code:=506; RETURN NEXT; RETURN; END IF;
        removed:=state.ready;
        IF remove_queue THEN
            DELETE FROM amqp.retired WHERE (receiver,tag) IN
                (SELECT receiver,tag FROM amqp.retired WHERE expires<=statement_timestamp()
                 ORDER BY expires LIMIT 256 FOR UPDATE SKIP LOCKED);
            INSERT INTO amqp.retired
                SELECT state.lease_owner,receiver,tag,issued_ns,expires,deadline_ns FROM amqp.outstanding
                WHERE queue_id=q AND delivery IS NOT NULL AND receiver IS NOT NULL AND expires>clock_timestamp();
            DELETE FROM amqp.outstanding WHERE queue_id=q;
            SELECT ARRAY(SELECT DISTINCT source FROM amqp.bindings WHERE target_queue=q) INTO affected;
            DELETE FROM amqp.bindings WHERE target_queue=q;
            DELETE FROM amqp.exchanges e WHERE id=ANY(affected) AND auto_delete
                AND NOT EXISTS(SELECT 1 FROM amqp.bindings WHERE source=e.id OR target_exchange=e.id);
            UPDATE amqp.exchanges SET revision=revision+1 WHERE id=ANY(affected);
            DELETE FROM amqp.dispatch WHERE queue_id=q;
            DELETE FROM amqp.queues WHERE id=q;
        ELSIF removed>0 THEN
            -- Skip the immutable ready range and discard only returned
            -- metadata. Outstanding leases remain individually settleable.
            DELETE FROM amqp.outstanding WHERE queue_id=q AND delivery IS NULL;
            SELECT max(seq) INTO high_seq FROM amqp.messages WHERE queue_id=q;
            SELECT coalesce(sum(octet_length(m.body)::bigint+octet_length(m.properties)),0)
                INTO remaining_bytes FROM amqp.outstanding o JOIN amqp.messages m
                ON m.seq=o.seq AND m.queue_id=o.queue_id WHERE o.queue_id=q;
            IF high_seq IS NULL OR remaining_bytes>state.live_bytes THEN
                RAISE EXCEPTION 'inconsistent queue storage';
            END IF;
            UPDATE amqp.dispatch SET cursor_seq=greatest(cursor_seq,high_seq),
                ready=0,live_bytes=remaining_bytes WHERE queue_id=q;
        END IF;
        RETURN NEXT;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint, failed boolean DEFAULT NULL)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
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

    UPDATE amqp.schema_version SET version=20;
END
$timeouts$;
