DO $retry$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=18 THEN RETURN; END IF;
    ALTER TABLE amqp.dispatch ADD COLUMN delivery_limit bigint CHECK (delivery_limit BETWEEN -1 AND 2147483647);
    ALTER TABLE amqp.outstanding
        ADD COLUMN returns bigint NOT NULL DEFAULT 0 CHECK (returns BETWEEN 0 AND 4294967295),
        ADD COLUMN failures bigint NOT NULL DEFAULT 0 CHECK (failures BETWEEN 0 AND returns);

    DROP FUNCTION amqp.open_queue;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1,p_expires bigint DEFAULT -1,p_single boolean DEFAULT false,p_priority bigint DEFAULT 0,
        p_delivery_limit bigint DEFAULT -2)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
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
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 1 THEN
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
            IF owned IS NULL AND p_single THEN
                UPDATE amqp.queues SET single_active=true WHERE id=qid;
            END IF;
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_ttl>=0 OR p_priority>0 OR p_delivery_limit<>-2) THEN
                UPDATE amqp.dispatch SET
                    delivery_limit=nullif(p_delivery_limit,-2),
                    priority_heads=CASE WHEN p_priority>0 THEN array_fill(NULL::bigint,ARRAY[p_priority::int+1]) END,
                    message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow=1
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


    -- Recover all live claims on takeover, or just those past the per-tag
    -- deadline. The caller holds the queue's dispatch lock. Only the bounded
    -- outstanding set changes. Message bodies stay in their partitions.
    CREATE FUNCTION amqp.recover_leases(q bigint, cutoff timestamptz)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE cap bigint; discarded bigint:=0; removed_bytes bigint:=0;
            released bigint; returned_bytes bigint;
    BEGIN
        SELECT delivery_limit INTO STRICT cap FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF cap>=0 THEN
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

    CREATE OR REPLACE FUNCTION amqp.acquire(p_queue bigint, p_owner bigint, p_ttl_ms bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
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
            IF state.leased>0 THEN PERFORM amqp.recover_leases(p_queue,NULL); END IF;
        END IF;
        UPDATE amqp.dispatch SET lease_owner=p_owner, lease_epoch=state.lease_epoch,
            lease_until=instant + p_ttl_ms * interval '1 millisecond' WHERE queue_id=p_queue;
        RETURN state.lease_epoch;
    END
    $fn$;

    DROP FUNCTION amqp.settle, amqp.finish_deliveries, amqp.claim, amqp.pull;
    CREATE OR REPLACE FUNCTION amqp.settle(p_queue bigint,p_owner bigint,p_epoch bigint,
                                p_delivery bigint,p_requeue boolean,p_failed boolean DEFAULT true)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        chosen bigint; cap bigint;
        bytes bigint;
    BEGIN
        IF p_requeue IS NULL OR p_failed IS NULL THEN RAISE EXCEPTION 'missing settlement outcome'; END IF;
        cap:=(amqp.lock_dispatch(p_queue,p_owner,p_epoch)).delivery_limit;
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
        SELECT octet_length(properties)::bigint + octet_length(body) INTO STRICT bytes
            FROM amqp.messages WHERE seq=chosen AND queue_id=p_queue;
        UPDATE amqp.dispatch SET live_bytes=live_bytes-bytes,leased=leased-1 WHERE queue_id=p_queue;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint, failed boolean DEFAULT true)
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

    CREATE OR REPLACE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint,
                  prior bigint,failed_count bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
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
        IF state.head_expires IS NOT NULL THEN
            ttl_left:=least(4294967295,ceil(extract(epoch FROM state.head_expires-clock_timestamp())*1000))::bigint;
            IF ttl_left<=0 THEN RETURN; END IF;
        END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        IF state.priority_heads IS NOT NULL THEN
            SELECT * INTO STRICT chosen,redelivered,level FROM amqp.priority_head(state);
            IF state.priority_cutoff IS NULL OR chosen>state.priority_cutoff THEN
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
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint,
                              automatic boolean, capacity bigint, frame_limit bigint, issued bigint,
                              p_token bigint DEFAULT NULL)
    RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint,
                  prior bigint,failed_count bigint)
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
        SELECT t.id,t.single_active INTO q,single_mode FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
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
                IF receiver=0 THEN receiver:=nextval('amqp.instance_id'); END IF;
                UPDATE amqp.outstanding SET receiver=pull.receiver,tag=next_tag,issued_ns=issued,
                    expires=clock_timestamp()+interval '60 seconds'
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

    UPDATE amqp.schema_version SET version=18;
END
$retry$;
