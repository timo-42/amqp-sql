DO $policy_timers$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=37 THEN RETURN; END IF;
    ALTER TABLE amqp.queue_policies
        ADD COLUMN IF NOT EXISTS expires_ms bigint CHECK(expires_ms BETWEEN 1 AND 9007199254740991),
        ADD COLUMN IF NOT EXISTS consumer_ms bigint CHECK(consumer_ms BETWEEN 1 AND 4294967295),
        DROP CONSTRAINT queue_policies_check,
        ADD CONSTRAINT queue_policies_check CHECK(max_length IS NOT NULL OR reject_publish IS NOT NULL
            OR expires_ms IS NOT NULL OR consumer_ms IS NOT NULL);
    ALTER TABLE amqp.queues ADD COLUMN IF NOT EXISTS policy_timeout bigint
        CHECK(policy_timeout BETWEEN 1 AND 4294967295);

    DROP FUNCTION IF EXISTS amqp.change_queue_policy(text,boolean,text,text,bytea,bigint,bigint,boolean);
    CREATE OR REPLACE FUNCTION amqp.apply_queue_policy(host bigint, q bigint, subject text, args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE normal amqp.queue_policies; op amqp.queue_policies;
            old_idle bigint; old_timeout bigint; idle bigint; timeout bigint;
            cap bigint; mode int; reject boolean; forward boolean; key bytea:=convert_to(subject,'UTF8');
    BEGIN
        SELECT * INTO normal FROM amqp.queue_policies WHERE vhost=host AND NOT is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        SELECT * INTO op FROM amqp.queue_policies WHERE vhost=host AND is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        -- The declaration is immutable. Its first three int8 fields are
        -- length, bytes and overflow. Shorter suffix-only forms omit all three.
        IF octet_length(args)>=24 THEN
            cap:=nullif(('x'||encode(substr(args,1,8),'hex'))::bit(64)::bigint,-1);
            mode:=nullif(('x'||encode(substr(args,17,8),'hex'))::bit(64)::bigint,-1);
            IF cap<0 OR mode NOT BETWEEN 0 AND 2 THEN RAISE EXCEPTION 'invalid declaration'; END IF;
        END IF;
        -- A fifth int8 is the declared x-expires. The suffix fields
        -- after the int8 prefix occupy at most seven bytes.
        IF octet_length(args)>=40 THEN
            idle:=('x'||encode(substr(args,33,8),'hex'))::bit(64)::bigint;
            IF idle NOT BETWEEN 1 AND 9007199254740991 THEN RAISE EXCEPTION 'invalid expiry'; END IF;
        END IF;
        idle:=least(idle,normal.expires_ms,op.expires_ms);
        timeout:=least(normal.consumer_ms,op.consumer_ms);
        -- Serialize with registration before consulting subscriptions.
        -- A running deadline retains the time already spent idle.
        SELECT idle_ms,policy_timeout INTO STRICT old_idle,old_timeout FROM amqp.queues
            WHERE id=q AND vhost=host FOR NO KEY UPDATE;
        IF old_idle IS DISTINCT FROM idle OR old_timeout IS DISTINCT FROM timeout THEN
            UPDATE amqp.queues SET policy_timeout=timeout,idle_ms=idle,
                idle_until=CASE
                    WHEN old_idle IS NOT DISTINCT FROM idle THEN idle_until
                    WHEN idle IS NULL THEN NULL
                    WHEN idle_until IS NOT NULL THEN idle_until+(idle-old_idle)*interval '1 millisecond'
                    WHEN NOT EXISTS(SELECT FROM amqp.subscriptions WHERE queue_id=q)
                        THEN clock_timestamp()+idle*interval '1 millisecond'
                END
            WHERE id=q;
        END IF;
        cap:=least(cap,normal.max_length,op.max_length);
        reject:=coalesce(op.reject_publish,mode>0,normal.reject_publish,false);
        forward:=op.reject_publish IS NULL AND coalesce(mode=2,false);
        UPDATE amqp.dispatch SET max_length=cap,reject_publish=reject,reject_dlx=forward,ready=ready
        WHERE queue_id=q AND (max_length IS DISTINCT FROM cap OR reject_publish<>reject
                              OR reject_dlx<>forward);
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.change_queue_policy(h text, op boolean, policy text,
        pat text DEFAULT NULL, dfa bytea DEFAULT NULL, rank bigint DEFAULT NULL,
        cap bigint DEFAULT NULL, reject boolean DEFAULT NULL,
        expiry bigint DEFAULT NULL, consumer bigint DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF pat IS NULL THEN
            DELETE FROM amqp.queue_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown policy'; END IF;
        ELSE
            INSERT INTO amqp.queue_policies (vhost,is_operator,name,pattern,program,priority,max_length,
                reject_publish,expires_ms,consumer_ms) VALUES(host,op,policy,pat,dfa,rank,cap,reject,expiry,consumer)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,max_length=cap,reject_publish=reject,expires_ms=expiry,consumer_ms=consumer;
            IF (SELECT count(*) FROM amqp.queue_policies WHERE vhost=host)>64 THEN
                RAISE EXCEPTION 'policy limit';
            END IF;
        END IF;
        FOR item IN SELECT id,name,arguments FROM amqp.queues WHERE vhost=host ORDER BY id LIMIT 4097 LOOP
            PERFORM amqp.apply_queue_policy(host,item.id,item.name,item.arguments);
        END LOOP;
        IF (SELECT queue_count FROM amqp.vhosts WHERE id=host)>4096 THEN
            RAISE EXCEPTION 'policy update queue limit';
        END IF;
    END
    $fn$;

CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text, p_durable boolean, p_auto boolean, p_limit bigint, p_leased bigint, p_owner bigint, p_client bigint, p_exclusive boolean, p_passive boolean, p_max bigint, p_length bigint DEFAULT '-1'::integer, p_bytes bigint DEFAULT '-1'::integer, p_overflow bigint DEFAULT '-1'::integer, p_ttl bigint DEFAULT '-1'::integer, p_expires bigint DEFAULT '-1'::integer, p_single boolean DEFAULT false, p_priority bigint DEFAULT 0, p_delivery_limit bigint DEFAULT '-2'::integer, p_dlx text DEFAULT NULL::text, p_dead_key bytea DEFAULT NULL::bytea, p_timeout bigint DEFAULT NULL::bigint, p_quorum boolean DEFAULT false, p_metadata bytea DEFAULT ''::bytea)
 RETURNS TABLE(qname text, ready_count bigint, qid bigint, consumers bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_metadata IS NULL OR octet_length(p_metadata)>256 THEN RAISE EXCEPTION 'invalid queue metadata'; END IF;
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
            IF owned IS NULL AND p_metadata<>''::bytea THEN
                UPDATE amqp.queues SET metadata=p_metadata WHERE id=qid;
            ELSIF owned IS NOT NULL AND
                (SELECT metadata FROM amqp.queues WHERE id=qid) IS DISTINCT FROM p_metadata THEN
                RAISE EXCEPTION 'queue declaration mismatch';
            END IF;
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
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_overflow>=0 OR p_ttl>=0 OR p_priority>0 OR p_delivery_limit<>-2) THEN
                UPDATE amqp.dispatch SET
                    quorum=p_quorum,
                    delivery_limit=CASE WHEN p_quorum AND p_delivery_limit=-2 THEN 20 ELSE nullif(p_delivery_limit,-2) END,
                    priority_heads=CASE WHEN p_priority>0 THEN array_fill(NULL::bigint,ARRAY[p_priority::int+1]) END,
                    message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow>=1
                    WHERE queue_id=qid;
            END IF;
            IF owned IS NULL AND EXISTS (SELECT FROM amqp.queue_policies WHERE vhost=host) THEN
                PERFORM amqp.apply_queue_policy(host,qid,qname,args);
            ELSIF owned IS NULL AND p_expires>0 THEN
                UPDATE amqp.queues SET idle_ms=p_expires,
                    idle_until=clock_timestamp()+p_expires*interval '1 millisecond' WHERE id=qid;
            ELSIF owned IS NOT NULL THEN
                -- Only successful, equivalent redeclarations renew the
                -- effective timer. Never arm it while a consumer is attached.
                UPDATE amqp.queues SET idle_until=clock_timestamp()+idle_ms*interval '1 millisecond'
                    WHERE id=qid AND idle_until IS NOT NULL;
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

CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint, automatic boolean, capacity bigint, frame_limit bigint, issued bigint, p_token bigint DEFAULT NULL::bigint, p_default_ms bigint DEFAULT 45000)
 RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint, timeout_ms bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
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
        SELECT t.id,t.single_active,coalesce(least(t.consumer_timeout,t.policy_timeout),p_default_ms)
            INTO q,single_mode,timeout_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.id=amqp.active_vhost() AND t.name=qname;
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
    $function$;

    UPDATE amqp.schema_version SET version=37;
END
$policy_timers$;
