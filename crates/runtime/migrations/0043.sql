DO $pruning$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=43 THEN RETURN; END IF;

    -- Caller holds the vhost lock. Only exchanges which actually lost an
    -- outgoing binding are candidates. Each nonempty wave deletes at least
    -- one exchange. A source may become empty after several different waves.
    CREATE OR REPLACE FUNCTION amqp.prune_sources(host bigint, affected bigint[])
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        doomed bigint[];
        remaining integer:=1024;
    BEGIN
        FOR wave IN 1..1025 LOOP
            IF cardinality(affected)=0 THEN RETURN; END IF;
            IF cardinality(affected)>1024 THEN EXIT; END IF;
            doomed:=ARRAY(SELECT e.id FROM amqp.exchanges e
                WHERE e.vhost=host AND e.id=ANY(affected) AND e.auto_delete
                  AND NOT EXISTS (SELECT 1 FROM amqp.bindings b WHERE b.source=e.id));
            UPDATE amqp.exchanges SET revision=revision+1
                WHERE vhost=host AND id=ANY(affected) AND NOT (id=ANY(doomed));
            IF cardinality(doomed)=0 THEN RETURN; END IF;
            remaining:=remaining-cardinality(doomed);
            IF remaining<0 THEN EXIT; END IF;
            WITH lost AS (
                DELETE FROM amqp.bindings WHERE vhost=host AND target_exchange=ANY(doomed)
                RETURNING source
            )
            SELECT ARRAY(SELECT DISTINCT source FROM lost) INTO affected;
            DELETE FROM amqp.exchanges WHERE vhost=host AND id=ANY(doomed);
        END LOOP;
        RAISE EXCEPTION 'exchange pruning limit' USING ERRCODE='AQ506';
    END
    $f$;

CREATE OR REPLACE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text, queue_name text, binding_key bytea, flags bigint, exchange_limit bigint, binding_limit bigint, args bytea DEFAULT '\x'::bytea, metadata bytea DEFAULT ''::bytea)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        host bigint;
        src amqp.exchanges%ROWTYPE;
        dest bigint;
        affected bigint[];
    BEGIN
        -- Serialize capacity checks with mutation within this vhost.
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        SELECT * INTO src FROM amqp.exchanges WHERE vhost=host AND name=exchange_name FOR UPDATE;
        IF op='declare' THEN
            IF (flags & 1)<>0 THEN RETURN CASE WHEN FOUND THEN 0 ELSE 404 END; END IF;
            IF FOUND THEN
                IF src.kind<>exchange_kind OR src.durable<>((flags & 2)<>0)
                   OR src.auto_delete<>((flags & 4)<>0) OR src.internal<>((flags & 8)<>0)
                   OR src.arguments<>args OR src.metadata<>metadata THEN RETURN 406; END IF;
            ELSE
                IF exchange_name LIKE 'amq.%' THEN RETURN 403; END IF;
                IF (SELECT count(*) FROM amqp.exchanges WHERE vhost=host)>=exchange_limit THEN RETURN 506; END IF;
                IF args IS NULL OR octet_length(args)>255 OR convert_from(args,'UTF8') IS NULL THEN
                    RETURN 406;
                END IF;
                -- A lookup that observed a missing alternate must fail validation
                -- if the target appears before the final publish transaction.
                UPDATE amqp.exchanges SET revision=revision+1 WHERE vhost=host
                    AND coalesce(policy_alternate,arguments)<>''::bytea
                    AND coalesce(policy_alternate,arguments)=convert_to(exchange_name,'UTF8');
                INSERT INTO amqp.exchanges(vhost,name,kind,durable,auto_delete,internal,arguments,metadata,policy_alternate)
                    VALUES(host,exchange_name,exchange_kind,(flags & 2)<>0,(flags & 4)<>0,(flags & 8)<>0,args,metadata,
                           amqp.exchange_override(host,exchange_name,args));
            END IF;
            RETURN 0;
        END IF;
        IF exchange_name='' THEN RETURN 403; END IF;
        IF op='delete' THEN
            IF src.id IS NULL THEN RETURN 0; END IF;
            IF (flags & 1)<>0 AND EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id)
                THEN RETURN 406; END IF;
            affected:=ARRAY(SELECT DISTINCT source FROM amqp.bindings
                WHERE target_exchange=src.id AND source<>src.id);
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            PERFORM amqp.prune_sources(host,affected);
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN CASE WHEN op IN ('unbind','unlink') THEN 0 ELSE 404 END; END IF;
        IF src.kind<>'headers' AND args<>''::bytea THEN RETURN 540; END IF;
        IF op IN ('link','unlink') THEN
            IF queue_name='' THEN RETURN 403; END IF;
            SELECT id INTO dest FROM amqp.exchanges WHERE vhost=host AND name=queue_name;
        ELSE
            SELECT id INTO dest FROM amqp.queues WHERE vhost=host AND name=queue_name;
        END IF;
        IF dest IS NULL THEN RETURN CASE WHEN op IN ('unbind','unlink') THEN 0 ELSE 404 END; END IF;
        IF src.kind='x-local-random' AND op IN ('bind','link') AND
           (op='link' OR binding_key<>''::bytea OR
            NOT EXISTS (SELECT 1 FROM amqp.dispatch WHERE queue_id=dest AND NOT quorum))
        THEN RETURN 406; END IF;
        IF op IN ('bind','link') THEN
            IF EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id
                       AND (CASE WHEN op='link' THEN target_exchange ELSE target_queue END)=dest
                       AND routing_key=binding_key AND arguments=args) THEN RETURN 0; END IF;
            IF (SELECT count(*) FROM amqp.bindings WHERE vhost=host)>=binding_limit THEN RETURN 506; END IF;
            INSERT INTO amqp.bindings(vhost,source,target_queue,target_exchange,routing_key,arguments)
                VALUES(host,src.id,CASE WHEN op='bind' THEN dest END,CASE WHEN op='link' THEN dest END,binding_key,args);
        ELSIF op IN ('unbind','unlink') THEN
            DELETE FROM amqp.bindings WHERE source=src.id
                AND (CASE WHEN op='unlink' THEN target_exchange ELSE target_queue END)=dest
                AND routing_key=binding_key AND arguments=args;
            IF NOT FOUND THEN RETURN 0; END IF;
            PERFORM amqp.prune_sources(host,ARRAY[src.id]);
            RETURN 0;
        ELSE
            RAISE EXCEPTION 'invalid topology request';
        END IF;
        UPDATE amqp.exchanges SET revision=revision+1 WHERE id=src.id;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.clear_queue(p_name text, remove_queue boolean, unused boolean, empty_only boolean)
 RETURNS TABLE(code bigint, removed bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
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
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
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
            PERFORM amqp.prune_sources(host,affected);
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
    $function$;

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
            IF qid IS NOT NULL AND owned<>p_exclusive THEN
                IF p_exclusive THEN RAISE EXCEPTION 'resource locked' USING ERRCODE='AQ405'; END IF;
                RAISE EXCEPTION 'queue declaration mismatch';
            END IF;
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

    UPDATE amqp.schema_version SET version=43;
END
$pruning$;
