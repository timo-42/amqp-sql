DO $metadata$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=50 THEN RETURN; END IF;
    -- Basic declarations compare operational arguments only. Management
    -- PUT and direct storage callers retain strict metadata comparison.
    DROP FUNCTION IF EXISTS amqp.open_queue(text,boolean,boolean,bigint,bigint,bigint,bigint,boolean,boolean,bigint,bigint,bigint,bigint,bigint,bigint,boolean,bigint,bigint,text,bytea,bigint,boolean,bytea);
CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text, p_durable boolean, p_auto boolean, p_limit bigint, p_leased bigint, p_owner bigint, p_client bigint, p_exclusive boolean, p_passive boolean, p_max bigint, p_length bigint DEFAULT '-1'::integer, p_bytes bigint DEFAULT '-1'::integer, p_overflow bigint DEFAULT '-1'::integer, p_ttl bigint DEFAULT '-1'::integer, p_expires bigint DEFAULT '-1'::integer, p_single boolean DEFAULT false, p_priority bigint DEFAULT 0, p_delivery_limit bigint DEFAULT '-2'::integer, p_dlx text DEFAULT NULL::text, p_dead_key bytea DEFAULT NULL::bytea, p_timeout bigint DEFAULT NULL::bigint, p_quorum boolean DEFAULT false, p_metadata bytea DEFAULT ''::bytea, p_basic boolean DEFAULT false)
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
            ELSIF owned IS NOT NULL AND p_basic IS NOT TRUE AND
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

    UPDATE amqp.schema_version SET version=50;
END
$metadata$;
