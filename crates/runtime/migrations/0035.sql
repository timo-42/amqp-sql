DO $policies$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=35 THEN RETURN; END IF;

    -- The same byte-class DFA as permission grants, compiled by the offline CLI.
    CREATE OR REPLACE FUNCTION amqp.valid_policy(program bytea) RETURNS boolean
    IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE size int:=octet_length(program); width int; states int; b int;
    BEGIN
        IF size=1 THEN RETURN get_byte(program,0)<=1; END IF;
        IF size NOT BETWEEN 260 AND 4096 OR get_byte(program,0)<>2 THEN RETURN false; END IF;
        width:=get_byte(program,1)+1;
        states:=(size-258)/width;
        IF width<2 OR states NOT BETWEEN 1 AND 255 OR (size-258)%width<>0 THEN RETURN false; END IF;
        FOR i IN 2..257 LOOP
            IF get_byte(program,i)>=width-1 THEN RETURN false; END IF;
        END LOOP;
        FOR i IN 258..size-1 LOOP
            b:=get_byte(program,i);
            IF (i-258)%width=0 THEN
                IF b>1 THEN RETURN false; END IF;
            ELSIF b<>255 AND b>=states THEN RETURN false;
            END IF;
        END LOOP;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.policy_matches(program bytea, subject bytea) RETURNS boolean
    IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE pos int:=258; width int; state int;
    BEGIN
        IF octet_length(subject)>255 OR octet_length(program)>4096 THEN
            RAISE EXCEPTION 'policy input too large';
        END IF;
        IF octet_length(program)=1 THEN RETURN get_byte(program,0)=1; END IF;
        width:=get_byte(program,1)+1;
        FOR i IN 0..octet_length(subject)-1 LOOP
            state:=get_byte(program,pos+1+get_byte(program,2+get_byte(subject,i)));
            IF state=255 THEN RETURN true; END IF;
            pos:=258+state*width;
        END LOOP;
        RETURN get_byte(program,pos)=1;
    END
    $fn$;

    CREATE TABLE IF NOT EXISTS amqp.queue_policies (
        vhost bigint NOT NULL REFERENCES amqp.vhosts ON DELETE CASCADE,
        is_operator boolean NOT NULL,
        name text COLLATE "C" NOT NULL CHECK(octet_length(name) BETWEEN 1 AND 255),
        pattern text NOT NULL CHECK(octet_length(pattern) BETWEEN 1 AND 255),
        program bytea NOT NULL CHECK(amqp.valid_policy(program)),
        priority bigint NOT NULL CHECK(priority BETWEEN -2147483648 AND 2147483647),
        max_length bigint CHECK(max_length>=0),
        reject_publish boolean,
        CHECK(max_length IS NOT NULL OR reject_publish IS NOT NULL),
        PRIMARY KEY(vhost,is_operator,name)
    );
    CREATE INDEX IF NOT EXISTS policy_precedence ON amqp.queue_policies(vhost,is_operator,priority DESC,name);

    CREATE OR REPLACE FUNCTION amqp.apply_queue_policy(host bigint, q bigint, subject text, args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE normal amqp.queue_policies; op amqp.queue_policies;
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
        cap bigint DEFAULT NULL, reject boolean DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF pat IS NULL THEN
            DELETE FROM amqp.queue_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown policy'; END IF;
        ELSE
            INSERT INTO amqp.queue_policies VALUES(host,op,policy,pat,dfa,rank,cap,reject)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,max_length=cap,reject_publish=reject;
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

    CREATE OR REPLACE FUNCTION amqp.trim_ready() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE chosen bigint; returned boolean; level bigint; body_size bigint; stored_size bigint;
    BEGIN
        IF NEW.ready=0 THEN
            IF NEW.max_bytes IS NOT NULL THEN NEW.ready_bytes:=0; END IF;
            RETURN NEW;
        END IF;
        -- A policy change can require trimming even when ready did not increase.
        IF NEW.reject_publish OR (NEW.ready<=OLD.ready
            AND NEW.max_length IS NOT DISTINCT FROM OLD.max_length
            AND NEW.reject_publish=OLD.reject_publish) THEN RETURN NEW; END IF;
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

    UPDATE amqp.schema_version SET version=35;
END
$policies$;
