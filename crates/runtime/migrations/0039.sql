DO $retry_policy$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=39 THEN RETURN; END IF;
    ALTER TABLE amqp.queue_policies
        ADD COLUMN IF NOT EXISTS delivery_limit bigint CHECK(delivery_limit BETWEEN -1 AND 2147483647),
        ADD COLUMN IF NOT EXISTS dlx text CHECK(octet_length(dlx)<=255),
        ADD COLUMN IF NOT EXISTS dead_key text CONSTRAINT policy_dead_key_check CHECK(dead_key IS NULL OR (octet_length(dead_key)<=255 AND dlx IS NOT NULL)),
        DROP CONSTRAINT queue_policies_check,
        ADD CONSTRAINT queue_policies_check CHECK(max_length IS NOT NULL OR reject_publish IS NOT NULL
            OR expires_ms IS NOT NULL OR consumer_ms IS NOT NULL OR max_bytes IS NOT NULL
            OR delivery_limit IS NOT NULL OR dlx IS NOT NULL);

    -- Declared routes never change. A policy-only source has no declared
    -- exchange. Keep its capacity and pending counter even after removal.
    ALTER TABLE amqp.dead_sources
        ALTER COLUMN exchange_name DROP NOT NULL,
        ADD COLUMN IF NOT EXISTS policy_exchange text CHECK(octet_length(policy_exchange)<=255),
        ADD COLUMN IF NOT EXISTS policy_key bytea CONSTRAINT source_policy_key_check CHECK(policy_key IS NULL OR (octet_length(policy_key)<=255 AND policy_exchange IS NOT NULL));
    ALTER TABLE amqp.dead_letters
        ADD COLUMN IF NOT EXISTS target text CHECK(octet_length(target)<=255),
        ADD COLUMN IF NOT EXISTS target_key bytea CONSTRAINT letter_target_key_check CHECK(target_key IS NULL OR (octet_length(target_key)<=255 AND target IS NOT NULL));

    CREATE OR REPLACE FUNCTION amqp.stage_letter(q bigint, item bigint, why text)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE dest text; override_key bytea;
    BEGIN
        UPDATE amqp.dead_sources SET pending=pending+1 WHERE queue_id=q AND pending<capacity
            AND (exchange_name IS NOT NULL OR policy_exchange IS NOT NULL)
            RETURNING policy_exchange,policy_key INTO dest,override_key;
        IF NOT FOUND THEN RAISE EXCEPTION 'dead letter capacity exhausted' USING ERRCODE='AQ506'; END IF;
        -- A null target refers to the immutable declaration, including
        -- letters staged before schema 39. Empty text is the default exchange.
        INSERT INTO amqp.dead_letters(seq,queue_id,reason,target,target_key)
            VALUES(item,q,why,dest,override_key);
    END
    $fn$;

    DROP FUNCTION IF EXISTS amqp.change_queue_policy(text,boolean,text,text,bytea,bigint,bigint,boolean,bigint,bigint,bigint);
    CREATE OR REPLACE FUNCTION amqp.apply_queue_policy(host bigint, q bigint, subject text, args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE normal amqp.queue_policies; op amqp.queue_policies;
            declared_limit bigint; budget bigint; quorum_mode boolean; slots bigint;
            has_source boolean; declared_exchange text; dest text; override_key bytea; enabled boolean;
            old_idle bigint; old_timeout bigint; idle bigint; timeout bigint;
            byte_cap bigint; cap bigint; mode int; reject boolean; forward boolean; key bytea:=convert_to(subject,'UTF8');
    BEGIN
        SELECT * INTO normal FROM amqp.queue_policies WHERE vhost=host AND NOT is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        SELECT * INTO op FROM amqp.queue_policies WHERE vhost=host AND is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        -- The declaration is immutable. Its first three int8 fields are
        -- length, bytes and overflow. Shorter suffix-only forms omit all three.
        IF octet_length(args)>=24 THEN
            cap:=nullif(('x'||encode(substr(args,1,8),'hex'))::bit(64)::bigint,-1);
            byte_cap:=nullif(('x'||encode(substr(args,9,8),'hex'))::bit(64)::bigint,-1);
            mode:=nullif(('x'||encode(substr(args,17,8),'hex'))::bit(64)::bigint,-1);
            IF cap<0 OR byte_cap<0 OR mode NOT BETWEEN 0 AND 2 THEN RAISE EXCEPTION 'invalid declaration'; END IF;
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
        -- The suffix uses one byte for single active, two for priority
        -- and four for the signed delivery limit, always in that order.
        IF (octet_length(args) & 4)<>0 THEN
            declared_limit:=('x'||encode(substr(args,octet_length(args)-3,4),'hex'))::bit(32)::int;
            IF declared_limit < -1 THEN RAISE EXCEPTION 'invalid delivery limit'; END IF;
        END IF;
        SELECT quorum,max_leased INTO STRICT quorum_mode,slots FROM amqp.dispatch
            WHERE queue_id=q FOR UPDATE;
        budget:=coalesce(least(nullif(declared_limit,-1),nullif(normal.delivery_limit,-1),
                               nullif(op.delivery_limit,-1)),
                         declared_limit,normal.delivery_limit,op.delivery_limit,
                         CASE WHEN quorum_mode THEN 20 END);
        -- Select the exchange and key as a pair. A policy without an
        -- override key preserves the original message routing key.
        SELECT exchange_name INTO declared_exchange FROM amqp.dead_sources WHERE queue_id=q;
        has_source:=FOUND;
        IF op.dlx IS NOT NULL THEN
            dest:=op.dlx;
            override_key:=convert_to(op.dead_key,'UTF8');
        ELSIF declared_exchange IS NULL AND normal.dlx IS NOT NULL THEN
            dest:=normal.dlx;
            override_key:=convert_to(normal.dead_key,'UTF8');
        END IF;
        IF has_source THEN
            UPDATE amqp.dead_sources SET policy_exchange=dest,policy_key=override_key
                WHERE queue_id=q AND (policy_exchange IS DISTINCT FROM dest OR policy_key IS DISTINCT FROM override_key);
        ELSIF dest IS NOT NULL THEN
            INSERT INTO amqp.dead_sources(queue_id,capacity,policy_exchange,policy_key)
                VALUES(q,slots,dest,override_key);
        END IF;
        enabled:=declared_exchange IS NOT NULL OR dest IS NOT NULL;
        cap:=least(cap,normal.max_length,op.max_length);
        byte_cap:=least(byte_cap,normal.max_bytes,op.max_bytes);
        reject:=coalesce(op.reject_publish,mode>0,normal.reject_publish,false);
        forward:=op.reject_publish IS NULL AND coalesce(mode=2,false);
        UPDATE amqp.dispatch SET delivery_limit=budget,has_dlx=enabled,max_length=cap,max_bytes=byte_cap,
            reject_publish=reject,reject_dlx=forward,ready=ready
        WHERE queue_id=q AND (delivery_limit IS DISTINCT FROM budget OR has_dlx<>enabled
                              OR max_length IS DISTINCT FROM cap OR max_bytes IS DISTINCT FROM byte_cap
                              OR reject_publish<>reject
                              OR reject_dlx<>forward);
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.change_queue_policy(h text, op boolean, policy text,
        pat text DEFAULT NULL, dfa bytea DEFAULT NULL, rank bigint DEFAULT NULL,
        cap bigint DEFAULT NULL, reject boolean DEFAULT NULL,
        expiry bigint DEFAULT NULL, consumer bigint DEFAULT NULL, body_cap bigint DEFAULT NULL,
        retries bigint DEFAULT NULL, target text DEFAULT NULL, target_key text DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF pat IS NULL THEN
            DELETE FROM amqp.queue_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown policy'; END IF;
        ELSE
            INSERT INTO amqp.queue_policies (vhost,is_operator,name,pattern,program,priority,max_length,
                reject_publish,expires_ms,consumer_ms,max_bytes,delivery_limit,dlx,dead_key)
                VALUES(host,op,policy,pat,dfa,rank,cap,reject,expiry,consumer,body_cap,retries,target,target_key)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,max_length=cap,reject_publish=reject,expires_ms=expiry,consumer_ms=consumer,max_bytes=body_cap,
                delivery_limit=retries,dlx=target,dead_key=target_key;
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

CREATE OR REPLACE FUNCTION amqp.forward_letter(item bigint, targets bigint[], versions bigint[], names text[], props bytea, rank bigint, capacity bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; letter record; matched bigint; path text[]; selected bigint[];
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR NO KEY UPDATE;
        SELECT l.queue_id,l.reason,q.name,coalesce(l.target,s.exchange_name) AS exchange_name,
               coalesce(CASE WHEN l.target IS NULL THEN s.routing_key ELSE l.target_key END,m.routing_key) AS key,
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
    $function$;

    UPDATE amqp.schema_version SET version=39;
END
$retry_policy$;
