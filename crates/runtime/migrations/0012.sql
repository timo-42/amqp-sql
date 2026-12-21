DO $idle$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=12 THEN RETURN; END IF;
    ALTER TABLE amqp.queues
        ADD COLUMN idle_ms bigint CHECK (idle_ms BETWEEN 1 AND 9007199254740991),
        ADD COLUMN idle_until timestamptz CHECK (idle_until IS NULL OR idle_ms IS NOT NULL);
    CREATE INDEX idle_queues ON amqp.queues(vhost,idle_until,id) WHERE idle_until IS NOT NULL;

    CREATE OR REPLACE FUNCTION amqp.queue_access(p_name text,p_owner bigint,p_client bigint,op text)
    RETURNS text LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; q amqp.queues%ROWTYPE;
    BEGIN
        IF op IN ('declare','clear','bind','unbind') THEN
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        END IF;
        IF op='consume' THEN
            SELECT * INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR NO KEY UPDATE;
        ELSE
            SELECT * INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR KEY SHARE;
        END IF;
        IF NOT FOUND THEN
            IF op IN ('consume','get','passive') THEN
                RAISE EXCEPTION 'missing queue' USING ERRCODE='AQ404';
            END IF;
        ELSIF q.exclusive_owner IS NOT NULL AND
            (q.exclusive_owner IS DISTINCT FROM p_owner OR q.exclusive_client IS DISTINCT FROM p_client
             OR q.exclusive_until<=clock_timestamp()) THEN
            RAISE EXCEPTION 'resource locked' USING ERRCODE='AQ405';
        END IF;
        -- An empty get and a passive redeclaration also count as use.
        -- The queue lock protects the identity through this transaction.
        IF op IN ('get','passive') AND q.idle_until IS NOT NULL THEN
            UPDATE amqp.queues SET idle_until=clock_timestamp()+idle_ms*interval '1 millisecond'
                WHERE id=q.id AND idle_until IS NOT NULL;
        END IF;
        RETURN p_name;
    END
    $fn$;

    DROP FUNCTION amqp.open_queue;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1,p_expires bigint DEFAULT -1)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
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

    CREATE OR REPLACE FUNCTION amqp.subscribe(p_name text,p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,p_exclusive boolean DEFAULT false)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint; automatic boolean; instant timestamptz;
    BEGIN
        SELECT t.id,t.auto_delete INTO q,automatic FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        instant:=clock_timestamp();
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q
                   AND expires>instant AND (p_exclusive OR exclusive_consumer))
            THEN RETURN 403; END IF;
        IF automatic AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q)
           AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant)
            THEN RETURN 404; END IF;
        INSERT INTO amqp.subscriptions VALUES(p_owner,p_token,p_client,p_channel,q,
            instant+interval '60 seconds',p_exclusive);
        UPDATE amqp.queues SET idle_until=NULL WHERE id=q AND idle_until IS NOT NULL;
        RETURN 0;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.unsubscribe(p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        ids bigint[];
        q record;
        result bigint;
        removed bigint;
        remaining bigint:=maximum;
        cutoff timestamptz:=statement_timestamp();
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN
            RAISE EXCEPTION 'invalid consumer limit';
        END IF;
        IF p_owner IS NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE expires<=cutoff
                       ORDER BY expires LIMIT maximum);
        ELSIF p_token IS NOT NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE owner_id=p_owner AND token=p_token);
        ELSE
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE owner_id=p_owner AND client=p_client
                       AND (p_channel=0 OR channel=p_channel) LIMIT maximum+1);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        IF cardinality(ids)>maximum THEN RAISE EXCEPTION 'consumer limit exceeded'; END IF;

        -- Take the same locks as clear_queue before touching registrations.
        -- Never use a name observed before the lock to delete a replacement.
        IF EXISTS (SELECT 1 FROM amqp.queues WHERE id=ANY(ids) AND auto_delete) THEN
            PERFORM id FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        END IF;
        FOR q IN SELECT t.id,t.name,t.auto_delete,t.idle_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
                 WHERE v.name='/' AND t.id=ANY(ids) ORDER BY t.id FOR UPDATE OF t
        LOOP
            IF p_owner IS NULL THEN
                DELETE FROM amqp.subscriptions WHERE (owner_id,token) IN
                    (SELECT owner_id,token FROM amqp.subscriptions WHERE queue_id=q.id AND expires<=cutoff
                     ORDER BY expires LIMIT remaining);
            ELSIF p_token IS NOT NULL THEN
                DELETE FROM amqp.subscriptions WHERE queue_id=q.id AND owner_id=p_owner AND token=p_token;
            ELSE
                DELETE FROM amqp.subscriptions WHERE queue_id=q.id AND owner_id=p_owner AND client=p_client
                    AND (p_channel=0 OR channel=p_channel);
            END IF;
            GET DIAGNOSTICS removed = ROW_COUNT;
            remaining:=remaining-removed;
            IF remaining<0 THEN RAISE EXCEPTION 'consumer limit exceeded'; END IF;
            -- A sweep must not cascade through another batch of expired
            -- registrations. Explicit cancellation still deletes immediately.
            IF removed>0 AND q.auto_delete AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions
                    WHERE queue_id=q.id AND (p_owner IS NULL OR expires>clock_timestamp())) THEN
                SELECT code INTO STRICT result FROM amqp.clear_queue(q.name,true,true,false);
                IF result<>0 THEN RAISE EXCEPTION 'auto-delete failed'; END IF;
            ELSIF removed>0 AND q.idle_ms IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM amqp.subscriptions WHERE queue_id=q.id) THEN
                -- Start a full idle period after the last cancellation or
                -- after collecting the last batch of abandoned registrations.
                UPDATE amqp.queues SET idle_until=clock_timestamp()+q.idle_ms*interval '1 millisecond'
                    WHERE id=q.id;
            END IF;
        END LOOP;
        RETURN 0;
    END
    $fn$;

    CREATE FUNCTION amqp.expire_queue() RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; candidates bigint[]; candidate bigint; victim text; result bigint;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        candidates:=ARRAY(SELECT id FROM amqp.queues
            WHERE vhost=host AND idle_until<=statement_timestamp()
            ORDER BY idle_until,id LIMIT 64);
        IF cardinality(candidates)=0 THEN RETURN 0; END IF;

        -- Lock in topology order and recheck by identity. A successful
        -- renewal, replacement or consumer registration wins the race.
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        SELECT id,name INTO candidate,victim FROM amqp.queues
            WHERE vhost=host AND id=ANY(candidates) AND idle_until<=statement_timestamp()
            ORDER BY idle_until,id LIMIT 1 FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        SELECT code INTO STRICT result FROM amqp.clear_queue(victim,true,true,false);
        IF result<>0 THEN RAISE EXCEPTION 'idle queue cleanup failed'; END IF;
        RETURN candidate;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=12;
END
$idle$;
