DO $exclusive$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=7 THEN RETURN; END IF;
    ALTER TABLE amqp.queues ADD COLUMN exclusive_owner bigint,
        ADD COLUMN exclusive_client bigint, ADD COLUMN exclusive_until timestamptz,
        ADD CONSTRAINT ownership CHECK (num_nonnulls(exclusive_owner,exclusive_client,exclusive_until) IN (0,3));
    CREATE INDEX exclusive_client ON amqp.queues(exclusive_owner,exclusive_client,id)
        WHERE exclusive_owner IS NOT NULL;
    CREATE INDEX exclusive_expiry ON amqp.queues(exclusive_until) WHERE exclusive_until IS NOT NULL;

    -- Hold the name stable through the operation. Only topology operations
    -- need the vhost lock (including when the name does not yet exist).
    CREATE FUNCTION amqp.queue_access(p_name text,p_owner bigint,p_client bigint,op text)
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
        RETURN p_name;
    END
    $fn$;

    CREATE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean;
    BEGIN
        qname:=CASE WHEN p_name='' AND NOT p_passive THEN 'amq.gen-'||gen_random_uuid()::text ELSE p_name END;
        PERFORM amqp.queue_access(qname,p_owner,p_client,CASE WHEN p_passive THEN 'passive' ELSE 'declare' END);
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND (SELECT count(*) FROM amqp.queues WHERE vhost=host)>=p_max THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,''::bytea,p_limit,p_leased);
            IF p_exclusive AND owned IS NULL THEN
                UPDATE amqp.queues SET exclusive_owner=p_owner,exclusive_client=p_client,
                    exclusive_until=clock_timestamp()+interval '60 seconds' WHERE id=qid;
            END IF;
        END IF;
        SELECT ready INTO STRICT ready_count FROM amqp.dispatch WHERE queue_id=qid;
        SELECT count(*) INTO consumers FROM amqp.subscriptions WHERE queue_id=qid AND expires>statement_timestamp();
        RETURN NEXT;
    END
    $fn$;

    -- Recheck after locking by immutable id. Expiration takes a single
    -- candidate, disconnect takes at most the configured queue capacity.
    CREATE FUNCTION amqp.release_exclusive(p_owner bigint,p_client bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE ids bigint[]; item record; result bigint;
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN RAISE EXCEPTION 'invalid limit'; END IF;
        IF p_owner IS NULL THEN
            ids:=ARRAY(SELECT id FROM amqp.queues WHERE exclusive_until<=statement_timestamp()
                       ORDER BY exclusive_until LIMIT 1);
        ELSE
            ids:=ARRAY(SELECT id FROM amqp.queues WHERE exclusive_owner=p_owner AND exclusive_client=p_client
                       ORDER BY id LIMIT maximum);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        PERFORM id FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        FOR item IN SELECT q.name FROM amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost
            WHERE v.name='/' AND q.id=ANY(ids) AND
              ((p_owner IS NULL AND q.exclusive_until<=statement_timestamp())
               OR (q.exclusive_owner=p_owner AND q.exclusive_client=p_client))
            ORDER BY q.id FOR UPDATE OF q
        LOOP
            SELECT code INTO STRICT result FROM amqp.clear_queue(item.name,true,false,false);
            IF result<>0 THEN RAISE EXCEPTION 'exclusive queue cleanup failed'; END IF;
        END LOOP;
        RETURN 0;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=7;
END
$exclusive$;
