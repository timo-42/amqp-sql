DO $dynamic$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=45 THEN RETURN; END IF;

    -- The link slot, not the peer's reusable handle, owns this queue.
    CREATE TABLE IF NOT EXISTS amqp.dynamic_nodes (
        queue_id bigint PRIMARY KEY REFERENCES amqp.queues(id) ON DELETE CASCADE,
        vhost bigint NOT NULL,
        owner_id bigint NOT NULL CHECK (owner_id>0),
        client bigint NOT NULL,
        channel bigint NOT NULL CHECK (channel BETWEEN 1 AND 65535),
        expires timestamptz NOT NULL,
        UNIQUE (vhost,owner_id,client,channel)
    );
    CREATE INDEX IF NOT EXISTS dynamic_expiry ON amqp.dynamic_nodes(vhost,expires);

    CREATE OR REPLACE FUNCTION amqp.open_dynamic(n text,own bigint,conn bigint,slot bigint,
        capacity bigint,leases bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); result bigint;
    BEGIN
        IF n IS NULL OR octet_length(n)<>40 OR n !~ '^amq[.]dyn-[0-9a-f]{32}$' THEN
            RAISE EXCEPTION 'invalid dynamic name' USING ERRCODE='AQ403';
        END IF;
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE;
        IF EXISTS (SELECT 1 FROM amqp.queues WHERE vhost=host AND name=n) THEN
            RAISE EXCEPTION 'dynamic name collision' USING ERRCODE='AQ506';
        END IF;
        SELECT qid INTO STRICT result FROM amqp.open_queue(n,false,false,capacity,leases,
            own,conn,false,false,maximum);
        INSERT INTO amqp.dynamic_nodes VALUES(result,host,own,conn,slot,clock_timestamp()+interval '60 seconds');
        RETURN result;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.open_dynamic_source(n text,own bigint,tok bigint,conn bigint,
        slot bigint,rank bigint,capacity bigint,leases bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        PERFORM amqp.open_dynamic(n,own,conn,slot,capacity,leases,maximum);
        IF amqp.subscribe_source(n,own,tok,conn,slot,false,rank,false,NULL,false)<>0 THEN
            RAISE EXCEPTION 'dynamic registration failed' USING ERRCODE='AQ506';
        END IF;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.release_dynamic(own bigint,conn bigint,slot bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); ids bigint[]; item record; result bigint;
    BEGIN
        IF maximum IS NULL OR maximum NOT BETWEEN 1 AND 4294967295 THEN
            RAISE EXCEPTION 'invalid dynamic cleanup bound';
        END IF;
        IF own IS NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.dynamic_nodes WHERE vhost=host
                       AND expires<=statement_timestamp() ORDER BY expires LIMIT 1);
        ELSE
            ids:=ARRAY(SELECT queue_id FROM amqp.dynamic_nodes WHERE vhost=host
                       AND owner_id=own AND client=conn AND (slot=0 OR channel=slot)
                       ORDER BY channel LIMIT maximum);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE;
        -- Recheck the lease and identity under lock. Never delete a replacement
        -- queue which has acquired the same name since the initial selection.
        FOR item IN SELECT q.name FROM amqp.dynamic_nodes d JOIN amqp.queues q ON q.id=d.queue_id
            WHERE d.vhost=host AND q.vhost=host AND d.queue_id=ANY(ids) AND
              ((own IS NULL AND d.expires<=statement_timestamp())
                OR (d.owner_id=own AND d.client=conn AND (slot=0 OR d.channel=slot)))
            ORDER BY q.id FOR UPDATE OF q,d
        LOOP
            SELECT code INTO STRICT result FROM amqp.clear_queue(item.name,true,false,false);
            IF result<>0 THEN RAISE EXCEPTION 'dynamic queue cleanup failed'; END IF;
        END LOOP;
        RETURN 0;
    END
    $f$;
    UPDATE amqp.schema_version SET version=45;
END
$dynamic$;
