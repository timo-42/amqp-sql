DO $plain_queues$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=44 THEN RETURN; END IF;

    -- An unqualified AMQP 1.0 terminus can refer to an existing queue
    -- with arbitrary settings. Only a missing name needs declaration.
    CREATE OR REPLACE FUNCTION amqp.ensure_queue(n text, capacity bigint, leases bigint, maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        host bigint:=amqp.active_vhost();
        result bigint;
    BEGIN
        IF n IS NULL OR octet_length(n) NOT BETWEEN 1 AND 255 OR n LIKE 'amq.%' OR strpos(n,'/')<>0 THEN
            RAISE EXCEPTION 'invalid plain queue name' USING ERRCODE='AQ403';
        END IF;
        SELECT id INTO result FROM amqp.queues WHERE vhost=host AND name=n;
        IF FOUND THEN RETURN result; END IF;
        -- A concurrent declaration may have won the vhost lock.
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE;
        SELECT id INTO result FROM amqp.queues WHERE vhost=host AND name=n;
        IF NOT FOUND THEN
            SELECT qid INTO STRICT result FROM amqp.open_queue(n,true,false,capacity,leases,
                0,0,false,false,maximum);
        END IF;
        RETURN result;
    END
    $f$;

    UPDATE amqp.schema_version SET version=44;
END
$plain_queues$;
