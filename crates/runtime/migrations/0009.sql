DO $headers$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=9 THEN RETURN; END IF;
    ALTER TABLE amqp.bindings ADD CONSTRAINT binding_arguments_size CHECK (octet_length(arguments)<=2048);
    DROP FUNCTION amqp.topology(text,text,text,text,bytea,bigint,bigint,bigint);
    CREATE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text,
                                 queue_name text, binding_key bytea, flags bigint,
                                 exchange_limit bigint, binding_limit bigint, args bytea DEFAULT ''::bytea)
    RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        host bigint;
        src amqp.exchanges%ROWTYPE;
        dest bigint;
    BEGIN
        -- Serialize capacity checks with mutation within this vhost.
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        SELECT * INTO src FROM amqp.exchanges WHERE vhost=host AND name=exchange_name FOR UPDATE;
        IF op='declare' THEN
            IF (flags & 1)<>0 THEN RETURN CASE WHEN FOUND THEN 0 ELSE 404 END; END IF;
            IF FOUND THEN
                IF src.kind<>exchange_kind OR src.durable<>((flags & 2)<>0)
                   OR src.auto_delete<>((flags & 4)<>0) OR src.internal<>((flags & 8)<>0)
                   OR src.arguments<>''::bytea THEN RETURN 406; END IF;
            ELSE
                IF exchange_name LIKE 'amq.%' THEN RETURN 403; END IF;
                IF (SELECT count(*) FROM amqp.exchanges WHERE vhost=host)>=exchange_limit THEN RETURN 506; END IF;
                INSERT INTO amqp.exchanges(vhost,name,kind,durable,auto_delete,internal)
                    VALUES(host,exchange_name,exchange_kind,(flags & 2)<>0,(flags & 4)<>0,(flags & 8)<>0);
            END IF;
            RETURN 0;
        END IF;
        IF exchange_name='' THEN RETURN 403; END IF;
        IF op='delete' THEN
            IF src.id IS NULL THEN RETURN 0; END IF;
            IF (flags & 1)<>0 AND EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id)
                THEN RETURN 406; END IF;
            UPDATE amqp.exchanges SET revision=revision+1 WHERE id IN
                (SELECT source FROM amqp.bindings WHERE target_exchange=src.id AND source<>src.id);
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN 404; END IF;
        IF src.kind<>'headers' AND args<>''::bytea THEN RETURN 540; END IF;
        IF op IN ('link','unlink') THEN
            IF queue_name='' THEN RETURN 403; END IF;
            SELECT id INTO dest FROM amqp.exchanges WHERE vhost=host AND name=queue_name;
        ELSE
            SELECT id INTO dest FROM amqp.queues WHERE vhost=host AND name=queue_name;
        END IF;
        IF dest IS NULL THEN RETURN 404; END IF;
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
            IF src.auto_delete AND NOT EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id) THEN
                DELETE FROM amqp.exchanges WHERE id=src.id;
                RETURN 0;
            END IF;
        ELSE
            RAISE EXCEPTION 'invalid topology request';
        END IF;
        UPDATE amqp.exchanges SET revision=revision+1 WHERE id=src.id;
        RETURN 0;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=9;
END
$headers$;
