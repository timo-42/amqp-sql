-- Continues the same offline migration transaction.
DO $topology$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=3 THEN RETURN; END IF;
    ALTER TABLE amqp.exchanges ADD COLUMN revision bigint NOT NULL DEFAULT 1;
    CREATE INDEX binding_source ON amqp.bindings(source,routing_key,target_queue);

    CREATE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text,
                                 queue_name text, binding_key bytea, flags bigint,
                                 exchange_limit bigint, binding_limit bigint)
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
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN 404; END IF;
        IF src.kind='headers' THEN RETURN 540; END IF;
        SELECT id INTO dest FROM amqp.queues WHERE vhost=host AND name=queue_name;
        IF NOT FOUND THEN RETURN 404; END IF;
        IF op='bind' THEN
            IF EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id AND target_queue=dest
                       AND routing_key=binding_key AND arguments=''::bytea) THEN RETURN 0; END IF;
            IF (SELECT count(*) FROM amqp.bindings WHERE vhost=host)>=binding_limit THEN RETURN 506; END IF;
            INSERT INTO amqp.bindings(vhost,source,target_queue,routing_key)
                VALUES(host,src.id,dest,binding_key);
        ELSIF op='unbind' THEN
            DELETE FROM amqp.bindings WHERE source=src.id AND target_queue=dest
                AND routing_key=binding_key AND arguments=''::bytea;
            IF NOT FOUND THEN RETURN 0; END IF;
            IF src.auto_delete AND NOT EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id) THEN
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

    -- A binding mutation between the bounded lookup and the append must
    -- abort the entire fanout, even if the name was deleted and recreated.
    CREATE FUNCTION amqp.publish_named(sender bigint, sequence_number bigint, targets bigint[],
                  source_id bigint, expected_revision bigint, exchange_name bytea,
                  routing_key bytea, properties bytea, body bytea)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        PERFORM id FROM amqp.exchanges WHERE id=source_id AND revision=expected_revision
            AND NOT internal AND convert_to(name,'UTF8')=exchange_name FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,targets,exchange_name,routing_key,properties,body);
    END
    $fn$;
    UPDATE amqp.schema_version SET version=3;
END
$topology$;
