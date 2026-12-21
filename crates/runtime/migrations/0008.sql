DO $graph$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=8 THEN RETURN; END IF;
    CREATE INDEX binding_destination ON amqp.bindings(target_exchange) WHERE target_exchange IS NOT NULL;
    CREATE OR REPLACE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text,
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
            UPDATE amqp.exchanges SET revision=revision+1 WHERE id IN
                (SELECT source FROM amqp.bindings WHERE target_exchange=src.id AND source<>src.id);
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN 404; END IF;
        IF src.kind='headers' THEN RETURN 540; END IF;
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
                       AND routing_key=binding_key AND arguments=''::bytea) THEN RETURN 0; END IF;
            IF (SELECT count(*) FROM amqp.bindings WHERE vhost=host)>=binding_limit THEN RETURN 506; END IF;
            INSERT INTO amqp.bindings(vhost,source,target_queue,target_exchange,routing_key)
                VALUES(host,src.id,CASE WHEN op='bind' THEN dest END,CASE WHEN op='link' THEN dest END,binding_key);
        ELSIF op IN ('unbind','unlink') THEN
            DELETE FROM amqp.bindings WHERE source=src.id
                AND (CASE WHEN op='unlink' THEN target_exchange ELSE target_queue END)=dest
                AND routing_key=binding_key AND arguments=''::bytea;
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

    -- Every topology mutation holds the vhost lock. Validate the complete
    -- path after taking the shared lock, before touching any dispatch row.
    CREATE FUNCTION amqp.publish_graph(sender bigint, sequence_number bigint, targets bigint[],
                  versions bigint[], exchange_name bytea, routing_key bytea, properties bytea, body bytea)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE host bigint; matched bigint;
    BEGIN
        IF cardinality(versions)=2 THEN
            RETURN amqp.publish_named(sender,sequence_number,targets,versions[1],versions[2],
                                      exchange_name,routing_key,properties,body);
        END IF;
        IF versions IS NULL OR cardinality(versions)<4 OR cardinality(versions)%2<>0 THEN
            RAISE EXCEPTION 'invalid routing snapshot';
        END IF;
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR SHARE;
        SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
            JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
            WHERE i<>1 OR (NOT e.internal AND convert_to(e.name,'UTF8')=exchange_name);
        IF matched<>cardinality(versions)/2 THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,ARRAY(SELECT DISTINCT q FROM unnest(targets) q),
                            exchange_name,routing_key,properties,body);
    END
    $fn$;
    UPDATE amqp.schema_version SET version=8;
END
$graph$;
