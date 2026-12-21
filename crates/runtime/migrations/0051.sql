-- Modulus exchanges retain binding identity but ignore binding predicates.
DO $modulus$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=51 THEN RETURN; END IF;
    ALTER TABLE amqp.exchanges DROP CONSTRAINT exchanges_kind_check,
        ADD CONSTRAINT exchanges_kind_check CHECK (kind IN
            ('direct','fanout','topic','headers','x-local-random','x-modulus-hash'));

CREATE OR REPLACE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text, queue_name text, binding_key bytea, flags bigint, exchange_limit bigint, binding_limit bigint, args bytea DEFAULT '\x'::bytea, metadata bytea DEFAULT ''::bytea)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        host bigint;
        src amqp.exchanges%ROWTYPE;
        dest bigint;
        affected bigint[];
    BEGIN
        -- Serialize capacity checks with mutation within this vhost.
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        SELECT * INTO src FROM amqp.exchanges WHERE vhost=host AND name=exchange_name FOR UPDATE;
        IF op='declare' THEN
            IF (flags & 1)<>0 THEN RETURN CASE WHEN FOUND THEN 0 ELSE 404 END; END IF;
            IF FOUND THEN
                IF src.kind<>exchange_kind OR src.durable<>((flags & 2)<>0)
                   OR src.auto_delete<>((flags & 4)<>0) OR src.internal<>((flags & 8)<>0)
                   OR src.arguments<>args OR src.metadata<>metadata THEN RETURN 406; END IF;
            ELSE
                IF exchange_name LIKE 'amq.%' THEN RETURN 403; END IF;
                IF (SELECT count(*) FROM amqp.exchanges WHERE vhost=host)>=exchange_limit THEN RETURN 506; END IF;
                IF args IS NULL OR octet_length(args)>255 OR convert_from(args,'UTF8') IS NULL THEN
                    RETURN 406;
                END IF;
                -- A lookup that observed a missing alternate must fail validation
                -- if the target appears before the final publish transaction.
                UPDATE amqp.exchanges SET revision=revision+1 WHERE vhost=host
                    AND coalesce(policy_alternate,arguments)<>''::bytea
                    AND coalesce(policy_alternate,arguments)=convert_to(exchange_name,'UTF8');
                INSERT INTO amqp.exchanges(vhost,name,kind,durable,auto_delete,internal,arguments,metadata,policy_alternate)
                    VALUES(host,exchange_name,exchange_kind,(flags & 2)<>0,(flags & 4)<>0,(flags & 8)<>0,args,metadata,
                           amqp.exchange_override(host,exchange_name,args));
            END IF;
            RETURN 0;
        END IF;
        IF exchange_name='' THEN RETURN 403; END IF;
        IF op='delete' THEN
            IF src.id IS NULL THEN RETURN 0; END IF;
            IF (flags & 1)<>0 AND EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id)
                THEN RETURN 406; END IF;
            affected:=ARRAY(SELECT DISTINCT source FROM amqp.bindings
                WHERE target_exchange=src.id AND source<>src.id);
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            PERFORM amqp.prune_sources(host,affected);
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN CASE WHEN op IN ('unbind','unlink') THEN 0 ELSE 404 END; END IF;
        IF src.kind NOT IN ('headers','x-modulus-hash') AND args<>''::bytea THEN RETURN 540; END IF;
        IF op IN ('link','unlink') THEN
            IF queue_name='' THEN RETURN 403; END IF;
            SELECT id INTO dest FROM amqp.exchanges WHERE vhost=host AND name=queue_name;
        ELSE
            SELECT id INTO dest FROM amqp.queues WHERE vhost=host AND name=queue_name;
        END IF;
        IF dest IS NULL THEN RETURN CASE WHEN op IN ('unbind','unlink') THEN 0 ELSE 404 END; END IF;
        IF src.kind='x-local-random' AND op IN ('bind','link') AND
           (op='link' OR binding_key<>''::bytea OR
            NOT EXISTS (SELECT 1 FROM amqp.dispatch WHERE queue_id=dest AND NOT quorum))
        THEN RETURN 406; END IF;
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
            PERFORM amqp.prune_sources(host,ARRAY[src.id]);
            RETURN 0;
        ELSE
            RAISE EXCEPTION 'invalid topology request';
        END IF;
        UPDATE amqp.exchanges SET revision=revision+1 WHERE id=src.id;
        RETURN 0;
    END
    $function$;

    UPDATE amqp.schema_version SET version=51;
END
$modulus$;
