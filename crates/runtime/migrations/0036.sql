DO $exchange_policies$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=36 THEN RETURN; END IF;

    CREATE TABLE IF NOT EXISTS amqp.exchange_policies (
        vhost bigint NOT NULL REFERENCES amqp.vhosts ON DELETE CASCADE,
        is_operator boolean NOT NULL,
        name text COLLATE "C" NOT NULL CHECK(octet_length(name) BETWEEN 1 AND 255),
        pattern text NOT NULL CHECK(octet_length(pattern) BETWEEN 1 AND 255),
        program bytea NOT NULL CHECK(amqp.valid_policy(program)),
        priority bigint NOT NULL CHECK(priority BETWEEN -2147483648 AND 2147483647),
        alternate text NOT NULL CHECK(octet_length(alternate) BETWEEN 1 AND 255),
        PRIMARY KEY(vhost,is_operator,name)
    );
    CREATE INDEX IF NOT EXISTS exchange_policy_precedence
        ON amqp.exchange_policies(vhost,is_operator DESC,priority DESC,name);

    -- Only a policy that changes the declared fallback needs an override.
    -- Existing sources therefore need no rewrite during migration.
    ALTER TABLE amqp.exchanges ADD COLUMN IF NOT EXISTS policy_alternate bytea
        CHECK (octet_length(policy_alternate) BETWEEN 1 AND 255);
    DROP INDEX IF EXISTS amqp.alternate_sources;
    CREATE INDEX alternate_sources
        ON amqp.exchanges(vhost,(coalesce(policy_alternate,arguments)))
        WHERE coalesce(policy_alternate,arguments)<>''::bytea;

    CREATE OR REPLACE FUNCTION amqp.exchange_override(host bigint, source_name text, declared bytea)
    RETURNS bytea STABLE STRICT LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $fn$
        SELECT nullif(convert_to(alternate,'UTF8'),declared)
        FROM amqp.exchange_policies
        WHERE vhost=host AND source_name<>'' AND (is_operator OR declared=''::bytea)
            AND amqp.policy_matches(program,convert_to(source_name,'UTF8'))
        ORDER BY is_operator DESC,priority DESC,name LIMIT 1
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.change_exchange_policy(h text, op boolean, policy text,
        pat text DEFAULT NULL, dfa bytea DEFAULT NULL, rank bigint DEFAULT NULL,
        target text DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF pat IS NULL THEN
            DELETE FROM amqp.exchange_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown exchange policy'; END IF;
        ELSE
            INSERT INTO amqp.exchange_policies VALUES(host,op,policy,pat,dfa,rank,target)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,alternate=target;
            IF (SELECT count(*) FROM amqp.exchange_policies WHERE vhost=host)>64 THEN
                RAISE EXCEPTION 'exchange policy limit';
            END IF;
        END IF;
        IF EXISTS(SELECT FROM amqp.exchanges WHERE vhost=host OFFSET 1024 LIMIT 1) THEN
            RAISE EXCEPTION 'policy update exchange limit';
        END IF;
        -- Fence snapshots only when their effective routing edge changes.
        WITH resolved AS MATERIALIZED (
            SELECT id,amqp.exchange_override(host,name,arguments) AS fallback
            FROM amqp.exchanges WHERE vhost=host AND name<>'' ORDER BY id LIMIT 1024
        )
        UPDATE amqp.exchanges e SET policy_alternate=r.fallback,revision=e.revision+1
        FROM resolved r WHERE e.id=r.id AND e.policy_alternate IS DISTINCT FROM r.fallback;
    END
    $fn$;

CREATE OR REPLACE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text, queue_name text, binding_key bytea, flags bigint, exchange_limit bigint, binding_limit bigint, args bytea DEFAULT '\x'::bytea, metadata bytea DEFAULT ''::bytea)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        host bigint;
        src amqp.exchanges%ROWTYPE;
        dest bigint;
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
    $function$;

    UPDATE amqp.schema_version SET version=36;
END
$exchange_policies$;
