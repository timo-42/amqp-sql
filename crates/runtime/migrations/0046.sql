DO $lifetimes$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=46 THEN RETURN; END IF;
    ALTER TABLE amqp.dynamic_nodes ADD COLUMN IF NOT EXISTS policy bigint
        NOT NULL DEFAULT 43 CHECK (policy BETWEEN 43 AND 46);
    -- A surviving node must release the creator's reusable link slot.
    ALTER TABLE amqp.dynamic_nodes ALTER COLUMN owner_id DROP NOT NULL;
    ALTER TABLE amqp.dispatch ADD COLUMN IF NOT EXISTS watch_empty boolean NOT NULL DEFAULT false;
    CREATE TABLE IF NOT EXISTS amqp.dynamic_links (
        queue_id bigint NOT NULL REFERENCES amqp.queues(id) ON DELETE CASCADE,
        vhost bigint NOT NULL,
        owner_id bigint NOT NULL CHECK (owner_id>0),
        client bigint NOT NULL,
        channel bigint NOT NULL CHECK (channel BETWEEN 1 AND 65535),
        expires timestamptz NOT NULL,
        PRIMARY KEY (vhost,owner_id,client,channel)
    );
    CREATE INDEX IF NOT EXISTS dynamic_link_queue ON amqp.dynamic_links(queue_id,expires);
    CREATE INDEX IF NOT EXISTS dynamic_link_expiry ON amqp.dynamic_links(vhost,expires);

    CREATE OR REPLACE FUNCTION amqp.attach_dynamic(n text,own bigint,conn bigint,slot bigint,
        capacity bigint,leases bigint,maximum bigint,requested bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); result bigint; lifetime bigint;
    BEGIN
        IF requested BETWEEN 43 AND 46 THEN
            result:=amqp.open_dynamic(n,own,conn,slot,capacity,leases,maximum);
            UPDATE amqp.dynamic_nodes SET policy=requested WHERE queue_id=result;
            RETURN result;
        ELSIF requested IS DISTINCT FROM 0 THEN
            RAISE EXCEPTION 'invalid dynamic lifetime';
        END IF;
        SELECT q.id,d.policy INTO result,lifetime FROM amqp.queues q
            JOIN amqp.dynamic_nodes d ON d.queue_id=q.id
            WHERE q.vhost=host AND q.name=n FOR UPDATE OF q,d;
        IF NOT FOUND THEN RETURN 0; END IF;
        IF lifetime IN (44,46) THEN
            INSERT INTO amqp.dynamic_links VALUES(result,host,own,conn,slot,clock_timestamp()+interval '60 seconds');
            UPDATE amqp.dispatch SET watch_empty=false WHERE queue_id=result AND watch_empty;
        END IF;
        RETURN result;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.attach_dynamic_source(n text,own bigint,tok bigint,conn bigint,
        slot bigint,rank bigint,capacity bigint,leases bigint,maximum bigint,requested bigint,
        wanted bytea,topic boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE result bigint;
    BEGIN
        IF amqp.attach_dynamic(n,own,conn,slot,capacity,leases,maximum,requested)=0 THEN
            RAISE EXCEPTION 'missing dynamic node' USING ERRCODE='AQ404';
        END IF;
        result:=amqp.subscribe_source(n,own,tok,conn,slot,false,rank,false,wanted,topic);
        IF result=405 THEN RAISE EXCEPTION 'locked queue' USING ERRCODE='AQ405'; END IF;
        IF result<>0 THEN RAISE EXCEPTION 'dynamic registration failed' USING ERRCODE='AQ506'; END IF;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.release_dynamic(own bigint,conn bigint,slot bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); ids bigint[]; item record; result bigint; empty_now boolean;
    BEGIN
        IF maximum IS NULL OR maximum NOT BETWEEN 1 AND 4294967295 THEN
            RAISE EXCEPTION 'invalid dynamic cleanup bound';
        END IF;
        IF own IS NULL THEN
            ids:=ARRAY((SELECT queue_id FROM amqp.dynamic_nodes WHERE vhost=host
                       AND expires<=statement_timestamp() ORDER BY expires LIMIT 1)
                       UNION ALL
                       (SELECT queue_id FROM amqp.dynamic_links WHERE vhost=host
                       AND expires<=statement_timestamp() ORDER BY expires LIMIT 1));
        ELSE
            ids:=ARRAY((SELECT queue_id FROM amqp.dynamic_nodes WHERE vhost=host
                       AND owner_id=own AND client=conn AND (slot=0 OR channel=slot)
                       ORDER BY channel LIMIT maximum)
                       UNION ALL
                       (SELECT queue_id FROM amqp.dynamic_links WHERE vhost=host
                       AND owner_id=own AND client=conn AND (slot=0 OR channel=slot)
                       ORDER BY channel LIMIT maximum));
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE;
        FOR item IN SELECT q.id,q.name,d.policy,d.owner_id FROM amqp.dynamic_nodes d
            JOIN amqp.queues q ON q.id=d.queue_id
            WHERE d.vhost=host AND q.vhost=host AND d.queue_id=ANY(ids)
            ORDER BY q.id FOR UPDATE OF q,d
        LOOP
            IF own IS NULL THEN
                DELETE FROM amqp.dynamic_links WHERE ctid IN
                    (SELECT ctid FROM amqp.dynamic_links WHERE queue_id=item.id
                     AND expires<=statement_timestamp() ORDER BY expires LIMIT 1 FOR UPDATE);
            ELSE
                DELETE FROM amqp.dynamic_links WHERE vhost=host AND queue_id=item.id
                    AND owner_id=own AND client=conn AND (slot=0 OR channel=slot);
            END IF;
            IF item.owner_id IS NOT NULL THEN
                UPDATE amqp.dynamic_nodes SET owner_id=NULL, expires='infinity' WHERE queue_id=item.id
                  AND ((own IS NULL AND expires<=statement_timestamp())
                    OR (owner_id=own AND client=conn AND (slot=0 OR channel=slot)));
                IF NOT FOUND THEN CONTINUE; END IF;
            END IF;
            IF item.policy IN (44,46) AND EXISTS
                (SELECT 1 FROM amqp.dynamic_links WHERE queue_id=item.id) THEN CONTINUE; END IF;
            IF item.policy IN (45,46) THEN
                UPDATE amqp.dispatch SET watch_empty=true WHERE queue_id=item.id
                    RETURNING ready=0 AND leased=0 INTO STRICT empty_now;
                IF NOT empty_now THEN CONTINUE; END IF;
            END IF;
            SELECT code INTO STRICT result FROM amqp.clear_queue(item.name,true,false,false);
            IF result<>0 THEN RAISE EXCEPTION 'dynamic queue cleanup failed'; END IF;
        END LOOP;
        RETURN 0;
    END
    $f$;

    -- A transaction can take the last delivery and publish another. Check
    -- its final state before deleting. Never wait backwards on topology locks.
    CREATE OR REPLACE FUNCTION amqp.dynamic_drained()
    RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE n text; result bigint;
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM amqp.dispatch WHERE queue_id=NEW.queue_id
            AND watch_empty AND ready=0 AND leased=0) THEN RETURN NULL; END IF;
        IF NEW.vhost<>amqp.active_vhost() THEN RAISE EXCEPTION 'dynamic vhost mismatch'; END IF;
        PERFORM id FROM amqp.vhosts WHERE id=NEW.vhost FOR UPDATE NOWAIT;
        SELECT name INTO STRICT n FROM amqp.queues WHERE id=NEW.queue_id FOR UPDATE NOWAIT;
        PERFORM id FROM amqp.exchanges WHERE id IN
            (SELECT source FROM amqp.bindings WHERE target_queue=NEW.queue_id) ORDER BY id FOR UPDATE NOWAIT;
        SELECT code INTO STRICT result FROM amqp.clear_queue(n,true,false,false);
        IF result<>0 THEN RAISE EXCEPTION 'drained queue cleanup failed'; END IF;
        RETURN NULL;
    END
    $f$;
    DROP TRIGGER IF EXISTS dynamic_drained ON amqp.dispatch;
    CREATE CONSTRAINT TRIGGER dynamic_drained AFTER UPDATE ON amqp.dispatch
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        WHEN (NEW.watch_empty AND NEW.ready=0 AND NEW.leased=0 AND (OLD.ready>0 OR OLD.leased>0))
        EXECUTE FUNCTION amqp.dynamic_drained();
    UPDATE amqp.schema_version SET version=46;
END
$lifetimes$;
