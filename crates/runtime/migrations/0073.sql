-- An interrupted local transaction cannot carry receiver outcomes across leases.
DO $stream_recovery$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=73 THEN RETURN; END IF;
    ALTER TABLE amqp.durable_sources ADD COLUMN IF NOT EXISTS provisional bigint
        CHECK (provisional IS NULL OR (get_byte(config,0)=2 AND checkpoint IS NOT NULL
            AND provisional>=0 AND provisional<checkpoint));

    -- The ordinary pull has already recorded the offset in this transaction.
    CREATE OR REPLACE FUNCTION amqp.acquire_stream(own bigint,tok bigint,pos bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.durable_sources SET provisional=coalesce(provisional,pos)
          WHERE owner_id=own AND token=tok AND vhost=amqp.active_vhost()
          AND checkpoint=pos+1 AND pos=ANY(pending);
        IF NOT FOUND THEN RAISE EXCEPTION 'missing stream acquisition'; END IF;
        RETURN pos;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.commit_stream(own bigint,tok bigint,pos bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.durable_sources d SET provisional=NULL
          FROM amqp.subscriptions s WHERE s.owner_id=own AND s.token=tok AND s.expires>clock_timestamp()
          AND d.owner_id=own AND d.token=tok AND d.queue_id=s.queue_id AND d.vhost=amqp.active_vhost()
          AND d.provisional=pos;
        IF NOT FOUND THEN RAISE EXCEPTION 'lost stream acquisition'; END IF;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.rewind_acquisition() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE floor_pos bigint;
    BEGIN
        IF (NEW.owner_id,NEW.token)<>(OLD.owner_id,OLD.token) THEN
            -- subscribe_durable has checked identity and installed the replacement
            -- subscription. Rewind it before resume_stream rebuilds any live claims.
            SELECT stream_next-ready INTO STRICT floor_pos FROM amqp.dispatch
              WHERE queue_id=NEW.queue_id AND stream_next IS NOT NULL FOR UPDATE;
            NEW.checkpoint:=greatest(floor_pos,OLD.provisional);
            NEW.pending:=ARRAY(SELECT p FROM unnest(OLD.pending) p
                WHERE p>=floor_pos AND p<OLD.provisional ORDER BY p);
            UPDATE amqp.subscriptions SET stream_pos=NEW.checkpoint
              WHERE owner_id=NEW.owner_id AND token=NEW.token AND queue_id=NEW.queue_id AND persistent;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing replacement subscription'; END IF;
        END IF;
        -- Live rollback already rewound both cursors in abort_stream.
        NEW.provisional:=NULL;
        RETURN NEW;
    END
    $f$;
    DROP TRIGGER IF EXISTS rewind_acquisition ON amqp.durable_sources;
    CREATE TRIGGER rewind_acquisition BEFORE UPDATE OF owner_id,token,checkpoint ON amqp.durable_sources
        FOR EACH ROW WHEN (OLD.provisional IS NOT NULL AND
            ((NEW.owner_id,NEW.token)<>(OLD.owner_id,OLD.token) OR NEW.checkpoint<=OLD.provisional))
        EXECUTE FUNCTION amqp.rewind_acquisition();
    UPDATE amqp.schema_version SET version=73;
END
$stream_recovery$;
