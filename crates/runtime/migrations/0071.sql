-- Level 2 stream sources retain positions, never message bodies or live claims.
DO $stream_windows$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=71 THEN RETURN; END IF;
    ALTER TABLE amqp.durable_sources ADD COLUMN IF NOT EXISTS pending bigint[] NOT NULL DEFAULT '{}'
        CHECK(cardinality(pending)<=8 AND (cardinality(pending)=0 OR
            (get_byte(config,0)=2 AND checkpoint IS NOT NULL AND array_ndims(pending)=1
             AND array_position(pending,NULL) IS NULL AND 0<=ALL(pending) AND checkpoint>ALL(pending))));

    CREATE OR REPLACE FUNCTION amqp.record_stream_claim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.durable_sources d
            SET pending=array_append(d.pending,NEW.source_offset),checkpoint=NEW.source_offset+1
            WHERE d.owner_id=NEW.owner_id AND d.token=NEW.source_token AND d.vhost=amqp.active_vhost()
            AND get_byte(d.config,0)=2 AND d.checkpoint<=NEW.source_offset;
        RETURN NULL;
    END
    $f$;
    DROP TRIGGER IF EXISTS record_stream_claim ON amqp.retired;
    CREATE TRIGGER record_stream_claim AFTER INSERT ON amqp.retired FOR EACH ROW
        WHEN (NEW.source_token IS NOT NULL) EXECUTE FUNCTION amqp.record_stream_claim();

    CREATE OR REPLACE FUNCTION amqp.checkpoint_source() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        -- Cleanup removes the subscription first. Expired and superseded
        -- registrations cannot retire entries owned by their successor.
        UPDATE amqp.durable_sources d SET
          pending=array_remove(d.pending,OLD.source_offset),
          checkpoint=CASE WHEN get_byte(d.config,0)=2 THEN d.checkpoint ELSE coalesce((
            SELECT r.source_offset FROM amqp.retired r WHERE r.owner_id=OLD.owner_id
                AND r.source_token=OLD.source_token ORDER BY r.source_offset LIMIT 1
          ),s.stream_pos) END
        FROM amqp.subscriptions s WHERE s.owner_id=OLD.owner_id AND s.token=OLD.source_token
            AND s.expires>clock_timestamp() AND d.owner_id=s.owner_id AND d.token=s.token
            AND d.vhost=amqp.active_vhost() AND (d.checkpoint<=OLD.source_offset OR OLD.source_offset=ANY(d.pending));
        RETURN NULL;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.resume_stream(n text,own bigint,tok bigint,peer bigint,
        ch bigint,rank bigint,wanted bytea,topic boolean,mode text,requested bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint,issued bigint,timeout_ms bigint)
    RETURNS TABLE(status bigint,recv bigint,offsets bytea)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; pos bigint; saved bigint[]; serial bigint:=0; low bigint; deadline timestamptz; age bigint;
    BEGIN
        recv:=0; offsets:='';
        IF get_byte(settings,0)<>2 OR issued<0 OR timeout_ms NOT BETWEEN 1 AND 4294967295 THEN
            RAISE EXCEPTION 'invalid stream recovery parameters';
        END IF;
        PERFORM 1 FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR NO KEY UPDATE;
        SELECT d.queue_id INTO q FROM amqp.dispatch d JOIN amqp.queues b ON b.id=d.queue_id
          WHERE b.vhost=amqp.active_vhost() AND b.name=n AND d.stream_next IS NOT NULL FOR KEY SHARE OF b;
        IF NOT FOUND THEN
            status:=CASE WHEN EXISTS (SELECT FROM amqp.queues WHERE vhost=amqp.active_vhost() AND name=n)
                         THEN 406 ELSE 404 END;
            RETURN NEXT; RETURN;
        END IF;
        status:=amqp.subscribe_durable(n,own,tok,peer,ch,rank,wanted,topic,mode,requested,cid,lname,uid,settings,maximum);
        IF status<>0 THEN RETURN NEXT; RETURN; END IF;
        SELECT stream_next-ready,head_expires,message_ttl INTO STRICT low,deadline,age FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF deadline<=clock_timestamp() THEN
            low:=low+amqp.expire_ready(q);
        END IF;
        SELECT pending INTO STRICT saved FROM amqp.durable_sources WHERE owner_id=own AND token=tok AND queue_id=q;
        FOREACH pos IN ARRAY saved LOOP
            IF pos<low OR NOT EXISTS (
                SELECT 1 FROM amqp.messages m WHERE m.queue_id=q AND m.stream_offset=pos
                  AND (age IS NULL OR m.appended_at+age*interval '1 millisecond'>clock_timestamp())
            ) THEN
                UPDATE amqp.durable_sources SET pending=array_remove(pending,pos) WHERE owner_id=own AND token=tok;
                CONTINUE;
            END IF;
            IF recv=0 THEN recv:=nextval('amqp.instance_id'); END IF;
            serial:=serial+1;
            INSERT INTO amqp.retired(owner_id,receiver,tag,issued_ns,expires,deadline_ns,source_token,source_offset)
              VALUES(own,recv,serial,issued,clock_timestamp()+greatest(60000,timeout_ms+15000)*interval '1 millisecond',
                     issued+timeout_ms*1000000,tok,pos);
            offsets:=offsets||int8send(pos);
        END LOOP;
        RETURN NEXT;
    END
    $f$;
    UPDATE amqp.schema_version SET version=71;
END
$stream_windows$;
