DO $direct$
DECLARE segment record;
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=21 THEN RETURN; END IF;
    -- The volatile address is a capability tied to one consumer generation.
    CREATE UNLOGGED TABLE amqp.reply_slots (
        owner_id bigint NOT NULL, token bigint NOT NULL, client bigint NOT NULL, channel bigint NOT NULL,
        address text COLLATE "C" UNIQUE NOT NULL DEFAULT 'amq.rabbitmq.reply-to.'||gen_random_uuid()::text,
        expires timestamptz NOT NULL DEFAULT clock_timestamp()+interval '60 seconds',
        pending bigint, until_time timestamptz,
        PRIMARY KEY(owner_id,token), UNIQUE(owner_id,client,channel)
    );
    CREATE INDEX reply_expiry ON amqp.reply_slots(expires);
    -- Keep large values out of the mutable registration rows. No reply
    -- participates in durable queue cursors, recovery or partition pins.
    CREATE TABLE amqp.reply_log (
        seq bigint PRIMARY KEY, properties bytea NOT NULL, body bytea NOT NULL
    ) PARTITION BY RANGE(seq);
    ALTER TABLE amqp.reply_log ALTER COLUMN body SET STORAGE EXTERNAL;
    CREATE FUNCTION amqp.reply_segment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF TG_OP='DELETE' THEN
            EXECUTE format('DROP TABLE IF EXISTS amqp.replies_%s',OLD.first_seq);
        ELSE
            EXECUTE format('CREATE UNLOGGED TABLE amqp.replies_%s PARTITION OF amqp.reply_log FOR VALUES FROM (%s) TO (%s)',
                           NEW.first_seq,NEW.first_seq,NEW.end_seq);
        END IF;
        RETURN NULL;
    END
    $fn$;
    -- Only current and preallocated ranges can receive a new sequence.
    FOR segment IN SELECT first_seq,end_seq FROM amqp.segments
        WHERE end_seq>(SELECT last_value FROM amqp.message_seq) ORDER BY first_seq
    LOOP
        EXECUTE format('CREATE UNLOGGED TABLE amqp.replies_%s PARTITION OF amqp.reply_log FOR VALUES FROM (%s) TO (%s)',
                       segment.first_seq,segment.first_seq,segment.end_seq);
    END LOOP;
    CREATE TRIGGER reply_segment AFTER INSERT OR DELETE ON amqp.segments
        FOR EACH ROW EXECUTE FUNCTION amqp.reply_segment();

    ALTER FUNCTION amqp.unsubscribe RENAME TO unsubscribe_queue;
    CREATE FUNCTION amqp.unsubscribe(p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN RAISE EXCEPTION 'invalid consumer limit'; END IF;
        IF p_owner IS NULL THEN
            DELETE FROM amqp.reply_slots WHERE (owner_id,token) IN (
                SELECT owner_id,token FROM amqp.reply_slots WHERE expires<=statement_timestamp()
                ORDER BY expires LIMIT maximum FOR UPDATE SKIP LOCKED);
        ELSIF p_token IS NOT NULL THEN
            DELETE FROM amqp.reply_slots WHERE owner_id=p_owner AND token=p_token;
            IF FOUND THEN RETURN 0; END IF;
        ELSE
            DELETE FROM amqp.reply_slots WHERE owner_id=p_owner AND client=p_client
                AND (p_channel=0 OR channel=p_channel);
        END IF;
        RETURN amqp.unsubscribe_queue(p_owner,p_token,p_client,p_channel,maximum);
    END
    $fn$;

    CREATE FUNCTION amqp.offer_replies(names text[],props bytea,payload bytea,ttl bigint,absolute_ms bigint)
    RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE dest text; item bigint; routed boolean:=false; instant timestamptz:=clock_timestamp();
    BEGIN
        IF cardinality(names)>17 THEN RAISE EXCEPTION 'too many reply destinations'; END IF;
        FOR dest IN SELECT DISTINCT k FROM unnest(names) k WHERE starts_with(k,'amq.rabbitmq.reply-to.') ORDER BY k
        LOOP
            routed:=true;
            IF ttl=0 OR (absolute_ms>=0 AND absolute_ms<=extract(epoch FROM instant)*1000) THEN CONTINUE; END IF;
            -- Do not wait on a busy requester or overwrite an in-flight reply.
            PERFORM 1 FROM amqp.reply_slots WHERE address=dest AND expires>instant
                AND (pending IS NULL OR until_time<=instant) FOR UPDATE SKIP LOCKED;
            IF NOT FOUND THEN CONTINUE; END IF;
            item:=nextval('amqp.message_seq');
            INSERT INTO amqp.reply_log VALUES(item,props,payload);
            UPDATE amqp.reply_slots SET pending=item,until_time=least(
                instant+interval '2 seconds',
                instant+least(nullif(ttl,-1),2000)*interval '1 millisecond',
                CASE WHEN absolute_ms>=0 AND absolute_ms<extract(epoch FROM instant)*1000+2000
                     THEN to_timestamp(absolute_ms/1000.0) END)
                WHERE address=dest;
        END LOOP;
        RETURN routed;
    END
    $fn$;

    CREATE FUNCTION amqp.take_reply(p_owner bigint,p_token bigint,capacity bigint,frame_limit bigint)
    RETURNS TABLE(code bigint,destination bytea,props bytea,payload bytea)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE s amqp.reply_slots; instant timestamptz:=clock_timestamp();
    BEGIN
        code:=0;
        SELECT * INTO s FROM amqp.reply_slots WHERE owner_id=p_owner AND token=p_token;
        IF NOT FOUND OR s.expires<=instant THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF s.pending IS NOT NULL THEN
            UPDATE amqp.reply_slots SET pending=NULL,until_time=NULL,expires=instant+interval '60 seconds'
                WHERE owner_id=p_owner AND token=p_token AND pending=s.pending AND expires>instant;
            IF FOUND AND s.until_time>instant THEN
                SELECT properties,body INTO props,payload FROM amqp.reply_log
                    WHERE seq=s.pending AND octet_length(properties)::bigint+20<=frame_limit
                    AND octet_length(properties)::bigint+octet_length(body)<=capacity;
                IF FOUND THEN destination:=convert_to(s.address,'UTF8'); END IF;
            END IF;
        ELSIF s.expires<=instant+interval '30 seconds' THEN
            UPDATE amqp.reply_slots SET expires=instant+interval '60 seconds'
                WHERE owner_id=p_owner AND token=p_token AND expires>instant;
        END IF;
        RETURN NEXT;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=21;
END
$direct$;
