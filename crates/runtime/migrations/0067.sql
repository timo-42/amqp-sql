-- A durable receiver owns a configuration, never a permanent consumer lease.
DO $sources$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=67 THEN RETURN; END IF;
    CREATE TABLE IF NOT EXISTS amqp.durable_sources (
        vhost bigint NOT NULL, container bytea NOT NULL CHECK(octet_length(container) BETWEEN 1 AND 255),
        link_name bytea NOT NULL CHECK(octet_length(link_name) BETWEEN 1 AND 255),
        account bigint REFERENCES amqp.users ON DELETE CASCADE,
        queue_id bigint NOT NULL, config bytea NOT NULL CHECK(octet_length(config) BETWEEN 1 AND 336),
        owner_id bigint NOT NULL, token bigint NOT NULL, checkpoint bigint CHECK(checkpoint>=0),
        PRIMARY KEY(vhost,container,link_name), UNIQUE(owner_id,token),
        FOREIGN KEY(vhost,queue_id) REFERENCES amqp.queues(vhost,id) ON DELETE CASCADE
    );
    CREATE INDEX IF NOT EXISTS sources_queue ON amqp.durable_sources(queue_id);
    CREATE INDEX IF NOT EXISTS sources_account ON amqp.durable_sources(account);
    ALTER TABLE amqp.subscriptions ADD COLUMN IF NOT EXISTS persistent boolean NOT NULL DEFAULT false;
    ALTER TABLE amqp.retired ADD COLUMN IF NOT EXISTS source_token bigint,
        ADD COLUMN IF NOT EXISTS source_offset bigint CHECK(source_offset>=0);
    CREATE INDEX IF NOT EXISTS source_holes ON amqp.retired(owner_id,source_token,source_offset)
        WHERE source_token IS NOT NULL;

    CREATE OR REPLACE FUNCTION amqp.subscribe_durable(n text,own bigint,tok bigint,peer bigint,
        ch bigint,rank bigint,wanted bytea,topic boolean,mode text,requested bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); q bigint; saved amqp.durable_sources; result bigint; pos bigint;
    BEGIN
        PERFORM 1 FROM amqp.vhosts WHERE id=host FOR NO KEY UPDATE;
        SELECT id INTO q FROM amqp.queues WHERE vhost=host AND name=n AND durable AND NOT auto_delete
            AND exclusive_owner IS NULL FOR KEY SHARE;
        IF NOT FOUND THEN
            IF EXISTS(SELECT FROM amqp.queues WHERE vhost=host AND name=n) THEN RETURN 406; END IF;
            RETURN 404;
        END IF;
        SELECT * INTO saved FROM amqp.durable_sources WHERE vhost=host AND container=cid AND link_name=lname FOR UPDATE;
        IF FOUND THEN
            IF saved.account IS DISTINCT FROM nullif(uid,0) THEN RETURN 403; END IF;
            IF saved.queue_id<>q OR saved.config<>settings THEN RETURN 406; END IF;
            IF EXISTS(SELECT FROM amqp.subscriptions WHERE owner_id=saved.owner_id AND token=saved.token
                      AND expires>clock_timestamp() FOR UPDATE) THEN RETURN 405; END IF;
        ELSIF maximum<=0 OR (SELECT count(*) FROM (SELECT FROM amqp.durable_sources
              WHERE vhost=host LIMIT maximum) bounded)>=maximum THEN RETURN 506;
        END IF;
        result:=amqp.subscribe_at(n,own,tok,peer,ch,false,rank,false,wanted,topic,
            CASE WHEN saved.checkpoint IS NULL THEN mode ELSE 'offset' END,coalesce(saved.checkpoint,requested));
        IF result<>0 THEN RETURN result; END IF;
        UPDATE amqp.subscriptions SET persistent=true WHERE owner_id=own AND token=tok AND queue_id=q
            RETURNING stream_pos INTO STRICT pos;
        INSERT INTO amqp.durable_sources VALUES(host,cid,lname,nullif(uid,0),q,settings,own,tok,pos)
            ON CONFLICT(vhost,container,link_name) DO UPDATE SET owner_id=own,token=tok,checkpoint=pos;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.close_source(own bigint,peer bigint,ch bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        DELETE FROM amqp.durable_sources d USING amqp.subscriptions s
            WHERE s.owner_id=own AND s.client=peer AND s.channel=ch AND s.persistent
            AND s.expires>clock_timestamp() AND d.vhost=amqp.active_vhost()
            AND d.owner_id=own AND d.token=s.token;
        IF NOT FOUND THEN RAISE EXCEPTION 'lost source lease'; END IF;
        RETURN amqp.unsubscribe(own,NULL,peer,ch,maximum);
    END
    $f$;

    -- Cleanup unsubscribes before retiring tags. Neither cleanup nor expiry
    -- constitutes a disposition. A later settlement cannot skip an older hole.
    CREATE OR REPLACE FUNCTION amqp.checkpoint_source() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.durable_sources d SET checkpoint=coalesce((
            SELECT r.source_offset FROM amqp.retired r WHERE r.owner_id=OLD.owner_id
                AND r.source_token=OLD.source_token ORDER BY r.source_offset LIMIT 1
        ),s.stream_pos)
        FROM amqp.subscriptions s WHERE s.owner_id=OLD.owner_id AND s.token=OLD.source_token
            AND s.expires>clock_timestamp() AND d.owner_id=s.owner_id AND d.token=s.token
            AND d.vhost=amqp.active_vhost() AND d.checkpoint<=OLD.source_offset;
        RETURN NULL;
    END
    $f$;
    DROP TRIGGER IF EXISTS checkpoint_source ON amqp.retired;
    CREATE TRIGGER checkpoint_source AFTER DELETE ON amqp.retired FOR EACH ROW
        WHEN (OLD.source_token IS NOT NULL AND OLD.expires>statement_timestamp())
        EXECUTE FUNCTION amqp.checkpoint_source();

    CREATE OR REPLACE FUNCTION amqp.pull_at(qname text,stream_id bigint,own bigint,recv bigint,
        next_tag bigint,automatic boolean,capacity bigint,frame_limit bigint,issued bigint,tok bigint,default_ms bigint)
    RETURNS TABLE(code bigint,receiver bigint,again boolean,left_count bigint,exchange_name bytea,routing_key bytea,
        properties bytea,body bytea,ttl_left bigint,absolute_ms bigint,prior bigint,failed_count bigint,
        timeout_ms bigint,position_id bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE pos bigint; saved boolean; item amqp.messages%ROWTYPE;
    BEGIN
        IF stream_id IS NULL THEN
            RETURN QUERY SELECT p.*,-1::bigint FROM amqp.pull(qname,own,recv,next_tag,automatic,capacity,
                frame_limit,issued,tok,default_ms) p;
            RETURN;
        END IF;
        IF automatic OR tok IS NULL OR next_tag<=0 OR issued<0 OR default_ms NOT BETWEEN 1 AND 4294967295 THEN
            RAISE EXCEPTION 'invalid stream delivery';
        END IF;
        code:=0; receiver:=recv;
        SELECT stream_pos,persistent INTO STRICT pos,saved FROM amqp.subscriptions WHERE queue_id=stream_id AND owner_id=own
            AND token=tok AND stream_pos IS NOT NULL AND expires>clock_timestamp() FOR UPDATE;
        SELECT * INTO item FROM amqp.stream_record(stream_id,pos);
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        -- Reserve a field-table length and the broker-supplied offset.
        IF octet_length(item.properties)::bigint+octet_length(item.body)>capacity
           OR octet_length(item.properties)::bigint+49>frame_limit THEN
            RAISE EXCEPTION 'message exceeds negotiated limits';
        END IF;
        IF receiver=0 THEN receiver:=nextval('amqp.instance_id'); END IF;
        -- Only a credit and deadline are outstanding. A stream settlement
        -- has no right to mutate the log or pin the underlying partition.
        DELETE FROM amqp.retired r WHERE (r.receiver,r.tag) IN
            (SELECT t.receiver,t.tag FROM amqp.retired t WHERE t.expires<=statement_timestamp()
             ORDER BY t.expires LIMIT 8 FOR UPDATE SKIP LOCKED);
        INSERT INTO amqp.retired(owner_id,receiver,tag,issued_ns,expires,deadline_ns,source_token,source_offset)
            VALUES(own,receiver,next_tag,issued,clock_timestamp()+greatest(60000,default_ms+15000)*interval '1 millisecond',
                   issued+default_ms*1000000,CASE WHEN saved THEN tok END,CASE WHEN saved THEN item.stream_offset END);
        UPDATE amqp.subscriptions SET stream_pos=item.stream_offset+1 WHERE owner_id=own AND token=tok;
        position_id:=item.stream_offset; left_count:=0; again:=false; timeout_ms:=default_ms;
        exchange_name:=item.exchange_name; routing_key:=item.routing_key;
        properties:=item.properties; body:=item.body;
        RETURN NEXT;
    END
    $f$;
    UPDATE amqp.schema_version SET version=67;
END
$sources$;
