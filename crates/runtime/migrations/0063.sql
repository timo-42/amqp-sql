DO $stream_policy$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=63 THEN RETURN; END IF;
    CREATE TABLE IF NOT EXISTS amqp.stream_policies (
        vhost bigint NOT NULL REFERENCES amqp.vhosts ON DELETE CASCADE,
        is_operator boolean NOT NULL,
        name text COLLATE "C" NOT NULL CHECK(octet_length(name) BETWEEN 1 AND 255),
        pattern text NOT NULL CHECK(octet_length(pattern) BETWEEN 1 AND 255),
        program bytea NOT NULL CHECK(amqp.valid_policy(program)),
        priority bigint NOT NULL CHECK(priority BETWEEN -2147483648 AND 2147483647),
        max_bytes bigint CHECK(max_bytes>=0),
        max_age_ms bigint CHECK(NOT is_operator AND max_age_ms BETWEEN 1000 AND 9007199254740991
            AND max_age_ms%1000=0 OR max_age_ms IS NULL),
        CHECK(max_bytes IS NOT NULL OR max_age_ms IS NOT NULL),
        PRIMARY KEY(vhost,is_operator,name)
    );

    -- Stream deadlines follow current retention even for previously appended records.
    -- trim_ready runs first, so the offset here already reflects any byte eviction.
    CREATE OR REPLACE FUNCTION amqp.update_stream_expiry() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        NEW.has_expiry:=NEW.ready>0 AND NEW.message_ttl IS NOT NULL;
        IF NOT NEW.has_expiry THEN
            NEW.head_expires:=NULL;
        ELSIF OLD.head_expires IS NULL OR NEW.cursor_seq<>OLD.cursor_seq
            OR NEW.message_ttl IS DISTINCT FROM OLD.message_ttl THEN
            SELECT m.appended_at+NEW.message_ttl*interval '1 millisecond'
            INTO STRICT NEW.head_expires FROM amqp.messages m
            WHERE m.queue_id=NEW.queue_id AND m.stream_offset=NEW.stream_next-NEW.ready;
        END IF;
        RETURN NEW;
    END
    $f$;
    CREATE OR REPLACE TRIGGER update_head_expiry BEFORE UPDATE OF ready ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.has_expiry AND NEW.stream_next IS NULL)
        EXECUTE FUNCTION amqp.update_head_expiry();
    CREATE OR REPLACE TRIGGER update_stream_expiry BEFORE UPDATE OF ready,message_ttl,ready_bytes ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.stream_next IS NOT NULL) EXECUTE FUNCTION amqp.update_stream_expiry();

    CREATE OR REPLACE FUNCTION amqp.apply_stream_policy(host bigint,q bigint,subject text,args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE normal amqp.stream_policies; op amqp.stream_policies; key bytea:=convert_to(subject,'UTF8');
        cap bigint; age bigint; d amqp.dispatch;
    BEGIN
        SELECT * INTO normal FROM amqp.stream_policies WHERE vhost=host AND NOT is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        SELECT * INTO op FROM amqp.stream_policies WHERE vhost=host AND is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        cap:=least(op.max_bytes,coalesce(normal.max_bytes,
            nullif(('x'||encode(substr(args,2,8),'hex'))::bit(64)::bigint,-1)));
        age:=coalesce(normal.max_age_ms,nullif(('x'||encode(substr(args,10,8),'hex'))::bit(64)::bigint,-1));
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q AND vhost=host
            AND stream_next IS NOT NULL FOR UPDATE;
        IF d.max_bytes IS NOT DISTINCT FROM cap AND d.message_ttl IS NOT DISTINCT FROM age THEN RETURN; END IF;
        -- Never extend the life of a prefix already due when the change takes effect.
        IF d.head_expires<=clock_timestamp() AND (age IS NULL OR age>d.message_ttl) THEN
            FOR batch IN 1..4 LOOP
                EXIT WHEN amqp.expire_ready(q)<64;
            END LOOP;
            IF EXISTS(SELECT FROM amqp.dispatch WHERE queue_id=q AND head_expires<=clock_timestamp()) THEN
                RAISE EXCEPTION 'stream expiry budget exhausted' USING ERRCODE='AQ506';
            END IF;
        END IF;
        UPDATE amqp.dispatch SET max_bytes=cap,message_ttl=age,ready=ready WHERE queue_id=q;
        IF EXISTS(SELECT FROM amqp.dispatch WHERE queue_id=q AND head_expires<=clock_timestamp()) THEN
            PERFORM amqp.expire_ready(q);
        END IF;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.change_stream_policy(h text,op boolean,policy text,
        pat text DEFAULT NULL,dfa bytea DEFAULT NULL,rank bigint DEFAULT NULL,
        bytes bigint DEFAULT NULL,age_ms bigint DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint; item record;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF (SELECT queue_count FROM amqp.vhosts WHERE id=host)>4096 THEN
            RAISE EXCEPTION 'policy update queue limit';
        END IF;
        IF pat IS NULL THEN
            DELETE FROM amqp.stream_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown policy'; END IF;
        ELSE
            INSERT INTO amqp.stream_policies VALUES(host,op,policy,pat,dfa,rank,bytes,age_ms)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,max_bytes=bytes,max_age_ms=age_ms;
            IF (SELECT count(*) FROM amqp.stream_policies WHERE vhost=host)>64 THEN
                RAISE EXCEPTION 'policy limit';
            END IF;
        END IF;
        FOR item IN SELECT id,name,arguments FROM amqp.queues WHERE vhost=host
            AND octet_length(arguments)=17 ORDER BY id LIMIT 4096 LOOP
            PERFORM amqp.apply_stream_policy(host,item.id,item.name,item.arguments);
        END LOOP;
    END
    $f$;

CREATE OR REPLACE FUNCTION amqp.expire_ready(q bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE d amqp.dispatch%ROWTYPE; removed bigint:=0; chosen bigint; level bigint;
            returned boolean; deadline timestamptz; body_size bigint; stored_size bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF d.handoff_until>clock_timestamp() THEN RETURN 0; END IF;
        FOR step IN 1..64 LOOP
            EXIT WHEN d.ready=0;
            IF d.quorum THEN
                SELECT * INTO chosen,returned,level,deadline FROM amqp.quorum_deadline(d);
                EXIT WHEN NOT FOUND OR deadline>clock_timestamp();
            ELSIF d.priority_heads IS NOT NULL THEN
                SELECT * INTO STRICT chosen,returned,level FROM amqp.priority_head(d);
            ELSE
                SELECT seq INTO chosen FROM amqp.outstanding
                    WHERE queue_id=q AND delivery IS NULL ORDER BY seq LIMIT 1;
                returned:=FOUND;
                IF NOT returned THEN
                    SELECT seq INTO STRICT chosen FROM amqp.messages
                        WHERE queue_id=q AND seq>d.cursor_seq ORDER BY seq LIMIT 1;
                END IF;
            END IF;
            SELECT CASE WHEN d.stream_next IS NOT NULL THEN appended_at+d.message_ttl*interval '1 millisecond'
                        ELSE expires_at END,octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT deadline,body_size,stored_size FROM amqp.messages WHERE queue_id=q AND seq=chosen;
            EXIT WHEN deadline IS NULL OR deadline>clock_timestamp();
            IF returned THEN
                DELETE FROM amqp.outstanding WHERE queue_id=q AND seq=chosen;
            ELSIF d.priority_heads IS NOT NULL THEN
                d.priority_heads:=amqp.advance_priority(d,chosen,level);
            ELSE
                d.cursor_seq:=chosen;
            END IF;
            IF d.has_dlx THEN PERFORM amqp.stage_letter(q,chosen,'expired'); END IF;
            d.ready:=d.ready-1;
            d.ready_bytes:=d.ready_bytes-body_size;
            d.live_bytes:=d.live_bytes-stored_size;
            removed:=removed+1;
        END LOOP;
        IF removed>0 THEN
            UPDATE amqp.dispatch SET priority_heads=d.priority_heads,cursor_seq=d.cursor_seq,ready=d.ready,
                ready_bytes=d.ready_bytes,live_bytes=d.live_bytes WHERE queue_id=q;
        END IF;
        RETURN removed;
    END
    $function$;
    CREATE OR REPLACE FUNCTION amqp.stream_record(q bigint,pos bigint)
    RETURNS SETOF amqp.messages LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE lo bigint; hi bigint; deadline timestamptz; age bigint;
    BEGIN
        IF pos IS NULL OR pos<0 THEN RAISE EXCEPTION 'invalid reader offset'; END IF;
        SELECT stream_next-ready,stream_next,head_expires,message_ttl INTO STRICT lo,hi,deadline,age FROM amqp.dispatch
            WHERE queue_id=q AND vhost=amqp.active_vhost() AND stream_next IS NOT NULL FOR UPDATE;
        IF deadline<=clock_timestamp() THEN
            lo:=lo+amqp.expire_ready(q);
        END IF;
        IF greatest(lo,pos)>=hi THEN RETURN; END IF;
        RETURN QUERY SELECT m.* FROM amqp.messages m WHERE m.queue_id=q AND m.stream_offset=greatest(lo,pos)
            AND (age IS NULL OR m.appended_at+age*interval '1 millisecond'>clock_timestamp()) LIMIT 1;
    END
    $f$;
    CREATE OR REPLACE FUNCTION amqp.open_stream(n text, capacity bigint, leases bigint, maximum bigint,
        bytes bigint, age_ms bigint, meta bytea)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint; args bytea;
    BEGIN
        IF n IS NULL OR n='' OR n LIKE 'amq.%' OR bytes IS NULL OR bytes < -1
           OR age_ms IS NULL OR (age_ms<>-1 AND age_ms NOT BETWEEN 1 AND 9007199254740991)
           OR meta IS NULL OR octet_length(meta)>256 THEN RAISE EXCEPTION 'invalid stream'; END IF;
        PERFORM amqp.queue_access(n,0,0,'declare');
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
        IF NOT EXISTS (SELECT FROM amqp.queues WHERE vhost=host AND name=n)
            AND EXISTS (SELECT FROM amqp.vhosts WHERE id=host AND queue_count>=least(maximum,max_queues)) THEN
            RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
        END IF;
        -- A 17 byte declaration cannot alias classic or quorum arguments.
        args:='S'::bytea||int8send(bytes)||int8send(age_ms);
        qname:=n;
        qid:=amqp.declare_queue(host,n,true,false,args,capacity,leases);
        UPDATE amqp.dispatch SET stream_next=0,max_bytes=nullif(bytes,-1),
            ready_bytes=0,message_ttl=nullif(age_ms,-1)
            WHERE queue_id=qid AND stream_next IS NULL;
        IF FOUND THEN
            UPDATE amqp.queues SET metadata=meta WHERE id=qid;
            PERFORM amqp.apply_stream_policy(host,qid,n,args);
        ELSIF (SELECT metadata FROM amqp.queues WHERE id=qid) IS DISTINCT FROM meta THEN
            RAISE EXCEPTION 'stream declaration mismatch';
        END IF;
        IF EXISTS(SELECT FROM amqp.dispatch WHERE queue_id=qid AND head_expires<=clock_timestamp()) THEN
            PERFORM amqp.expire_ready(qid);
        END IF;
        SELECT ready INTO STRICT ready_count FROM amqp.dispatch WHERE queue_id=qid;
        SELECT count(*) INTO consumers FROM amqp.subscriptions WHERE queue_id=qid AND expires>statement_timestamp();
        RETURN NEXT;
    END
    $f$;
    UPDATE amqp.schema_version SET version=63;
END
$stream_policy$;
