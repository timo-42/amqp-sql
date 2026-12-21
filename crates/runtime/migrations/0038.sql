DO $byte_policy$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=38 THEN RETURN; END IF;
    ALTER TABLE amqp.queue_policies
        ADD COLUMN IF NOT EXISTS max_bytes bigint CHECK(max_bytes>=0),
        DROP CONSTRAINT queue_policies_check,
        ADD CONSTRAINT queue_policies_check CHECK(max_length IS NOT NULL OR reject_publish IS NOT NULL
            OR expires_ms IS NOT NULL OR consumer_ms IS NOT NULL OR max_bytes IS NOT NULL);

    -- New queues track body bytes from birth. Leave legacy counters unknown
    -- until the queue drains or a policy needs their exact value.
    ALTER TABLE amqp.dispatch ALTER COLUMN ready_bytes SET DEFAULT 0,
        DROP CONSTRAINT byte_tracking,
        ADD CONSTRAINT byte_tracking CHECK (max_bytes IS NULL OR ready_bytes IS NOT NULL);

    -- Pre-schema-10 claims have a zero placeholder instead of a cached size.
    CREATE OR REPLACE FUNCTION amqp.record_return() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF NEW.priority IS NULL THEN
            SELECT octet_length(body) INTO STRICT NEW.body_bytes FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=NEW.seq;
        ELSIF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=NEW.queue_id AND quorum) THEN
            NEW.return_order:=nextval('amqp.return_order');
        END IF;
        RETURN NEW;
    END
    $fn$;
    CREATE OR REPLACE TRIGGER record_return BEFORE UPDATE OF delivery ON amqp.outstanding
        FOR EACH ROW WHEN (OLD.delivery IS NOT NULL AND NEW.delivery IS NULL
            AND (NEW.priority IS NOT NULL OR NEW.body_bytes=0))
        EXECUTE FUNCTION amqp.record_return();

    -- Called with dispatch locked. Count returned rows independently of
    -- unread heads, including priorities outside the current delivery cycle.
    CREATE OR REPLACE FUNCTION amqp.initial_ready_bytes(d amqp.dispatch) RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE seen bigint; total bigint; n bigint; bytes bigint; head bigint;
    BEGIN
        IF d.ready=0 THEN RETURN 0; END IF;
        IF d.ready>65536 THEN
            RAISE EXCEPTION 'ready byte initialization budget exceeded' USING ERRCODE='AQ506';
        END IF;
        SELECT count(*),coalesce(sum(size),0) INTO seen,total FROM (
            SELECT octet_length(m.body) AS size
            FROM amqp.outstanding o JOIN amqp.messages m ON m.queue_id=o.queue_id AND m.seq=o.seq
            WHERE o.queue_id=d.queue_id AND o.delivery IS NULL LIMIT d.ready+1
        ) returned;
        IF d.priority_heads IS NULL THEN
            SELECT count(*),coalesce(sum(size),0) INTO n,bytes FROM (
                SELECT octet_length(m.body) AS size FROM amqp.messages m
                WHERE m.queue_id=d.queue_id AND m.seq>d.cursor_seq
                ORDER BY m.seq LIMIT d.ready-seen+1
            ) unread;
            seen:=seen+n;
            total:=total+bytes;
        ELSE
            FOR i IN 1..cardinality(d.priority_heads) LOOP
                head:=d.priority_heads[i];
                CONTINUE WHEN head IS NULL;
                SELECT count(*),coalesce(sum(size),0) INTO n,bytes FROM (
                    SELECT octet_length(m.body) AS size FROM amqp.messages m
                    WHERE m.queue_id=d.queue_id AND m.priority=i-1 AND m.seq>=head
                    ORDER BY m.seq LIMIT d.ready-seen+1
                ) unread;
                seen:=seen+n;
                total:=total+bytes;
            END LOOP;
        END IF;
        IF seen<>d.ready OR total>d.live_bytes THEN RAISE EXCEPTION 'invalid ready byte accounting'; END IF;
        RETURN total;
    END
    $fn$;

    DROP FUNCTION IF EXISTS amqp.change_queue_policy(text,boolean,text,text,bytea,bigint,bigint,boolean,bigint,bigint);
    CREATE OR REPLACE FUNCTION amqp.apply_queue_policy(host bigint, q bigint, subject text, args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE normal amqp.queue_policies; op amqp.queue_policies;
            old_idle bigint; old_timeout bigint; idle bigint; timeout bigint;
            byte_cap bigint; cap bigint; mode int; reject boolean; forward boolean; key bytea:=convert_to(subject,'UTF8');
    BEGIN
        SELECT * INTO normal FROM amqp.queue_policies WHERE vhost=host AND NOT is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        SELECT * INTO op FROM amqp.queue_policies WHERE vhost=host AND is_operator
            AND amqp.policy_matches(program,key) ORDER BY priority DESC,name LIMIT 1;
        -- The declaration is immutable. Its first three int8 fields are
        -- length, bytes and overflow. Shorter suffix-only forms omit all three.
        IF octet_length(args)>=24 THEN
            cap:=nullif(('x'||encode(substr(args,1,8),'hex'))::bit(64)::bigint,-1);
            byte_cap:=nullif(('x'||encode(substr(args,9,8),'hex'))::bit(64)::bigint,-1);
            mode:=nullif(('x'||encode(substr(args,17,8),'hex'))::bit(64)::bigint,-1);
            IF cap<0 OR byte_cap<0 OR mode NOT BETWEEN 0 AND 2 THEN RAISE EXCEPTION 'invalid declaration'; END IF;
        END IF;
        -- A fifth int8 is the declared x-expires. The suffix fields
        -- after the int8 prefix occupy at most seven bytes.
        IF octet_length(args)>=40 THEN
            idle:=('x'||encode(substr(args,33,8),'hex'))::bit(64)::bigint;
            IF idle NOT BETWEEN 1 AND 9007199254740991 THEN RAISE EXCEPTION 'invalid expiry'; END IF;
        END IF;
        idle:=least(idle,normal.expires_ms,op.expires_ms);
        timeout:=least(normal.consumer_ms,op.consumer_ms);
        -- Serialize with registration before consulting subscriptions.
        -- A running deadline retains the time already spent idle.
        SELECT idle_ms,policy_timeout INTO STRICT old_idle,old_timeout FROM amqp.queues
            WHERE id=q AND vhost=host FOR NO KEY UPDATE;
        IF old_idle IS DISTINCT FROM idle OR old_timeout IS DISTINCT FROM timeout THEN
            UPDATE amqp.queues SET policy_timeout=timeout,idle_ms=idle,
                idle_until=CASE
                    WHEN old_idle IS NOT DISTINCT FROM idle THEN idle_until
                    WHEN idle IS NULL THEN NULL
                    WHEN idle_until IS NOT NULL THEN idle_until+(idle-old_idle)*interval '1 millisecond'
                    WHEN NOT EXISTS(SELECT FROM amqp.subscriptions WHERE queue_id=q)
                        THEN clock_timestamp()+idle*interval '1 millisecond'
                END
            WHERE id=q;
        END IF;
        cap:=least(cap,normal.max_length,op.max_length);
        byte_cap:=least(byte_cap,normal.max_bytes,op.max_bytes);
        reject:=coalesce(op.reject_publish,mode>0,normal.reject_publish,false);
        forward:=op.reject_publish IS NULL AND coalesce(mode=2,false);
        UPDATE amqp.dispatch SET max_length=cap,max_bytes=byte_cap,
            reject_publish=reject,reject_dlx=forward,ready=ready
        WHERE queue_id=q AND (max_length IS DISTINCT FROM cap OR max_bytes IS DISTINCT FROM byte_cap
                              OR reject_publish<>reject
                              OR reject_dlx<>forward);
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.change_queue_policy(h text, op boolean, policy text,
        pat text DEFAULT NULL, dfa bytea DEFAULT NULL, rank bigint DEFAULT NULL,
        cap bigint DEFAULT NULL, reject boolean DEFAULT NULL,
        expiry bigint DEFAULT NULL, consumer bigint DEFAULT NULL, body_cap bigint DEFAULT NULL)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        IF pat IS NULL THEN
            DELETE FROM amqp.queue_policies WHERE vhost=host AND is_operator=op AND name=policy;
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown policy'; END IF;
        ELSE
            INSERT INTO amqp.queue_policies (vhost,is_operator,name,pattern,program,priority,max_length,
                reject_publish,expires_ms,consumer_ms,max_bytes)
                VALUES(host,op,policy,pat,dfa,rank,cap,reject,expiry,consumer,body_cap)
            ON CONFLICT(vhost,is_operator,name) DO UPDATE SET pattern=pat,program=dfa,
                priority=rank,max_length=cap,reject_publish=reject,expires_ms=expiry,consumer_ms=consumer,max_bytes=body_cap;
            IF (SELECT count(*) FROM amqp.queue_policies WHERE vhost=host)>64 THEN
                RAISE EXCEPTION 'policy limit';
            END IF;
        END IF;
        FOR item IN SELECT id,name,arguments FROM amqp.queues WHERE vhost=host ORDER BY id LIMIT 4097 LOOP
            PERFORM amqp.apply_queue_policy(host,item.id,item.name,item.arguments);
        END LOOP;
        IF (SELECT queue_count FROM amqp.vhosts WHERE id=host)>4096 THEN
            RAISE EXCEPTION 'policy update queue limit';
        END IF;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.trim_ready() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE chosen bigint; returned boolean; level bigint; body_size bigint; stored_size bigint;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.ready_bytes:=0;
            RETURN NEW;
        END IF;
        -- BEFORE UPDATE holds the row lock, so the unread set cannot
        -- move between initialization and the first enforcement.
        IF NEW.max_bytes IS NOT NULL AND NEW.ready_bytes IS NULL THEN
            NEW.ready_bytes:=amqp.initial_ready_bytes(OLD);
        END IF;
        -- A policy change can require trimming even when ready did not increase.
        IF NEW.reject_publish OR (NEW.ready<=OLD.ready
            AND NEW.max_length IS NOT DISTINCT FROM OLD.max_length
            AND NEW.max_bytes IS NOT DISTINCT FROM OLD.max_bytes
            AND NEW.reject_publish=OLD.reject_publish) THEN RETURN NEW; END IF;
        -- Bound synchronous eviction even for a long prefix of empty bodies.
        -- Lease recovery may restore a full configured delivery window.
        -- Its returned prefix can be larger than the normal append budget.
        FOR step IN 1..CASE WHEN NEW.leased<OLD.leased THEN greatest(256,OLD.max_leased)
                            ELSE 256 END LOOP
            IF (NEW.max_length IS NULL OR NEW.ready<=NEW.max_length)
               AND (NEW.max_bytes IS NULL OR NEW.ready_bytes<=NEW.max_bytes) THEN
                RETURN NEW;
            END IF;
            IF NEW.priority_heads IS NOT NULL THEN
                SELECT * INTO STRICT chosen,returned,level FROM amqp.priority_head(NEW);
                IF NOT returned THEN
                    NEW.priority_heads:=amqp.advance_priority(NEW,chosen,level);
                END IF;
            ELSE
                SELECT seq INTO chosen FROM amqp.outstanding
                    WHERE queue_id=NEW.queue_id AND delivery IS NULL ORDER BY seq LIMIT 1;
                returned:=FOUND;
                IF NOT returned THEN
                    SELECT seq INTO STRICT chosen FROM amqp.messages
                        WHERE queue_id=NEW.queue_id AND seq>NEW.cursor_seq ORDER BY seq LIMIT 1;
                    NEW.cursor_seq:=chosen;
                END IF;
            END IF;
            IF returned THEN
                DELETE FROM amqp.outstanding WHERE queue_id=NEW.queue_id AND seq=chosen;
            END IF;
            SELECT octet_length(body),octet_length(body)::bigint+octet_length(properties)
                INTO STRICT body_size,stored_size FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=chosen;
            IF NEW.has_dlx THEN PERFORM amqp.stage_letter(NEW.queue_id,chosen,'maxlen'); END IF;
            NEW.ready:=NEW.ready-1;
            NEW.ready_bytes:=NEW.ready_bytes-body_size;
            NEW.live_bytes:=NEW.live_bytes-stored_size;
        END LOOP;
        IF NEW.ready>NEW.max_length OR NEW.ready_bytes>NEW.max_bytes THEN
            RAISE EXCEPTION 'queue eviction budget exhausted' USING ERRCODE='AQ506';
        END IF;
        RETURN NEW;
    END
    $fn$;

    CREATE OR REPLACE TRIGGER trim_ready BEFORE UPDATE OF ready,ready_bytes ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.max_length IS NOT NULL OR NEW.max_bytes IS NOT NULL
            OR (NEW.ready=0 AND NEW.ready_bytes IS DISTINCT FROM 0))
        EXECUTE FUNCTION amqp.trim_ready();

    UPDATE amqp.schema_version SET version=38;
END
$byte_policy$;
