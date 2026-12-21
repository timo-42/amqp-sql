DO $streams$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=62 THEN RETURN; END IF;
    -- The log position belongs to the queue. The shared partition sequence
    -- can have gaps from rollback or interleaved writes to other queues.
    ALTER TABLE amqp.dispatch ADD COLUMN IF NOT EXISTS stream_next bigint
        CHECK (stream_next IS NULL OR (stream_next>=ready AND leased=0 AND lease_owner IS NULL));
    ALTER TABLE amqp.messages ADD COLUMN IF NOT EXISTS stream_offset bigint CHECK (stream_offset>=0),
        ADD COLUMN IF NOT EXISTS appended_at timestamptz;
    CREATE INDEX IF NOT EXISTS stream_positions ON amqp.messages(queue_id,stream_offset)
        WHERE stream_offset IS NOT NULL;
    CREATE INDEX IF NOT EXISTS stream_times ON amqp.messages(queue_id,appended_at,stream_offset)
        WHERE appended_at IS NOT NULL;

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
            ready_bytes=CASE WHEN bytes>=0 THEN 0 END,message_ttl=nullif(age_ms,-1)
            WHERE queue_id=qid AND stream_next IS NULL;
        IF FOUND THEN
            UPDATE amqp.queues SET metadata=meta WHERE id=qid;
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

    -- Keep classic overflow, priority and dead-letter rules off retained logs.
    IF to_regprocedure('amqp.apply_work_policy(bigint,bigint,text,bytea)') IS NULL THEN
        ALTER FUNCTION amqp.apply_queue_policy(bigint,bigint,text,bytea) RENAME TO apply_work_policy;
    END IF;
    CREATE OR REPLACE FUNCTION amqp.apply_queue_policy(host bigint,q bigint,subject text,args bytea)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF octet_length(args)<>17 THEN PERFORM amqp.apply_work_policy(host,q,subject,args); END IF;
    END
    $f$;

    IF to_regprocedure('amqp.clear_work_queue(text,boolean,boolean,boolean)') IS NULL THEN
        ALTER FUNCTION amqp.clear_queue(text,boolean,boolean,boolean) RENAME TO clear_work_queue;
    END IF;
    CREATE OR REPLACE FUNCTION amqp.clear_queue(p_name text,remove_queue boolean,unused boolean,empty_only boolean)
    RETURNS TABLE(code bigint,removed bigint) LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF NOT remove_queue AND EXISTS (SELECT FROM amqp.queues WHERE vhost=amqp.active_vhost()
            AND name=p_name AND octet_length(arguments)=17 FOR UPDATE) THEN
            RETURN QUERY SELECT 406::bigint,0::bigint;
        ELSE
            RETURN QUERY SELECT * FROM amqp.clear_work_queue(p_name,remove_queue,unused,empty_only);
        END IF;
    END
    $f$;

    -- A stream reader owns a position, never a dispatch lease. Keep work
    -- queue operations from moving the retention cursor.
CREATE OR REPLACE FUNCTION amqp.queue_access(p_name text, p_owner bigint, p_client bigint, op text)
 RETURNS text
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; q amqp.queues%ROWTYPE;
    BEGIN
        IF op IN ('declare','clear','bind','unbind') THEN
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
        END IF;
        IF op='consume' THEN
            SELECT * INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR NO KEY UPDATE;
        ELSE
            SELECT * INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR KEY SHARE;
        END IF;
        IF NOT FOUND THEN
            IF op IN ('consume','get','passive') THEN
                RAISE EXCEPTION 'missing queue' USING ERRCODE='AQ404';
            END IF;
        ELSIF op='get' AND octet_length(q.arguments)=17 THEN
            RAISE EXCEPTION 'stream requires offset reader';
        ELSIF q.exclusive_owner IS NOT NULL AND
            (q.exclusive_owner IS DISTINCT FROM p_owner OR q.exclusive_client IS DISTINCT FROM p_client
             OR q.exclusive_until<=clock_timestamp()) THEN
            RAISE EXCEPTION 'resource locked' USING ERRCODE='AQ405';
        END IF;
        -- An empty get and a passive redeclaration also count as use.
        -- The queue lock protects the identity through this transaction.
        IF op IN ('get','passive') AND q.idle_until IS NOT NULL THEN
            UPDATE amqp.queues SET idle_until=clock_timestamp()+idle_ms*interval '1 millisecond'
                WHERE id=q.id AND idle_until IS NOT NULL;
        END IF;
        RETURN p_name;
    END
    $function$;

    -- Resolve relative positions once when a reader attaches. The append
    -- and retention cursors are sampled from the same locked row.
    CREATE OR REPLACE FUNCTION amqp.stream_position(q bigint,mode text,requested bigint DEFAULT NULL)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE lo bigint; hi bigint; pos bigint; cutoff timestamptz;
    BEGIN
        SELECT stream_next-ready,stream_next INTO STRICT lo,hi FROM amqp.dispatch
            WHERE queue_id=q AND vhost=amqp.active_vhost() AND stream_next IS NOT NULL FOR SHARE;
        CASE mode
        WHEN 'first' THEN RETURN lo;
        WHEN 'last' THEN RETURN greatest(lo,hi-1);
        WHEN 'next' THEN RETURN hi;
        WHEN 'offset' THEN
            IF requested IS NULL OR requested<0 THEN RAISE EXCEPTION 'invalid stream offset'; END IF;
            RETURN least(hi,greatest(lo,requested));
        WHEN 'timestamp','interval' THEN
            IF requested IS NULL OR requested NOT BETWEEN 0 AND 9007199254740991 THEN
                RAISE EXCEPTION 'invalid stream time';
            END IF;
            cutoff:=CASE WHEN mode='interval' THEN clock_timestamp()-requested*interval '1 millisecond'
                         ELSE timestamptz 'epoch'+requested*interval '1 millisecond' END;
            SELECT stream_offset INTO pos FROM amqp.messages WHERE queue_id=q AND appended_at>=cutoff
                ORDER BY appended_at,stream_offset LIMIT 1;
            RETURN greatest(lo,coalesce(pos,hi));
        ELSE RAISE EXCEPTION 'unknown stream position';
        END CASE;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.stream_record(q bigint,pos bigint)
    RETURNS SETOF amqp.messages LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE lo bigint; hi bigint; deadline timestamptz;
    BEGIN
        IF pos IS NULL OR pos<0 THEN RAISE EXCEPTION 'invalid reader offset'; END IF;
        SELECT stream_next-ready,stream_next,head_expires INTO STRICT lo,hi,deadline FROM amqp.dispatch
            WHERE queue_id=q AND vhost=amqp.active_vhost() AND stream_next IS NOT NULL FOR UPDATE;
        IF deadline<=clock_timestamp() THEN
            lo:=lo+amqp.expire_ready(q);
        END IF;
        IF greatest(lo,pos)>=hi THEN RETURN; END IF;
        RETURN QUERY SELECT m.* FROM amqp.messages m WHERE m.queue_id=q AND m.stream_offset=greatest(lo,pos)
            AND (m.expires_at IS NULL OR m.expires_at>clock_timestamp()) LIMIT 1;
    END
    $f$;
CREATE OR REPLACE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[], p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea, p_ttl bigint DEFAULT '-1'::integer, p_absolute bigint DEFAULT '-1'::integer, p_priority bigint DEFAULT 0, p_path text[] DEFAULT NULL::text[])
 RETURNS boolean
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        host bigint;
        previous bigint;
        targets bigint;
        locked bigint;
        bytes bigint;
        expired bigint;
        body_size bigint:=octet_length(p_body);
        accepted bigint[];
        instant timestamptz;
        absolute_deadline timestamptz;
    BEGIN
        IF p_path IS NULL THEN
            SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
                WHERE id=p_publisher AND vhost=amqp.active_vhost() FOR UPDATE;
        ELSE
            -- The locked outbox sequence fences internal publication.
            IF p_publisher<>0 OR cardinality(p_path)>16 THEN RAISE EXCEPTION 'invalid forwarding path'; END IF;
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
            previous:=p_seq-1;
        END IF;
        IF p_priority IS NULL OR p_priority NOT BETWEEN 0 AND 255 THEN RAISE EXCEPTION 'invalid priority'; END IF;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 THEN
            RAISE EXCEPTION 'invalid expiration';
        END IF;
        IF p_absolute IS NULL OR p_absolute NOT BETWEEN -1 AND 9007199254740991 THEN
            RAISE EXCEPTION 'invalid absolute expiration';
        END IF;
        IF p_absolute>=0 THEN
            -- Whole 24-hour periods avoid local calendar/DST adjustments.
            -- Keep the fractional day exact even at the timestamp limit.
            absolute_deadline:=timestamptz 'epoch'+(p_absolute/86400000)*interval '24 hours'
                               +(p_absolute%86400000)*interval '1 millisecond';
        END IF;
        IF p_seq IS NULL OR p_seq < 1 THEN RAISE EXCEPTION 'invalid publish sequence'; END IF;
        IF p_seq <= previous THEN RETURN false; END IF;
        IF p_seq <> previous+1 THEN RAISE EXCEPTION 'publish sequence gap'; END IF;
        IF p_queues IS NULL OR array_position(p_queues,NULL) IS NOT NULL THEN
            RAISE EXCEPTION 'missing publish target';
        END IF;
        SELECT count(DISTINCT target) INTO targets FROM unnest(p_queues) AS t(target);
        -- Lock the entire target set in order before expiring any head.
        WITH held AS MATERIALIZED (
            SELECT queue_id,head_expires FROM amqp.dispatch WHERE queue_id=ANY(p_queues)
                AND vhost=host ORDER BY queue_id FOR UPDATE
        ) SELECT count(*),sum(CASE WHEN head_expires<=clock_timestamp()
                    THEN amqp.expire_ready(queue_id) ELSE 0 END) INTO locked,expired FROM held;
        IF locked<>targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        bytes:=octet_length(p_properties)::bigint+body_size;
        -- Keep the global storage ceiling atomic. Queue-specific rejection
        -- skips only the full targets and returns a negative confirmation.
        SELECT count(*),coalesce(array_agg(queue_id) FILTER (WHERE NOT reject_publish
             OR ((max_length IS NULL OR ready<max_length)
             AND (max_bytes IS NULL OR ready_bytes<=max_bytes-body_size))),'{}'::bigint[])
          INTO locked,accepted FROM (
            SELECT * FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND vhost=host
              AND (live_bytes<=byte_limit-bytes OR max_length IS NOT NULL OR max_bytes IS NOT NULL)
          ) d;
        IF locked<>targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        IF cardinality(accepted)<targets THEN
            IF p_path IS NOT NULL THEN RAISE EXCEPTION 'dead letter destination rejected publish'; END IF;
            -- Negative queue ids isolate rejected copies from every live
            -- queue cursor. Only their outbox references pin these log rows.
            WITH rejected AS (
                INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
                SELECT nextval('amqp.message_seq'),-queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body
                FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND NOT queue_id=ANY(accepted) AND reject_dlx
                RETURNING seq,queue_id
            ) SELECT count(amqp.stage_letter(-queue_id,seq,'maxlen')) INTO locked FROM rejected;
        END IF;
        instant:=clock_timestamp();
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at,absolute_ms,priority,death_path,stream_offset,appended_at)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                CASE WHEN stream_next IS NOT NULL THEN instant+message_ttl*interval '1 millisecond'
                     ELSE least(absolute_deadline,instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond') END,
                CASE WHEN stream_next IS NULL THEN nullif(p_absolute,-1) END,
                CASE WHEN quorum AND octet_length(p_properties)>=2 AND (get_byte(p_properties,0) & 8)=0 THEN 4
                     WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END,p_path,
                stream_next,CASE WHEN stream_next IS NOT NULL THEN instant END
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET stream_next=stream_next+1,ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            -- Only a fresh arrival into an empty ready set can be offered.
            -- Leave the immutable deadline unchanged, including on requeue.
            handoff_until=CASE WHEN stream_next IS NULL AND ready=0 AND (message_ttl=0 OR p_ttl=0)
                AND leased<max_leased AND (absolute_deadline IS NULL OR absolute_deadline>instant)
                THEN least(instant+interval '250 milliseconds',absolute_deadline) ELSE handoff_until END,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR (stream_next IS NULL AND (p_ttl>=0 OR p_absolute>=0))
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        IF p_path IS NULL THEN UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher; END IF;
        RETURN cardinality(accepted)=targets;
    END
    $function$;

    ALTER TABLE amqp.subscriptions ADD COLUMN IF NOT EXISTS stream_pos bigint CHECK (stream_pos>=0);
    CREATE OR REPLACE FUNCTION amqp.subscribe_at(n text,own bigint,tok bigint,client bigint,
        channel bigint,exclusive_mode boolean,rank bigint,global_mode boolean,wanted bytea,topic boolean,
        mode text,requested bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; pos bigint; result bigint;
    BEGIN
        SELECT id INTO q FROM amqp.queues WHERE vhost=amqp.active_vhost() AND name=n AND octet_length(arguments)=17;
        IF FOUND THEN
            IF mode='' OR global_mode OR exclusive_mode OR wanted IS NOT NULL OR rank<>0 THEN RETURN 406; END IF;
            pos:=amqp.stream_position(q,CASE WHEN mode='default' THEN 'next' ELSE mode END,requested);
        ELSIF mode NOT IN ('','default') THEN RETURN 406;
        END IF;
        result:=amqp.subscribe_source(n,own,tok,client,channel,exclusive_mode,rank,global_mode,wanted,topic);
        IF result=0 AND pos IS NOT NULL THEN
            UPDATE amqp.subscriptions SET stream_pos=pos WHERE owner_id=own AND token=tok AND queue_id=q;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing stream reader'; END IF;
        END IF;
        RETURN result;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.pull_at(qname text,stream_id bigint,own bigint,recv bigint,
        next_tag bigint,automatic boolean,capacity bigint,frame_limit bigint,issued bigint,tok bigint,default_ms bigint)
    RETURNS TABLE(code bigint,receiver bigint,again boolean,left_count bigint,exchange_name bytea,routing_key bytea,
        properties bytea,body bytea,ttl_left bigint,absolute_ms bigint,prior bigint,failed_count bigint,
        timeout_ms bigint,position_id bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE pos bigint; item amqp.messages%ROWTYPE;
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
        SELECT stream_pos INTO STRICT pos FROM amqp.subscriptions WHERE queue_id=stream_id AND owner_id=own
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
        INSERT INTO amqp.retired(owner_id,receiver,tag,issued_ns,expires,deadline_ns)
            VALUES(own,receiver,next_tag,issued,clock_timestamp()+greatest(60000,default_ms+15000)*interval '1 millisecond',
                   issued+default_ms*1000000);
        UPDATE amqp.subscriptions SET stream_pos=item.stream_offset+1 WHERE owner_id=own AND token=tok;
        position_id:=item.stream_offset; left_count:=0; again:=false; timeout_ms:=default_ms;
        exchange_name:=item.exchange_name; routing_key:=item.routing_key;
        properties:=item.properties; body:=item.body;
        RETURN NEXT;
    END
    $f$;

    UPDATE amqp.schema_version SET version=62;
END
$streams$;
