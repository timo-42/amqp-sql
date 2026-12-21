-- Stream readers filter independently and never modify retained messages.
DO $stream_selection$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=74 THEN RETURN; END IF;
    CREATE OR REPLACE FUNCTION amqp.subscribe_at(n text,own bigint,tok bigint,client bigint,
        channel bigint,exclusive_mode boolean,rank bigint,global_mode boolean,wanted bytea,topic boolean,
        mode text,requested bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; pos bigint; result bigint;
    BEGIN
        SELECT id INTO q FROM amqp.queues WHERE vhost=amqp.active_vhost() AND name=n AND octet_length(arguments)=17;
        IF FOUND THEN
            IF mode='' OR global_mode OR exclusive_mode OR rank<>0 THEN RETURN 406; END IF;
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
    DECLARE pos bigint; saved boolean; item amqp.messages%ROWTYPE;
        wanted bytea; program jsonb; candidate record; matched boolean; high_pos bigint; age_ms bigint;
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
        -- Lock durable_sources before subscriptions to match subscribe_durable / close_source.
        PERFORM 1 FROM amqp.durable_sources
            WHERE owner_id=own AND token=tok AND vhost=amqp.active_vhost() FOR UPDATE;
        SELECT stream_pos,persistent,subject_filter,topic_program INTO STRICT pos,saved,wanted,program FROM amqp.subscriptions WHERE queue_id=stream_id AND owner_id=own
            AND token=tok AND stream_pos IS NOT NULL AND expires>clock_timestamp() FOR UPDATE;
        SELECT * INTO item FROM amqp.stream_record(stream_id,pos);
        IF NOT FOUND THEN
            -- If >64 head messages expired, keep scanning instead of prematurely completing drain.
            IF EXISTS (SELECT 1 FROM amqp.dispatch WHERE queue_id=stream_id AND ready>0 AND head_expires<=clock_timestamp()) THEN
                code:=206;
            END IF;
            RETURN NEXT; RETURN;
        END IF;
        IF wanted IS NOT NULL THEN
            -- stream_record checked retention and holds the dispatch row. Inspect
            -- a bounded slice of the offset index, without projecting bodies.
            pos:=item.stream_offset;
            SELECT stream_next,message_ttl INTO STRICT high_pos,age_ms FROM amqp.dispatch WHERE queue_id=stream_id;
            FOR candidate IN
                SELECT m.stream_offset,m.routing_key,m.properties,m.appended_at
                FROM amqp.messages m WHERE m.queue_id=stream_id AND m.stream_offset>=pos
                  AND m.stream_offset<pos+least(high_pos-pos,256)
                ORDER BY m.stream_offset LIMIT 256
            LOOP
                IF candidate.stream_offset<>pos THEN RAISE EXCEPTION 'missing stream offset'; END IF;
                -- Arrival clocks can move backwards. Recheck each record even
                -- when a younger head was eligible at the start of this read.
                IF age_ms IS NOT NULL AND (candidate.appended_at IS NULL OR
                    candidate.appended_at+age_ms*interval '1 millisecond'<=statement_timestamp()) THEN
                    matched:=false;
                ELSE
                    matched:=amqp.message_matches(wanted,program,
                        amqp.message_subject(candidate.properties,candidate.routing_key),
                        CASE WHEN octet_length(candidate.properties)<=8192 THEN candidate.properties END);
                END IF;
                IF matched IS NULL THEN code:=507; RETURN NEXT; RETURN; END IF;
                EXIT WHEN matched;
                pos:=pos+1;
            END LOOP;
            IF matched IS NULL THEN RAISE EXCEPTION 'missing stream window'; END IF;
            IF NOT matched THEN
                UPDATE amqp.subscriptions SET stream_pos=pos WHERE owner_id=own AND token=tok;
                IF saved THEN
                    UPDATE amqp.durable_sources d SET checkpoint=CASE WHEN get_byte(d.config,0)=2 THEN pos
                      ELSE coalesce((SELECT r.source_offset FROM amqp.retired r WHERE r.owner_id=own
                        AND r.source_token=tok ORDER BY r.source_offset LIMIT 1),pos) END
                      WHERE d.owner_id=own AND d.token=tok AND d.queue_id=stream_id;
                    IF NOT FOUND THEN RAISE EXCEPTION 'lost filtered source'; END IF;
                END IF;
                -- A partial scan must not finish a drain or spend delivery credit.
                IF pos<high_pos THEN code:=206; END IF;
                RETURN NEXT; RETURN;
            END IF;
            IF pos<>item.stream_offset THEN
                SELECT * INTO STRICT item FROM amqp.messages WHERE queue_id=stream_id AND stream_offset=pos;
            END IF;
        END IF;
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
    UPDATE amqp.schema_version SET version=74;
END
$stream_selection$;
