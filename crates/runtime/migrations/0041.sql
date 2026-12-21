DO $topic_filters$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=41 THEN RETURN; END IF;
    -- One state per pattern word plus an accepting state. Encoding bytea
    -- as escape text preserves dots and makes binary routing keys safe to
    -- split, including NUL and non-UTF8 octets.
    CREATE OR REPLACE FUNCTION amqp.compile_subject(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        hashes bit(257):=B'0'::bit(257); stars bit(257):=B'0'::bit(257); mask bit(257);
        literals jsonb:='{}'; word text; n integer:=0; previous_hash boolean:=false; last_hash integer:=-1;
    BEGIN
        IF octet_length(pattern)>255 THEN RAISE EXCEPTION 'topic filter too long'; END IF;
        FOREACH word IN ARRAY string_to_array(encode(pattern,'escape'),'.') LOOP
            IF word COLLATE "C"='#' THEN
                IF previous_hash THEN CONTINUE; END IF;
                last_hash:=n;
                hashes:=set_bit(hashes,n,1);
                previous_hash:=true;
            ELSE
                previous_hash:=false;
                IF word COLLATE "C"='*' THEN
                    stars:=set_bit(stars,n,1);
                ELSE
                    mask:=coalesce((literals->>word)::bit(257),B'0'::bit(257));
                    literals:=jsonb_set(literals,ARRAY[word],to_jsonb(set_bit(mask,n,1)));
                END IF;
            END IF;
            n:=n+1;
        END LOOP;
        RETURN jsonb_build_object('end',n,'many',hashes,'one',stars,'words',literals,'last',last_hash);
    END
    $f$;

    -- Compile only when the subscription expression or kind changes.
    ALTER TABLE amqp.subscriptions
        ADD COLUMN IF NOT EXISTS subject_topic boolean NOT NULL DEFAULT false
            CHECK (NOT subject_topic OR subject_filter IS NOT NULL),
        ADD COLUMN IF NOT EXISTS topic_program jsonb GENERATED ALWAYS AS
            (CASE WHEN subject_topic THEN amqp.compile_subject(subject_filter) END) STORED;

    CREATE OR REPLACE FUNCTION amqp.subject_matches(pattern bytea,program jsonb,subject bytea)
    RETURNS boolean IMMUTABLE LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        hashes bit(257); stars bit(257); active bit(257):=B'1'::bit(257); mask bit(257);
        literals jsonb; words text[]; finish integer; last_hash integer;
        total integer; i integer:=1;
    BEGIN
        IF program IS NULL THEN RETURN pattern=subject; END IF;
        -- Oversized Basic metadata cannot fit the outgoing transfer prefix.
        -- Signal an indeterminate match so only this link is detached.
        IF octet_length(subject)>8192 THEN RETURN NULL; END IF;
        hashes:=(program->>'many')::bit(257);
        stars:=(program->>'one')::bit(257);
        literals:=program->'words';
        finish:=(program->>'end')::integer;
        last_hash:=(program->>'last')::integer;
        IF hashes IS NULL OR stars IS NULL OR finish IS NULL OR finish NOT BETWEEN 0 AND 256
           OR last_hash IS NULL OR last_hash< -1 OR last_hash>=finish
           OR jsonb_typeof(literals) IS DISTINCT FROM 'object' THEN
            RAISE EXCEPTION 'invalid topic filter';
        END IF;
        -- Adjacent hashes were collapsed. One shift therefore takes all
        -- zero-word transitions, both initially and after each word.
        active:=active | ((active & hashes) >> 1);
        words:=string_to_array(encode(subject,'escape'),'.');
        total:=cardinality(words);
        IF last_hash<0 AND total<>finish THEN RETURN false; END IF;
        FOR step IN 1..total LOOP
            EXIT WHEN i>total;
            -- On first reaching the final hash, only one alignment can
            -- consume the rest: the fixed-length suffix at the very end.
            IF last_hash>=0 AND get_bit(active,last_hash)=1 THEN
                IF last_hash+1=finish THEN RETURN true; END IF;
                IF total-i+1<finish-last_hash-1 THEN RETURN false; END IF;
                i:=total-(finish-last_hash-1)+1;
                active:=set_bit(B'0'::bit(257),last_hash+1,1);
                last_hash:=-1;
            END IF;
            mask:=coalesce((literals->>words[i])::bit(257),B'0'::bit(257));
            i:=i+1;
            active:=(active & hashes) | ((active & (stars | mask)) >> 1);
            IF active=B'0'::bit(257) THEN RETURN false; END IF;
            active:=active | ((active & hashes) >> 1);
        END LOOP;
        RETURN get_bit(active,finish)=1;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.subscribe_source(n text,own bigint,tok bigint,client bigint,
        channel bigint,exclusive_mode boolean,rank bigint,global_mode boolean,wanted bytea,topic boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE result bigint;
    BEGIN
        IF topic AND wanted IS NULL THEN RETURN 406; END IF;
        result:=amqp.subscribe_filtered(n,own,tok,client,channel,exclusive_mode,rank,global_mode,wanted);
        IF result=0 AND topic THEN
            UPDATE amqp.subscriptions SET subject_topic=true
                WHERE owner_id=own AND token=tok;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing topic subscription'; END IF;
        END IF;
        RETURN result;
    END
    $f$;

CREATE OR REPLACE FUNCTION amqp.claim_source(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea, program jsonb)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint; level bigint;
        bytes bigint := 0; unseen_row boolean:=false; selected bigint; too_large boolean;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.head_expires<=clock_timestamp() THEN
            PERFORM amqp.expire_ready(p_queue);
            state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        END IF;
        IF state.ready=0 THEN RETURN; END IF;
        IF wanted IS NOT NULL THEN
            IF state.priority_heads IS NOT NULL THEN RAISE EXCEPTION 'incompatible filter'; END IF;
            SELECT id,octet_length(subject)>8192 INTO selected,too_large
                FROM amqp.filter_window(p_queue,state.cursor_seq)
                WHERE amqp.subject_matches(wanted,program,subject) IS NOT FALSE ORDER BY id LIMIT 1;
            IF too_large THEN remaining:=-1; RETURN NEXT; RETURN; END IF;
            IF selected IS NULL THEN
                IF state.ready>256 THEN remaining:=-1; RETURN NEXT; END IF;
                RETURN;
            END IF;
            SELECT least(4294967295,ceil(extract(epoch FROM m.expires_at-clock_timestamp())*1000))::bigint
                INTO ttl_left FROM amqp.messages m WHERE m.queue_id=p_queue AND m.seq=selected AND m.expires_at IS NOT NULL;
            IF ttl_left<=0 THEN RETURN; END IF;
        ELSIF NOT state.quorum AND state.head_expires IS NOT NULL THEN
            ttl_left:=least(4294967295,ceil(extract(epoch FROM state.head_expires-clock_timestamp())*1000))::bigint;
            IF ttl_left<=0 THEN RETURN; END IF;
        END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        IF selected IS NOT NULL THEN
            chosen:=selected;
            redelivered:=chosen<=state.cursor_seq;
            IF NOT redelivered THEN
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,body_bytes,unseen)
                    SELECT p_queue,m.seq,p_epoch,octet_length(m.body),true FROM amqp.messages m
                    WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq AND m.seq<chosen ORDER BY m.seq LIMIT 256;
                IF (SELECT count(*) FROM amqp.outstanding WHERE queue_id=p_queue AND unseen)>255
                    THEN RAISE EXCEPTION 'filter window exceeded'; END IF;
                state.cursor_seq:=chosen;
            END IF;
        ELSIF state.priority_heads IS NOT NULL THEN
            SELECT * INTO STRICT chosen,redelivered,level FROM amqp.priority_head(state);
            IF state.quorum THEN
                IF state.head_expires IS NOT NULL THEN
                    SELECT least(4294967295,ceil(extract(epoch FROM m.expires_at-clock_timestamp())*1000))::bigint
                        INTO ttl_left FROM amqp.messages m WHERE m.queue_id=p_queue AND m.seq=chosen AND m.expires_at IS NOT NULL;
                    IF ttl_left<=0 THEN RETURN; END IF;
                END IF;
            ELSIF state.priority_cutoff IS NULL OR chosen>state.priority_cutoff THEN
                SELECT m.seq INTO STRICT state.priority_cutoff FROM amqp.messages m
                    WHERE m.queue_id=p_queue ORDER BY m.seq DESC LIMIT 1;
            END IF;
            IF NOT redelivered THEN
                state.priority_heads:=amqp.advance_priority(state,chosen,level);
            END IF;
        ELSE
            SELECT o.seq INTO chosen FROM amqp.outstanding o
                WHERE o.queue_id=p_queue AND o.delivery IS NULL ORDER BY o.seq LIMIT 1;
            redelivered := FOUND;
            IF NOT redelivered THEN
                SELECT m.seq INTO STRICT chosen FROM amqp.messages m
                    WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq ORDER BY m.seq LIMIT 1;
                state.cursor_seq := chosen;
            END IF;
        END IF;
        SELECT m.exchange_name,m.routing_key,m.properties,m.body,m.absolute_ms
            INTO STRICT exchange_name,routing_key,properties,body,absolute_ms
            FROM amqp.messages m WHERE m.seq=chosen AND m.queue_id=p_queue;
        prior:=0;
        failed_count:=0;
        IF redelivered THEN
            -- Older rows record only that at least one return occurred.
            SELECT CASE WHEN o.unseen THEN 0 ELSE greatest(1,o.returns) END,o.failures,o.unseen INTO STRICT prior,failed_count,unseen_row
                FROM amqp.outstanding o WHERE o.queue_id=p_queue AND o.seq=chosen AND o.delivery IS NULL;
        END IF;
        IF state.delivery_limit IS NULL THEN failed_count:=-1; END IF;
        IF p_auto_ack THEN
            IF redelivered THEN
                DELETE FROM amqp.outstanding WHERE queue_id=p_queue AND seq=chosen;
            END IF;
            bytes := octet_length(properties)::bigint + octet_length(body);
        ELSE
            state.leased := state.leased+1;
            delivery_id := nextval('amqp.delivery_id');
            IF redelivered THEN
                UPDATE amqp.outstanding SET delivery=delivery_id,epoch=p_epoch,returns=prior,unseen=false
                    WHERE queue_id=p_queue AND seq=chosen;
            ELSE
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,delivery,body_bytes,priority)
                    VALUES(p_queue,chosen,p_epoch,delivery_id,octet_length(body),level);
            END IF;
        END IF;
        IF unseen_row THEN redelivered:=false; END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET priority_cutoff=state.priority_cutoff,
            priority_heads=state.priority_heads,cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            ready_bytes=ready_bytes-octet_length(body),live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
        RETURN NEXT;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.claim_selected(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $f$
    SELECT * FROM amqp.claim_source(p_queue,p_owner,p_epoch,p_auto_ack,wanted,NULL)
    $f$;

CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint, automatic boolean, capacity bigint, frame_limit bigint, issued bigint, p_token bigint DEFAULT NULL::bigint, p_default_ms bigint DEFAULT 45000)
 RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint, timeout_ms bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        q bigint;
        fence bigint;
        item record;
        pinned bigint;
        winner record; wanted bytea; program jsonb; after_seq bigint; backlog bigint; recover boolean;
        single_mode boolean;
        instant timestamptz;
    BEGIN
        code:=0;
        receiver:=receiver_id;
        SELECT t.id,t.single_active,coalesce(least(t.consumer_timeout,t.policy_timeout),p_default_ms)
            INTO q,single_mode,timeout_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.id=amqp.active_vhost() AND t.name=qname;
        IF NOT FOUND THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF p_token IS NOT NULL THEN
            -- Serialize selection with the claim. An active lease makes
            -- subscribers on other dispatchers ineligible until release.
            SELECT CASE WHEN lease_until>clock_timestamp() THEN lease_owner END,
                cursor_seq,ready,leased>0 AND (lease_until<=clock_timestamp() OR EXISTS (
                    SELECT 1 FROM amqp.outstanding WHERE queue_id=q AND delivery IS NOT NULL AND expires<=clock_timestamp()))
                INTO STRICT pinned,after_seq,backlog,recover FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
            IF pinned IS NOT NULL AND pinned<>owner_id THEN RETURN NEXT; RETURN; END IF;
            instant:=clock_timestamp();
            IF single_mode THEN
                -- Never skip a live active consumer for lack of credit.
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant
                    ORDER BY s.last_turn LIMIT 1;
            ELSE
                WITH candidates AS MATERIALIZED (SELECT subject FROM amqp.filter_window(q,after_seq))
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                        AND (pinned IS NULL OR s.owner_id=pinned)
                        AND (s.subject_filter IS NULL OR backlog>256 OR recover
                            OR EXISTS (SELECT 1 FROM candidates c WHERE
                                amqp.subject_matches(s.subject_filter,s.topic_program,c.subject) IS NOT FALSE))
                    ORDER BY s.priority DESC,s.last_turn,s.owner_id,s.token LIMIT 1;
            END IF;
            IF NOT FOUND OR winner.owner_id<>owner_id OR winner.token<>p_token
               OR winner.ready_until<=instant THEN
                RETURN NEXT; RETURN;
            END IF;
            wanted:=winner.subject_filter;
            program:=winner.topic_program;
        END IF;
        fence:=amqp.acquire(q,owner_id,60000);
        IF fence IS NULL THEN code:=506; RETURN NEXT; RETURN; END IF;
        -- A busy queue can keep its lease indefinitely. Also expire individual
        -- deliveries whose client disappeared while cleanup was unavailable.
        instant:=clock_timestamp();
        IF EXISTS(SELECT 1 FROM amqp.outstanding WHERE queue_id=q
                  AND delivery IS NOT NULL AND expires<=instant) THEN
            PERFORM amqp.recover_leases(q,instant);
        END IF;
        SELECT * INTO item FROM amqp.claim_source(q,owner_id,fence,automatic,wanted,program);
        IF FOUND AND item.remaining=-1 THEN
            code:=507;
        ELSIF FOUND THEN
            prior:=item.prior;
            failed_count:=item.failed_count;
            IF octet_length(item.properties)::bigint+octet_length(item.body)>capacity
               OR octet_length(item.properties)::bigint+20+
                  (CASE WHEN failed_count>=0 THEN 56 ELSE 0 END)>frame_limit THEN
                RAISE EXCEPTION 'message exceeds negotiated limits';
            END IF;
            IF NOT automatic THEN
                IF timeout_ms IS NULL OR timeout_ms NOT BETWEEN 1 AND 4294967295 OR issued IS NULL OR issued<0 THEN
                    RAISE EXCEPTION 'invalid delivery timing';
                END IF;
                IF receiver=0 THEN receiver:=nextval('amqp.instance_id'); END IF;
                UPDATE amqp.outstanding SET receiver=pull.receiver,tag=next_tag,issued_ns=issued,
                    deadline_ns=issued+timeout_ms*1000000,
                    expires=clock_timestamp()+greatest(60000,timeout_ms+15000)*interval '1 millisecond'
                    WHERE delivery=item.delivery_id;
                IF NOT FOUND THEN RAISE EXCEPTION 'missing delivery'; END IF;
            END IF;
            IF p_token IS NOT NULL AND NOT single_mode THEN
                -- Only competing consumers need a round-robin update.
                UPDATE amqp.subscriptions mine SET last_turn=nextval('amqp.consumer_turn')
                  WHERE mine.owner_id=pull.owner_id AND mine.token=p_token
                    AND EXISTS (SELECT 1 FROM amqp.subscriptions peer
                        WHERE peer.queue_id=q AND peer.priority=winner.priority
                          AND (peer.owner_id,peer.token)<>(pull.owner_id,p_token));
            END IF;
            again:=item.redelivered;
            left_count:=item.remaining;
            exchange_name:=item.exchange_name;
            routing_key:=item.routing_key;
            properties:=item.properties;
            body:=item.body;
            ttl_left:=item.ttl_left;
            absolute_ms:=item.absolute_ms;
        END IF;
        UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=q AND leased=0;
        RETURN NEXT;
    END
    $function$;

    UPDATE amqp.schema_version SET version=41;
END
$topic_filters$;
