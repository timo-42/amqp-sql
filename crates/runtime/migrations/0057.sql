DO $exclusions$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=57 THEN RETURN; END IF;

    CREATE TABLE IF NOT EXISTS amqp.link_exclusions (
        owner_id bigint NOT NULL, token bigint NOT NULL, queue_id bigint NOT NULL, seq bigint NOT NULL,
        PRIMARY KEY(owner_id,token,seq),
        FOREIGN KEY(owner_id,token) REFERENCES amqp.subscriptions ON DELETE CASCADE,
        FOREIGN KEY(queue_id,seq) REFERENCES amqp.outstanding ON DELETE CASCADE
    );
    CREATE INDEX IF NOT EXISTS exclusions_message ON amqp.link_exclusions(queue_id,seq);

    -- Only a live claim returned to this queue can need an exclusion.
    -- finish_deliveries holds the dispatch lock through transaction end.
    CREATE OR REPLACE FUNCTION amqp.finish_scoped(own bigint,recv bigint,delivery_tag bigint,
        many boolean,retry boolean,maximum bigint,failed boolean,excluded_token bigint)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; item bigint;
    BEGIN
        IF excluded_token IS NOT NULL THEN
            IF many OR NOT retry THEN RAISE EXCEPTION 'invalid link exclusion'; END IF;
            SELECT queue_id,seq INTO q,item FROM amqp.outstanding
                WHERE receiver=recv AND tag=delivery_tag AND delivery IS NOT NULL;
        END IF;
        RETURN QUERY SELECT * FROM amqp.finish_deliveries(own,recv,delivery_tag,many,retry,maximum,failed);
        IF item IS NOT NULL AND EXISTS (SELECT 1 FROM amqp.outstanding
                WHERE queue_id=q AND seq=item AND delivery IS NULL) THEN
            -- A transaction can outlive the receiving link. Never exclude
            -- a replacement registration that reuses its handle or name.
            PERFORM 1 FROM amqp.subscriptions WHERE owner_id=own AND token=excluded_token AND queue_id=q
                FOR KEY SHARE;
            IF NOT FOUND THEN RETURN; END IF;
            IF EXISTS (SELECT 1 FROM amqp.link_exclusions WHERE owner_id=own AND token=excluded_token
                       LIMIT 1 OFFSET 255) THEN RAISE EXCEPTION 'link exclusion limit'; END IF;
            INSERT INTO amqp.link_exclusions VALUES (own,excluded_token,q,item);
        END IF;
    END
    $f$;

CREATE OR REPLACE FUNCTION amqp.claim_for(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea, program jsonb, consumer_token bigint)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint; level bigint; head bigint; skipped bigint[]; held bigint;
        bytes bigint := 0; unseen_row boolean:=false; selected bigint; too_large boolean;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.head_expires<=clock_timestamp() THEN
            PERFORM amqp.expire_ready(p_queue);
            state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        END IF;
        IF state.ready=0 THEN RETURN; END IF;
        IF state.handoff_until>clock_timestamp() THEN
            IF state.handoff_owner IS DISTINCT FROM p_owner OR
               state.handoff_token IS DISTINCT FROM consumer_token THEN RETURN; END IF;
            selected:=state.handoff_seq;
            ttl_left:=0;
        ELSIF wanted IS NOT NULL OR (consumer_token IS NOT NULL AND EXISTS (
            SELECT 1 FROM amqp.link_exclusions WHERE owner_id=p_owner AND token=consumer_token)) THEN
            SELECT id,wanted IS NOT NULL AND (octet_length(subject)>8192 OR (program ? 'ops' AND metadata IS NULL))
                INTO selected,too_large
                FROM amqp.selection_window(p_queue,state.cursor_seq) WITH ORDINALITY
                WHERE NOT EXISTS (SELECT 1 FROM amqp.link_exclusions e
                    WHERE e.owner_id=p_owner AND e.token=consumer_token AND e.seq=id)
                  AND (wanted IS NULL OR amqp.message_matches(wanted,program,subject,metadata) IS NOT FALSE)
                ORDER BY ordinality LIMIT 1;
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
            IF state.priority_heads IS NULL THEN
                redelivered:=chosen<=state.cursor_seq;
                IF NOT redelivered THEN
                    INSERT INTO amqp.outstanding(queue_id,seq,epoch,body_bytes,unseen)
                        SELECT p_queue,m.seq,p_epoch,octet_length(m.body),true FROM amqp.messages m
                        WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq AND m.seq<chosen ORDER BY m.seq LIMIT 256;
                    IF (SELECT count(*) FROM amqp.outstanding WHERE queue_id=p_queue AND unseen)>255
                        THEN RAISE EXCEPTION 'filter window exceeded'; END IF;
                    state.cursor_seq:=chosen;
                END IF;
            ELSE
                SELECT m.priority INTO STRICT level FROM amqp.messages m
                    WHERE m.queue_id=p_queue AND m.seq=chosen;
                IF level IS NULL OR level NOT BETWEEN 0 AND cardinality(state.priority_heads)-1
                    THEN RAISE EXCEPTION 'invalid selected priority'; END IF;
                IF NOT state.quorum AND (state.priority_cutoff IS NULL OR
                    (SELECT h.chosen FROM amqp.priority_head(state) h)>state.priority_cutoff) THEN
                    SELECT m.seq INTO STRICT state.priority_cutoff FROM amqp.messages m
                        WHERE m.queue_id=p_queue ORDER BY m.seq DESC LIMIT 1;
                END IF;
                head:=state.priority_heads[level+1];
                redelivered:=head IS NULL OR chosen<head;
                IF NOT redelivered THEN
                    IF head<chosen THEN
                        -- Skips can accumulate on different levels. Check the
                        -- aggregate budget before changing any cursor or row.
                        SELECT count(*) INTO held FROM amqp.outstanding WHERE queue_id=p_queue AND unseen;
                        SELECT array_agg(s.seq) INTO skipped FROM (
                            SELECT m.seq FROM amqp.messages m WHERE m.queue_id=p_queue
                                AND m.priority=level AND m.seq>=head AND m.seq<chosen
                            ORDER BY m.seq LIMIT 256
                        ) s;
                        IF held+cardinality(skipped)>255 THEN remaining:=-1; RETURN NEXT; RETURN; END IF;
                        INSERT INTO amqp.outstanding(queue_id,seq,epoch,body_bytes,priority,unseen)
                            SELECT p_queue,m.seq,p_epoch,m.size,level,true
                            FROM unnest(skipped) s(seq) CROSS JOIN LATERAL (
                                SELECT x.seq,octet_length(x.body) AS size FROM amqp.messages x WHERE x.queue_id=p_queue AND x.seq=s.seq LIMIT 1
                            ) m;
                    END IF;
                    state.priority_heads:=amqp.advance_priority(state,chosen,level);
                END IF;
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

CREATE OR REPLACE FUNCTION amqp.pull(qname text, owner_id bigint, receiver_id bigint, next_tag bigint, automatic boolean, capacity bigint, frame_limit bigint, issued bigint, p_token bigint DEFAULT NULL::bigint, p_default_ms bigint DEFAULT 45000)
 RETURNS TABLE(code bigint, receiver bigint, again boolean, left_count bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint, timeout_ms bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        q bigint;
        fence bigint;
        item record;
        pinned bigint; assigned bigint; assigned_token bigint; until_time timestamptz;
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
                    SELECT 1 FROM amqp.outstanding WHERE queue_id=q AND delivery IS NOT NULL AND expires<=clock_timestamp())),
                handoff_owner,handoff_token,handoff_until
                INTO STRICT pinned,after_seq,backlog,recover,assigned,assigned_token,until_time FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
            IF pinned IS NOT NULL AND pinned<>owner_id THEN RETURN NEXT; RETURN; END IF;
            instant:=clock_timestamp();
            IF until_time>instant THEN
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner
                    FROM amqp.subscriptions s WHERE s.queue_id=q AND s.owner_id=assigned
                    AND s.token=assigned_token AND s.expires>instant;
            ELSIF single_mode THEN
                -- Never skip a live active consumer for lack of credit.
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant
                    ORDER BY s.last_turn LIMIT 1;
            ELSE
                WITH candidates AS MATERIALIZED (SELECT id,subject,metadata FROM amqp.selection_window(q,after_seq))
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                        AND (pinned IS NULL OR s.owner_id=pinned)
                        AND (backlog>256 OR recover OR (s.subject_filter IS NULL AND NOT EXISTS (
                                SELECT 1 FROM amqp.link_exclusions e WHERE e.owner_id=s.owner_id AND e.token=s.token))
                            OR EXISTS (SELECT 1 FROM candidates c WHERE NOT EXISTS (
                                SELECT 1 FROM amqp.link_exclusions e
                                WHERE e.owner_id=s.owner_id AND e.token=s.token AND e.seq=c.id)
                                AND (s.subject_filter IS NULL OR
                                    amqp.message_matches(s.subject_filter,s.topic_program,c.subject,c.metadata) IS NOT FALSE)))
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
        SELECT * INTO item FROM amqp.claim_for(q,owner_id,fence,automatic,wanted,program,p_token);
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

    UPDATE amqp.schema_version SET version=57;
END
$exclusions$;
