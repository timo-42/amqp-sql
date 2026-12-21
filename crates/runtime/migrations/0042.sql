DO $ranked_filters$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=42 THEN RETURN; END IF;

    CREATE INDEX IF NOT EXISTS skipped_priority ON amqp.outstanding(queue_id,priority DESC,seq)
        WHERE unseen;

    -- The subscription stores only the predicate. Dispatch owns the order.
    CREATE OR REPLACE FUNCTION amqp.subscribe_filtered(n text,own bigint,tok bigint,client bigint,
        channel bigint,exclusive_mode boolean,rank bigint,global_mode boolean,wanted bytea)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE result bigint;
    BEGIN
        result:=amqp.subscribe(n,own,tok,client,channel,exclusive_mode,rank,global_mode);
        IF result=0 AND wanted IS NOT NULL THEN
            UPDATE amqp.subscriptions SET subject_filter=wanted WHERE owner_id=own AND token=tok;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing subscription'; END IF;
        END IF;
        RETURN result;
    END
    $f$;

    -- Read at most a window from each index seek. Only nonempty levels
    -- are visited. The second pass covers later classic arrivals without
    -- moving the boundary for consumers still draining the current cycle.
    CREATE OR REPLACE FUNCTION amqp.filter_sequences(q bigint,after_seq bigint)
    RETURNS SETOF bigint STABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE d amqp.dispatch%ROWTYPE; budget integer:=256; emitted integer;
        lo bigint:=0; hi bigint; level bigint; head bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q;
        IF d.priority_heads IS NULL THEN
            RETURN QUERY
                SELECT seq FROM (
                    (SELECT seq FROM amqp.outstanding WHERE queue_id=q AND delivery IS NULL ORDER BY seq LIMIT 256)
                    UNION ALL
                    (SELECT seq FROM amqp.messages WHERE queue_id=q AND seq>after_seq ORDER BY seq LIMIT 256)
                ) u ORDER BY seq LIMIT 256;
            RETURN;
        END IF;

        IF d.quorum THEN
            RETURN QUERY SELECT seq FROM amqp.outstanding WHERE queue_id=q
                AND delivery IS NULL AND return_order IS NOT NULL ORDER BY return_order LIMIT budget;
            GET DIAGNOSTICS emitted=ROW_COUNT;
            budget:=budget-emitted;
            IF budget=0 THEN RETURN; END IF;
        END IF;

        hi:=coalesce(d.priority_cutoff,9223372036854775807);
        FOR phase IN 1..2 LOOP
            FOR level IN
                SELECT i-1 FROM generate_subscripts(d.priority_heads,1) i WHERE d.priority_heads[i]<=hi
                UNION
                SELECT priority FROM (
                    SELECT priority FROM amqp.outstanding
                    WHERE queue_id=q AND delivery IS NULL AND priority IS NOT NULL
                      AND return_order IS NULL AND seq>lo AND seq<=hi
                    ORDER BY priority DESC,seq LIMIT budget
                ) older
                ORDER BY 1 DESC
            LOOP
                head:=d.priority_heads[level+1];
                RETURN QUERY
                    SELECT seq FROM (
                        (SELECT seq FROM amqp.outstanding WHERE queue_id=q
                           AND delivery IS NULL AND priority=level AND return_order IS NULL
                           AND seq>lo AND seq<=hi ORDER BY seq LIMIT budget)
                        UNION ALL
                        (SELECT seq FROM amqp.messages WHERE queue_id=q AND priority=level
                           AND seq>=head AND seq>lo AND seq<=hi ORDER BY seq LIMIT budget)
                    ) entries ORDER BY seq LIMIT budget;
                GET DIAGNOSTICS emitted=ROW_COUNT;
                budget:=budget-emitted;
                IF budget=0 THEN RETURN; END IF;
            END LOOP;
            EXIT WHEN hi=9223372036854775807;
            lo:=hi;
            hi:=9223372036854775807;
        END LOOP;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.filter_window(q bigint,after_seq bigint)
    RETURNS TABLE(id bigint,subject bytea) STABLE STRICT LANGUAGE sql
    SET search_path=pg_catalog,pg_temp AS $f$
        SELECT c.seq,amqp.message_subject(m.properties,m.routing_key)
        FROM amqp.filter_sequences(q,after_seq) WITH ORDINALITY c(seq,ord)
        CROSS JOIN LATERAL (
            SELECT properties,routing_key,expires_at FROM amqp.messages WHERE queue_id=q AND seq=c.seq LIMIT 1
        ) m WHERE m.expires_at IS NULL OR m.expires_at>statement_timestamp()
        ORDER BY c.ord
    $f$;

CREATE OR REPLACE FUNCTION amqp.priority_head(d amqp.dispatch)
 RETURNS TABLE(chosen bigint, returned boolean, level bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE top_level bigint; cutoff bigint:=d.priority_cutoff;
    BEGIN
        IF d.quorum THEN
            SELECT o.seq,o.priority INTO chosen,level FROM amqp.outstanding o
                WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.return_order IS NOT NULL
                ORDER BY o.return_order LIMIT 1;
            IF FOUND THEN returned:=true; RETURN NEXT; RETURN; END IF;
            -- Without a genuine return, compare skipped entries and unread
            -- heads by priority and sequence. Quorum has no cycle cutoff.
            cutoff:=NULL;
        END IF;
        -- A cycle drains only the entries present at its first claim.
        -- On exhaustion the next selection considers all newer entries.
        IF cutoff IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM unnest(d.priority_heads) h WHERE h<=cutoff
        ) AND NOT EXISTS (
            SELECT 1 FROM amqp.outstanding o WHERE o.queue_id=d.queue_id
                AND o.delivery IS NULL AND o.seq<=cutoff
        ) THEN cutoff:=NULL; END IF;
        SELECT i-1 INTO top_level FROM generate_subscripts(d.priority_heads,1,true) i
            WHERE d.priority_heads[i] IS NOT NULL
              AND (cutoff IS NULL OR d.priority_heads[i]<=cutoff) LIMIT 1;
        SELECT o.seq,o.priority INTO chosen,level FROM amqp.outstanding o
            WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.priority IS NOT NULL
              AND (cutoff IS NULL OR o.seq<=cutoff)
            ORDER BY o.priority DESC,o.seq LIMIT 1;
        returned:=FOUND AND (top_level IS NULL OR level>=top_level);
        IF NOT returned THEN
            level:=top_level;
            chosen:=d.priority_heads[level+1];
        END IF;
        IF chosen IS NULL THEN RAISE EXCEPTION 'missing priority head'; END IF;
        RETURN NEXT;
    END
    $function$;


-- At most 32 unread heads and the first returned message. The earliest
-- expiry can be different from the deadline of the next delivery.
CREATE OR REPLACE FUNCTION amqp.quorum_deadline(d amqp.dispatch)
 RETURNS TABLE(chosen bigint, returned boolean, level bigint, deadline timestamptz)
 LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $fn$
    WITH heads AS (
        SELECT coalesce(s.seq,h.seq) AS seq,s.seq IS NOT NULL AS retry,h.ord-1 AS rank
            FROM unnest(d.priority_heads) WITH ORDINALITY AS h(seq,ord)
            LEFT JOIN (
                SELECT priority,min(seq) AS seq FROM amqp.outstanding
                WHERE queue_id=d.queue_id AND unseen GROUP BY priority
            ) s ON s.priority=h.ord-1
            WHERE s.seq IS NOT NULL OR h.seq IS NOT NULL
        UNION ALL
        (SELECT o.seq,true,o.priority FROM amqp.outstanding o
            WHERE o.queue_id=d.queue_id AND o.delivery IS NULL AND o.return_order IS NOT NULL
            ORDER BY o.return_order LIMIT 1)
    )
    -- Keep each lookup parameterized by both keys even for a deep queue.
    SELECT h.seq,h.retry,h.rank,m.expires_at FROM heads h
        CROSS JOIN LATERAL (
            SELECT expires_at FROM amqp.messages
            WHERE queue_id=d.queue_id AND seq=h.seq LIMIT 1
        ) m
        WHERE m.expires_at IS NOT NULL ORDER BY m.expires_at,h.seq LIMIT 1
 $fn$;

CREATE OR REPLACE FUNCTION amqp.claim_source(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea, program jsonb)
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
        IF wanted IS NOT NULL THEN
            SELECT id,octet_length(subject)>8192 INTO selected,too_large
                FROM amqp.filter_window(p_queue,state.cursor_seq) WITH ORDINALITY
                WHERE amqp.subject_matches(wanted,program,subject) IS NOT FALSE ORDER BY ordinality LIMIT 1;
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

    UPDATE amqp.schema_version SET version=42;
END
$ranked_filters$;
