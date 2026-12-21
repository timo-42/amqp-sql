DO $immediate$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=47 THEN RETURN; END IF;
    ALTER TABLE amqp.dispatch
        ADD COLUMN IF NOT EXISTS handoff_seq bigint,
        ADD COLUMN IF NOT EXISTS handoff_owner bigint,
        ADD COLUMN IF NOT EXISTS handoff_token bigint,
        ADD COLUMN IF NOT EXISTS handoff_until timestamptz;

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
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at,absolute_ms,priority,death_path)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                least(absolute_deadline,instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond'),
                nullif(p_absolute,-1),
                CASE WHEN quorum AND octet_length(p_properties)>=2 AND (get_byte(p_properties,0) & 8)=0 THEN 4
                     WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END,p_path
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            -- Only a fresh arrival into an empty ready set can be offered.
            -- Leave the immutable deadline unchanged, including on requeue.
            handoff_until=CASE WHEN ready=0 AND (message_ttl=0 OR p_ttl=0)
                AND leased<max_leased AND (absolute_deadline IS NULL OR absolute_deadline>instant)
                THEN least(instant+interval '250 milliseconds',absolute_deadline) ELSE handoff_until END,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0 OR p_absolute>=0
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        IF p_path IS NULL THEN UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher; END IF;
        RETURN cardinality(accepted)=targets;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.update_head_expiry()
 RETURNS trigger
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE returned bigint; single_mode boolean; instant timestamptz;
            subject bytea; winner record;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.head_expires:=NULL;
            NEW.has_expiry:=NEW.leased>0;
        ELSIF NEW.quorum THEN
            SELECT h.deadline INTO NEW.head_expires FROM amqp.quorum_deadline(NEW) h;
        ELSIF NEW.priority_heads IS NOT NULL THEN
            SELECT h.chosen INTO STRICT returned FROM amqp.priority_head(NEW) h;
            SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                WHERE queue_id=NEW.queue_id AND seq=returned;
        ELSIF OLD.ready=0 OR NEW.cursor_seq<>OLD.cursor_seq OR NEW.leased<>OLD.leased
              OR NEW.ready<=OLD.ready THEN
            SELECT seq INTO returned FROM amqp.outstanding
                WHERE queue_id=NEW.queue_id AND delivery IS NULL ORDER BY seq LIMIT 1;
            IF FOUND THEN
                SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                    WHERE queue_id=NEW.queue_id AND seq=returned;
            ELSE
                SELECT expires_at INTO STRICT NEW.head_expires FROM amqp.messages
                    WHERE queue_id=NEW.queue_id AND seq>NEW.cursor_seq ORDER BY seq LIMIT 1;
            END IF;
        END IF;
        IF NEW.handoff_until IS NULL THEN RETURN NEW; END IF;

        -- The append trigger runs after priority indexing and overflow trimming.
        -- Reserve a single immutable sequence for a live consumer generation.
        instant:=clock_timestamp();
        IF OLD.ready=0 AND NEW.ready=1 AND NEW.handoff_until>instant THEN
            SELECT single_active INTO STRICT single_mode FROM amqp.queues WHERE id=NEW.queue_id;
            SELECT m.seq,amqp.message_subject(m.properties,m.routing_key)
                INTO STRICT NEW.handoff_seq,subject FROM amqp.messages m
                WHERE m.queue_id=NEW.queue_id ORDER BY m.seq DESC LIMIT 1;
            SELECT s.owner_id,s.token,s.ready_until,s.subject_filter,s.topic_program
                INTO winner FROM amqp.subscriptions s
                WHERE s.queue_id=NEW.queue_id AND s.expires>instant
                    AND (single_mode OR (s.ready_until>instant
                        AND (NEW.lease_until<=instant OR NEW.lease_owner=s.owner_id)
                        AND (s.subject_filter IS NULL OR
                            amqp.subject_matches(s.subject_filter,s.topic_program,subject) IS TRUE)))
                ORDER BY CASE WHEN NOT single_mode THEN s.priority END DESC,
                    s.last_turn,s.owner_id,s.token LIMIT 1;
            IF FOUND AND winner.ready_until>instant
               AND (NEW.lease_until<=instant OR NEW.lease_owner=winner.owner_id)
               AND (winner.subject_filter IS NULL OR
                   amqp.subject_matches(winner.subject_filter,winner.topic_program,subject) IS TRUE) THEN
                NEW.handoff_owner:=winner.owner_id;
                NEW.handoff_token:=winner.token;
                NEW.head_expires:=NEW.handoff_until;
                RETURN NEW;
            END IF;
        ELSIF NEW.ready>OLD.ready AND OLD.handoff_seq IS NOT NULL AND NEW.handoff_until>instant THEN
            NEW.head_expires:=NEW.handoff_until;
            RETURN NEW;
        END IF;
        -- A claim, purge, trim or timeout consumes the offer exactly once.
        NEW.handoff_seq:=NULL;
        NEW.handoff_owner:=NULL;
        NEW.handoff_token:=NULL;
        NEW.handoff_until:=NULL;
        RETURN NEW;
    END
    $function$;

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
            SELECT expires_at,octet_length(body),octet_length(body)::bigint+octet_length(properties)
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
        ELSIF wanted IS NOT NULL THEN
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

CREATE OR REPLACE FUNCTION amqp.claim_source(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea, program jsonb)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $f$
    SELECT * FROM amqp.claim_for(p_queue,p_owner,p_epoch,p_auto_ack,wanted,program,NULL)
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

CREATE OR REPLACE FUNCTION amqp.subscription_queue(p_owner bigint, p_token bigint, p_ready boolean DEFAULT true)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE q bigint; until_time timestamptz; active timestamptz; instant timestamptz;
    BEGIN
        SELECT queue_id,expires,ready_until INTO q,until_time,active FROM amqp.subscriptions
            WHERE owner_id=p_owner AND token=p_token AND queue_id IN (SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost());
        instant:=clock_timestamp();
        IF NOT FOUND OR until_time<=instant THEN RETURN 0; END IF;
        IF until_time<=instant+interval '30 seconds'
           OR (p_ready AND active<=instant+interval '1 second')
           OR (NOT p_ready AND active<>'-infinity') THEN
            PERFORM id FROM amqp.queues WHERE id=q FOR NO KEY UPDATE;
            IF NOT FOUND THEN RETURN 0; END IF;
            instant:=clock_timestamp();
            -- A fresh grant cannot revive a previous immediate delivery.
            IF NOT p_ready OR active<=instant THEN
                UPDATE amqp.dispatch SET handoff_until='-infinity',head_expires='-infinity'
                    WHERE queue_id=q AND handoff_owner=p_owner AND handoff_token=p_token;
            END IF;
            UPDATE amqp.subscriptions SET
                expires=CASE WHEN expires<=instant+interval '30 seconds'
                    THEN instant+interval '60 seconds' ELSE expires END,
                ready_until=CASE WHEN NOT p_ready THEN '-infinity'
                    WHEN EXISTS (SELECT 1 FROM amqp.subscriptions peer WHERE peer.queue_id=q
                        AND (peer.owner_id,peer.token)<>(p_owner,p_token) AND peer.expires>instant)
                    THEN instant+interval '2 seconds' ELSE 'infinity' END
                WHERE owner_id=p_owner AND token=p_token AND expires>instant;
            IF NOT FOUND THEN RETURN 0; END IF;
        END IF;
        RETURN q;
    END
    $function$;

    -- Apply initial readiness or withdraw the last credit atomically with
    -- the claim. An empty poll never consumes a delivery credit.
    CREATE OR REPLACE FUNCTION amqp.apply_credit(result bigint,own bigint,tok bigint,ready boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF result=0 AND NOT ready THEN
            UPDATE amqp.subscriptions SET ready_until='-infinity' WHERE owner_id=own AND token=tok;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing registration'; END IF;
        END IF;
        RETURN result;
    END
    $f$;

    UPDATE amqp.schema_version SET version=47;
END
$immediate$;
