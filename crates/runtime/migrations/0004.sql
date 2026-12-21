-- Queue lifecycle and consumer registrations share the migration lock.
DO $lifecycle$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=4 THEN RETURN; END IF;
    CREATE TABLE amqp.subscriptions (
        owner_id bigint NOT NULL, token bigint NOT NULL, client bigint NOT NULL,
        channel bigint NOT NULL, queue_id bigint NOT NULL REFERENCES amqp.queues ON DELETE CASCADE,
        expires timestamptz NOT NULL, exclusive_consumer boolean NOT NULL, PRIMARY KEY(owner_id,token)
    );
    CREATE INDEX subscriptions_queue ON amqp.subscriptions(queue_id,expires);
    CREATE INDEX subscriptions_client ON amqp.subscriptions(owner_id,client,channel);
    CREATE INDEX subscriptions_expiry ON amqp.subscriptions(expires);
    -- A deleted queue no longer pins the log. Keep only the identities a
    -- client may still settle until its original delivery deadline.
    CREATE TABLE amqp.retired (
        owner_id bigint NOT NULL, receiver bigint NOT NULL, tag bigint NOT NULL,
        issued_ns bigint NOT NULL, expires timestamptz NOT NULL, PRIMARY KEY(receiver,tag)
    );
    CREATE INDEX retired_expiry ON amqp.retired(expires);
    CREATE INDEX bindings_queue ON amqp.bindings(target_queue);

    CREATE FUNCTION amqp.subscribe(p_name text,p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,p_exclusive boolean DEFAULT false)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint;
    BEGIN
        SELECT t.id INTO q FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q
                   AND expires>clock_timestamp() AND (p_exclusive OR exclusive_consumer))
            THEN RETURN 403; END IF;
        DELETE FROM amqp.subscriptions WHERE (owner_id,token) IN
            (SELECT owner_id,token FROM amqp.subscriptions WHERE expires<=statement_timestamp()
             ORDER BY expires LIMIT 64 FOR UPDATE SKIP LOCKED);
        INSERT INTO amqp.subscriptions VALUES(p_owner,p_token,p_client,p_channel,q,
            clock_timestamp()+interval '60 seconds',p_exclusive);
        RETURN 0;
    END
    $fn$;

    CREATE FUNCTION amqp.subscription_queue(p_owner bigint,p_token bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint; until_time timestamptz;
    BEGIN
        SELECT queue_id,expires INTO q,until_time FROM amqp.subscriptions
            WHERE owner_id=p_owner AND token=p_token;
        IF NOT FOUND OR until_time<=clock_timestamp() THEN RETURN 0; END IF;
        IF until_time<=clock_timestamp()+interval '30 seconds' THEN
            PERFORM id FROM amqp.queues WHERE id=q FOR NO KEY UPDATE;
            IF NOT FOUND THEN RETURN 0; END IF;
            UPDATE amqp.subscriptions SET expires=clock_timestamp()+interval '60 seconds'
                WHERE owner_id=p_owner AND token=p_token AND expires>clock_timestamp();
            IF NOT FOUND THEN RETURN 0; END IF;
        END IF;
        RETURN q;
    END
    $fn$;

    CREATE FUNCTION amqp.clear_queue(p_name text,remove_queue boolean,unused boolean,empty_only boolean)
    RETURNS TABLE(code bigint,removed bigint) LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        host bigint;
        q bigint;
        state amqp.dispatch%ROWTYPE;
        remaining_bytes bigint;
        high_seq bigint;
        affected bigint[];
    BEGIN
        code:=0; removed:=0;
        IF remove_queue THEN
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        END IF;
        SELECT id INTO q FROM amqp.queues WHERE vhost=host AND name=p_name FOR UPDATE;
        IF NOT FOUND THEN
            IF NOT remove_queue THEN code:=404; END IF;
            RETURN NEXT; RETURN;
        END IF;
        IF remove_queue AND unused AND EXISTS(SELECT 1 FROM amqp.subscriptions
            WHERE queue_id=q AND expires>clock_timestamp()) THEN
            code:=406; RETURN NEXT; RETURN;
        END IF;
        -- Match the publish lock order (exchange before dispatch).
        IF remove_queue THEN
            PERFORM id FROM amqp.exchanges WHERE id IN
                (SELECT source FROM amqp.bindings WHERE target_queue=q) ORDER BY id FOR UPDATE;
        END IF;
        SELECT * INTO STRICT state FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        IF empty_only AND state.ready>0 THEN code:=406; RETURN NEXT; RETURN; END IF;
        IF state.ready>4294967295 THEN code:=506; RETURN NEXT; RETURN; END IF;
        removed:=state.ready;
        IF remove_queue THEN
            DELETE FROM amqp.retired WHERE (receiver,tag) IN
                (SELECT receiver,tag FROM amqp.retired WHERE expires<=statement_timestamp()
                 ORDER BY expires LIMIT 256 FOR UPDATE SKIP LOCKED);
            INSERT INTO amqp.retired
                SELECT state.lease_owner,receiver,tag,issued_ns,expires FROM amqp.outstanding
                WHERE queue_id=q AND delivery IS NOT NULL AND receiver IS NOT NULL AND expires>clock_timestamp();
            DELETE FROM amqp.outstanding WHERE queue_id=q;
            SELECT ARRAY(SELECT DISTINCT source FROM amqp.bindings WHERE target_queue=q) INTO affected;
            DELETE FROM amqp.bindings WHERE target_queue=q;
            DELETE FROM amqp.exchanges e WHERE id=ANY(affected) AND auto_delete
                AND NOT EXISTS(SELECT 1 FROM amqp.bindings WHERE source=e.id OR target_exchange=e.id);
            UPDATE amqp.exchanges SET revision=revision+1 WHERE id=ANY(affected);
            DELETE FROM amqp.dispatch WHERE queue_id=q;
            DELETE FROM amqp.queues WHERE id=q;
        ELSIF removed>0 THEN
            -- Skip the immutable ready range and discard only returned
            -- metadata. Outstanding leases remain individually settleable.
            DELETE FROM amqp.outstanding WHERE queue_id=q AND delivery IS NULL;
            SELECT max(seq) INTO high_seq FROM amqp.messages WHERE queue_id=q;
            SELECT coalesce(sum(octet_length(m.body)::bigint+octet_length(m.properties)),0)
                INTO remaining_bytes FROM amqp.outstanding o JOIN amqp.messages m
                ON m.seq=o.seq AND m.queue_id=o.queue_id WHERE o.queue_id=q;
            IF high_seq IS NULL OR remaining_bytes>state.live_bytes THEN
                RAISE EXCEPTION 'inconsistent queue storage';
            END IF;
            UPDATE amqp.dispatch SET cursor_seq=greatest(cursor_seq,high_seq),
                ready=0,live_bytes=remaining_bytes WHERE queue_id=q;
        END IF;
        RETURN NEXT;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.finish_deliveries(owner_id bigint, receiver_id bigint, last_tag bigint,
                                          many boolean, retry boolean, maximum bigint)
    RETURNS TABLE(settled bigint,oldest bigint) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        item record;
        total bigint:=0;
        matched boolean:=false;
    BEGIN
        IF receiver_id<=0 OR last_tag<0 OR (last_tag=0 AND NOT many) OR maximum<=0 THEN
            RAISE EXCEPTION 'invalid settlement';
        END IF;
        -- Serialize with deletion before deciding whether each tag is live
        -- or retired. All locks use the same increasing order as publish.
        PERFORM queue_id FROM amqp.dispatch WHERE queue_id IN
            (SELECT queue_id FROM amqp.outstanding WHERE receiver=receiver_id
             AND delivery IS NOT NULL AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag))))
            ORDER BY queue_id FOR UPDATE;
        WITH cleared AS (
            DELETE FROM amqp.retired r WHERE r.receiver=receiver_id AND r.owner_id=finish_deliveries.owner_id
                AND r.expires>clock_timestamp() AND (r.tag=last_tag OR (many AND (last_tag=0 OR r.tag<last_tag)))
            RETURNING r.tag
        ) SELECT count(*),coalesce(bool_or(tag=last_tag),false) INTO total,matched FROM cleared;
        IF total>maximum THEN RAISE EXCEPTION 'delivery limit exceeded'; END IF;
        FOR item IN SELECT queue_id,epoch,delivery,tag FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL
              AND (tag=last_tag OR (many AND (last_tag=0 OR tag<last_tag)))
            ORDER BY queue_id,tag LIMIT maximum+1
        LOOP
            IF total>=maximum OR NOT amqp.settle(item.queue_id,owner_id,item.epoch,item.delivery,retry) THEN
                RAISE EXCEPTION 'invalid delivery';
            END IF;
            UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=item.queue_id AND leased=0;
            matched:=matched OR item.tag=last_tag;
            total:=total+1;
        END LOOP;
        IF last_tag<>0 AND NOT matched THEN RAISE EXCEPTION 'unknown delivery tag'; END IF;
        settled:=total;
        -- Echo only the originating process's monotonic clock sample.
        SELECT issued_ns INTO oldest FROM amqp.outstanding
            WHERE receiver=receiver_id AND delivery IS NOT NULL ORDER BY tag LIMIT 1;
        oldest:=least(oldest,(SELECT issued_ns FROM amqp.retired WHERE receiver=receiver_id
            AND expires>clock_timestamp() ORDER BY tag LIMIT 1));
        RETURN NEXT;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.reclaim_segment(p_first bigint) RETURNS boolean
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        hi bigint;
    BEGIN
        IF current_setting('transaction_isolation') <> 'read committed' THEN
            RAISE EXCEPTION 'reclamation requires a fresh read committed snapshot';
        END IF;
        PERFORM pg_advisory_xact_lock(1634562416,2);
        SELECT end_seq INTO hi FROM amqp.segments WHERE first_seq=p_first;
        IF NOT FOUND OR (SELECT max(end_seq) FROM amqp.segments)=hi THEN RETURN false; END IF;
        LOCK TABLE ONLY amqp.messages IN ACCESS EXCLUSIVE MODE NOWAIT;
        IF (SELECT last_value FROM amqp.message_seq) < hi THEN RETURN false; END IF;
        IF EXISTS (SELECT 1 FROM amqp.outstanding WHERE seq>=p_first AND seq<hi)
           OR EXISTS (SELECT 1 FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                      WHERE m.seq>=p_first AND m.seq<hi AND (d.queue_id IS NULL OR m.seq>d.cursor_seq)) THEN
            RETURN false;
        END IF;
        EXECUTE format('DROP TABLE amqp.messages_%s',p_first);
        DELETE FROM amqp.segments WHERE first_seq=p_first;
        RETURN true;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=4;
END
$lifecycle$;
