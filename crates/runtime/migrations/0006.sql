DO $lifetime$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=6 THEN RETURN; END IF;

    -- Expired registrations are evidence of prior consumption. Only the
    -- lifetime-aware cleanup path may remove them from an auto-delete queue.
    CREATE OR REPLACE FUNCTION amqp.subscribe(p_name text,p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,p_exclusive boolean DEFAULT false)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE q bigint; automatic boolean; instant timestamptz;
    BEGIN
        SELECT t.id,t.auto_delete INTO q,automatic FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.name='/' AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        instant:=clock_timestamp();
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q
                   AND expires>instant AND (p_exclusive OR exclusive_consumer))
            THEN RETURN 403; END IF;
        IF automatic AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q)
           AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant)
            THEN RETURN 404; END IF;
        INSERT INTO amqp.subscriptions VALUES(p_owner,p_token,p_client,p_channel,q,
            instant+interval '60 seconds',p_exclusive);
        RETURN 0;
    END
    $fn$;

    -- A null owner selects a bounded batch of expired leases. Otherwise
    -- target a single consumer token or all consumers in the closing scope.
    CREATE FUNCTION amqp.unsubscribe(p_owner bigint,p_token bigint,p_client bigint,p_channel bigint,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        ids bigint[];
        q record;
        result bigint;
        removed bigint;
        remaining bigint:=maximum;
        cutoff timestamptz:=statement_timestamp();
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN
            RAISE EXCEPTION 'invalid consumer limit';
        END IF;
        IF p_owner IS NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE expires<=cutoff
                       ORDER BY expires LIMIT maximum);
        ELSIF p_token IS NOT NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE owner_id=p_owner AND token=p_token);
        ELSE
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE owner_id=p_owner AND client=p_client
                       AND (p_channel=0 OR channel=p_channel) LIMIT maximum+1);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        IF cardinality(ids)>maximum THEN RAISE EXCEPTION 'consumer limit exceeded'; END IF;

        -- Take the same locks as clear_queue before touching registrations.
        -- Never use a name observed before the lock to delete a replacement.
        IF EXISTS (SELECT 1 FROM amqp.queues WHERE id=ANY(ids) AND auto_delete) THEN
            PERFORM id FROM amqp.vhosts WHERE name='/' FOR UPDATE;
        END IF;
        FOR q IN SELECT t.id,t.name,t.auto_delete FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
                 WHERE v.name='/' AND t.id=ANY(ids) ORDER BY t.id FOR UPDATE OF t
        LOOP
            IF p_owner IS NULL THEN
                DELETE FROM amqp.subscriptions WHERE (owner_id,token) IN
                    (SELECT owner_id,token FROM amqp.subscriptions WHERE queue_id=q.id AND expires<=cutoff
                     ORDER BY expires LIMIT remaining);
            ELSIF p_token IS NOT NULL THEN
                DELETE FROM amqp.subscriptions WHERE queue_id=q.id AND owner_id=p_owner AND token=p_token;
            ELSE
                DELETE FROM amqp.subscriptions WHERE queue_id=q.id AND owner_id=p_owner AND client=p_client
                    AND (p_channel=0 OR channel=p_channel);
            END IF;
            GET DIAGNOSTICS removed = ROW_COUNT;
            remaining:=remaining-removed;
            IF remaining<0 THEN RAISE EXCEPTION 'consumer limit exceeded'; END IF;
            -- A sweep must not cascade through another batch of expired
            -- registrations. Explicit cancellation still deletes immediately.
            IF removed>0 AND q.auto_delete AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions
                    WHERE queue_id=q.id AND (p_owner IS NULL OR expires>clock_timestamp())) THEN
                SELECT code INTO STRICT result FROM amqp.clear_queue(q.name,true,true,false);
                IF result<>0 THEN RAISE EXCEPTION 'auto-delete failed'; END IF;
            END IF;
        END LOOP;
        RETURN 0;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=6;
END
$lifetime$;
