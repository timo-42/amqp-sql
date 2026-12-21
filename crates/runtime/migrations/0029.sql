-- Replace the root-only operations from earlier schema versions. Bind the
-- pool to an immutable vhost id, with root as the offline SQL default.
DO $vhosts$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=29 THEN RETURN; END IF;
    CREATE OR REPLACE FUNCTION amqp.active_vhost() RETURNS bigint LANGUAGE sql STABLE
        SET search_path=pg_catalog,pg_temp AS $fn$
        SELECT coalesce(current_setting('amqp.vhost_id',true)::bigint,
                        (SELECT id FROM amqp.vhosts WHERE name='/'))
    $fn$;
    ALTER TABLE amqp.reply_slots ADD COLUMN IF NOT EXISTS vhost bigint REFERENCES amqp.vhosts;
    UPDATE amqp.reply_slots SET vhost=(SELECT id FROM amqp.vhosts WHERE name='/') WHERE vhost IS NULL;
    ALTER TABLE amqp.reply_slots ALTER COLUMN vhost SET DEFAULT amqp.active_vhost(),
        ALTER COLUMN vhost SET NOT NULL;

    -- The declaration path already locks the host before the queue. Maintain
    -- an exact count in that transaction, including expiry and auto-delete.
    ALTER TABLE amqp.vhosts
        ADD COLUMN IF NOT EXISTS queue_count bigint NOT NULL DEFAULT 0 CHECK (queue_count>=0),
        ADD COLUMN IF NOT EXISTS max_queues bigint CHECK (max_queues BETWEEN 0 AND 4294967295);
    UPDATE amqp.vhosts v SET queue_count=(SELECT count(*) FROM amqp.queues q WHERE q.vhost=v.id);
    CREATE OR REPLACE FUNCTION amqp.count_queues() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF TG_OP='INSERT' THEN
            UPDATE amqp.vhosts SET queue_count=queue_count+1
              WHERE id=NEW.vhost AND (max_queues IS NULL OR queue_count<max_queues);
            IF NOT FOUND THEN RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506'; END IF;
        ELSE
            UPDATE amqp.vhosts SET queue_count=queue_count-1 WHERE id=OLD.vhost;
            IF NOT FOUND THEN RAISE EXCEPTION 'missing queue host'; END IF;
        END IF;
        RETURN NULL;
    END
    $fn$;
    CREATE OR REPLACE TRIGGER count_queues AFTER INSERT OR DELETE ON amqp.queues
        FOR EACH ROW EXECUTE FUNCTION amqp.count_queues();

CREATE OR REPLACE FUNCTION amqp.release_exclusive(p_owner bigint, p_client bigint, maximum bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE ids bigint[]; item record; result bigint;
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN RAISE EXCEPTION 'invalid limit'; END IF;
        IF p_owner IS NULL THEN
            ids:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost() AND exclusive_until<=statement_timestamp()
                       ORDER BY exclusive_until LIMIT 1);
        ELSE
            ids:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost() AND exclusive_owner=p_owner AND exclusive_client=p_client
                       ORDER BY id LIMIT maximum);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        PERFORM id FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        FOR item IN SELECT q.name FROM amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost
            WHERE v.id=amqp.active_vhost() AND q.id=ANY(ids) AND
              ((p_owner IS NULL AND q.exclusive_until<=statement_timestamp())
               OR (q.exclusive_owner=p_owner AND q.exclusive_client=p_client))
            ORDER BY q.id FOR UPDATE OF q
        LOOP
            SELECT code INTO STRICT result FROM amqp.clear_queue(item.name,true,false,false);
            IF result<>0 THEN RAISE EXCEPTION 'exclusive queue cleanup failed'; END IF;
        END LOOP;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.sweep_expired()
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE q bigint;
    BEGIN
        SELECT queue_id INTO q FROM amqp.dispatch WHERE vhost=amqp.active_vhost() AND head_expires<=statement_timestamp()
            ORDER BY head_expires,queue_id LIMIT 1 FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        RETURN amqp.expire_ready(q);
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.expire_queue()
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; candidates bigint[]; candidate bigint; victim text; result bigint;
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
        candidates:=ARRAY(SELECT id FROM amqp.queues
            WHERE vhost=host AND idle_until<=statement_timestamp()
            ORDER BY idle_until,id LIMIT 64);
        IF cardinality(candidates)=0 THEN RETURN 0; END IF;

        -- Lock in topology order and recheck by identity. A successful
        -- renewal, replacement or consumer registration wins the race.
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        SELECT id,name INTO candidate,victim FROM amqp.queues
            WHERE vhost=host AND id=ANY(candidates) AND idle_until<=statement_timestamp()
            ORDER BY idle_until,id LIMIT 1 FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN 0; END IF;
        SELECT code INTO STRICT result FROM amqp.clear_queue(victim,true,true,false);
        IF result<>0 THEN RAISE EXCEPTION 'idle queue cleanup failed'; END IF;
        RETURN candidate;
    END
    $function$;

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

CREATE OR REPLACE FUNCTION amqp.subscribe(p_name text, p_owner bigint, p_token bigint, p_client bigint, p_channel bigint, p_exclusive boolean DEFAULT false, p_priority bigint DEFAULT 0)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE q bigint; automatic boolean; single_mode boolean; instant timestamptz; ready timestamptz;
    BEGIN
        SELECT t.id,t.auto_delete,t.single_active INTO q,automatic,single_mode FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.id=amqp.active_vhost() AND t.name=p_name FOR NO KEY UPDATE OF t;
        IF NOT FOUND THEN RETURN 404; END IF;
        IF single_mode AND p_exclusive THEN RETURN 403; END IF;
        instant:=clock_timestamp();
        IF EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q
                   AND expires>instant AND (p_exclusive OR exclusive_consumer))
            THEN RETURN 403; END IF;
        IF automatic AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q)
           AND NOT EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant)
            THEN RETURN 404; END IF;
        -- A sole consumer needs only the ordinary registration lease.
        -- On contention, bound its advantage even if its broker has stalled.
        ready:='infinity';
        IF NOT single_mode AND EXISTS (SELECT 1 FROM amqp.subscriptions WHERE queue_id=q AND expires>instant) THEN
            ready:=instant+interval '2 seconds';
            UPDATE amqp.subscriptions SET ready_until=ready WHERE queue_id=q
                AND expires>instant AND ready_until='infinity';
        END IF;
        INSERT INTO amqp.subscriptions(owner_id,token,client,channel,queue_id,expires,exclusive_consumer,priority,ready_until,last_turn)
            VALUES(p_owner,p_token,p_client,p_channel,q,
            instant+interval '60 seconds',p_exclusive,p_priority,ready,
            CASE WHEN single_mode THEN nextval('amqp.consumer_turn') ELSE 0 END);
        UPDATE amqp.queues SET idle_until=NULL WHERE id=q AND idle_until IS NOT NULL;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.topology(op text, exchange_name text, exchange_kind text, queue_name text, binding_key bytea, flags bigint, exchange_limit bigint, binding_limit bigint, args bytea DEFAULT '\x'::bytea)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        host bigint;
        src amqp.exchanges%ROWTYPE;
        dest bigint;
    BEGIN
        -- Serialize capacity checks with mutation within this vhost.
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        SELECT * INTO src FROM amqp.exchanges WHERE vhost=host AND name=exchange_name FOR UPDATE;
        IF op='declare' THEN
            IF (flags & 1)<>0 THEN RETURN CASE WHEN FOUND THEN 0 ELSE 404 END; END IF;
            IF FOUND THEN
                IF src.kind<>exchange_kind OR src.durable<>((flags & 2)<>0)
                   OR src.auto_delete<>((flags & 4)<>0) OR src.internal<>((flags & 8)<>0)
                   OR src.arguments<>args THEN RETURN 406; END IF;
            ELSE
                IF exchange_name LIKE 'amq.%' THEN RETURN 403; END IF;
                IF (SELECT count(*) FROM amqp.exchanges WHERE vhost=host)>=exchange_limit THEN RETURN 506; END IF;
                IF args IS NULL OR octet_length(args)>255 OR convert_from(args,'UTF8') IS NULL THEN
                    RETURN 406;
                END IF;
                -- A lookup that observed a missing alternate must fail validation
                -- if the target appears before the final publish transaction.
                UPDATE amqp.exchanges SET revision=revision+1 WHERE vhost=host
                    AND arguments<>''::bytea AND arguments=convert_to(exchange_name,'UTF8');
                INSERT INTO amqp.exchanges(vhost,name,kind,durable,auto_delete,internal,arguments)
                    VALUES(host,exchange_name,exchange_kind,(flags & 2)<>0,(flags & 4)<>0,(flags & 8)<>0,args);
            END IF;
            RETURN 0;
        END IF;
        IF exchange_name='' THEN RETURN 403; END IF;
        IF op='delete' THEN
            IF src.id IS NULL THEN RETURN 0; END IF;
            IF (flags & 1)<>0 AND EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id)
                THEN RETURN 406; END IF;
            UPDATE amqp.exchanges SET revision=revision+1 WHERE id IN
                (SELECT source FROM amqp.bindings WHERE target_exchange=src.id AND source<>src.id);
            DELETE FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id;
            DELETE FROM amqp.exchanges WHERE id=src.id;
            RETURN 0;
        END IF;
        IF src.id IS NULL THEN RETURN 404; END IF;
        IF src.kind<>'headers' AND args<>''::bytea THEN RETURN 540; END IF;
        IF op IN ('link','unlink') THEN
            IF queue_name='' THEN RETURN 403; END IF;
            SELECT id INTO dest FROM amqp.exchanges WHERE vhost=host AND name=queue_name;
        ELSE
            SELECT id INTO dest FROM amqp.queues WHERE vhost=host AND name=queue_name;
        END IF;
        IF dest IS NULL THEN RETURN 404; END IF;
        IF op IN ('bind','link') THEN
            IF EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id
                       AND (CASE WHEN op='link' THEN target_exchange ELSE target_queue END)=dest
                       AND routing_key=binding_key AND arguments=args) THEN RETURN 0; END IF;
            IF (SELECT count(*) FROM amqp.bindings WHERE vhost=host)>=binding_limit THEN RETURN 506; END IF;
            INSERT INTO amqp.bindings(vhost,source,target_queue,target_exchange,routing_key,arguments)
                VALUES(host,src.id,CASE WHEN op='bind' THEN dest END,CASE WHEN op='link' THEN dest END,binding_key,args);
        ELSIF op IN ('unbind','unlink') THEN
            DELETE FROM amqp.bindings WHERE source=src.id
                AND (CASE WHEN op='unlink' THEN target_exchange ELSE target_queue END)=dest
                AND routing_key=binding_key AND arguments=args;
            IF NOT FOUND THEN RETURN 0; END IF;
            IF src.auto_delete AND NOT EXISTS (SELECT 1 FROM amqp.bindings WHERE source=src.id OR target_exchange=src.id) THEN
                DELETE FROM amqp.exchanges WHERE id=src.id;
                RETURN 0;
            END IF;
        ELSE
            RAISE EXCEPTION 'invalid topology request';
        END IF;
        UPDATE amqp.exchanges SET revision=revision+1 WHERE id=src.id;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.publish_named(sender bigint, sequence_number bigint, targets bigint[], source_id bigint, expected_revision bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, p_ttl bigint DEFAULT '-1'::integer, p_absolute bigint DEFAULT '-1'::integer, p_priority bigint DEFAULT 0)
 RETURNS boolean
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    BEGIN
        PERFORM id FROM amqp.exchanges WHERE vhost=amqp.active_vhost() AND id=source_id AND revision=expected_revision
            AND NOT internal AND convert_to(name,'UTF8')=exchange_name FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,targets,exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.publish_graph(sender bigint, sequence_number bigint, targets bigint[], versions bigint[], exchange_name bytea, routing_key bytea, properties bytea, body bytea, p_ttl bigint DEFAULT '-1'::integer, p_absolute bigint DEFAULT '-1'::integer, p_priority bigint DEFAULT 0)
 RETURNS boolean
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; matched bigint;
    BEGIN
        IF cardinality(versions)=2 THEN
            RETURN amqp.publish_named(sender,sequence_number,targets,versions[1],versions[2],
                                      exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
        END IF;
        IF versions IS NULL OR cardinality(versions)<4 OR cardinality(versions)%2<>0 THEN
            RAISE EXCEPTION 'invalid routing snapshot';
        END IF;
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR SHARE;
        SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
            JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
            WHERE i<>1 OR (NOT e.internal AND convert_to(e.name,'UTF8')=exchange_name);
        IF matched<>cardinality(versions)/2 THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,ARRAY(SELECT DISTINCT q FROM unnest(targets) q),
                            exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
    END
    $function$;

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
                CASE WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END,p_path
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0 OR p_absolute>=0
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        IF p_path IS NULL THEN UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher; END IF;
        RETURN cardinality(accepted)=targets;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.forward_letter(item bigint, targets bigint[], versions bigint[], names text[], props bytea, rank bigint, capacity bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; letter record; matched bigint; path text[]; selected bigint[];
    BEGIN
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR SHARE;
        SELECT l.queue_id,l.reason,q.name,s.exchange_name,coalesce(s.routing_key,m.routing_key) AS key,
               m.body,m.death_path INTO letter
          FROM amqp.dead_letters l JOIN amqp.dead_sources s ON s.queue_id=l.queue_id
          JOIN amqp.queues q ON q.id=l.queue_id JOIN amqp.messages m ON m.seq=l.seq
          WHERE l.seq=item AND q.vhost=host AND abs(m.queue_id)=q.id FOR UPDATE OF l;
        IF NOT FOUND THEN RETURN 0; END IF;
        IF letter.exchange_name='' THEN
            targets:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=host AND name=ANY(names));
        ELSE
            IF versions IS NULL OR cardinality(versions)<2 OR cardinality(versions)%2<>0 THEN RETURN 0; END IF;
            SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
                JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
                WHERE i<>1 OR e.name=letter.exchange_name;
            IF matched<>cardinality(versions)/2 THEN RETURN 0; END IF;
        END IF;
        IF coalesce(cardinality(targets),0)=0 THEN RETURN 0; END IF;
        path:=CASE WHEN letter.reason='rejected' THEN '{}'::text[]
                   ELSE array_append(coalesce(letter.death_path,'{}'::text[]),letter.name) END;
        selected:=ARRAY(SELECT id FROM amqp.queues WHERE vhost=host AND id=ANY(targets) AND NOT name=ANY(path));
        IF cardinality(path)<=16 AND cardinality(selected)>0 THEN
            IF octet_length(props)::bigint+octet_length(letter.body)>capacity THEN RETURN 0; END IF;
            PERFORM amqp.publish(0,item,selected,convert_to(letter.exchange_name,'UTF8'),letter.key,
                                 props,letter.body,-1,-1,rank,path);
        END IF;
        DELETE FROM amqp.dead_letters WHERE seq=item;
        UPDATE amqp.dead_sources SET pending=pending-1 WHERE queue_id=letter.queue_id;
        RETURN 1;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text, p_durable boolean, p_auto boolean, p_limit bigint, p_leased bigint, p_owner bigint, p_client bigint, p_exclusive boolean, p_passive boolean, p_max bigint, p_length bigint DEFAULT '-1'::integer, p_bytes bigint DEFAULT '-1'::integer, p_overflow bigint DEFAULT '-1'::integer, p_ttl bigint DEFAULT '-1'::integer, p_expires bigint DEFAULT '-1'::integer, p_single boolean DEFAULT false, p_priority bigint DEFAULT 0, p_delivery_limit bigint DEFAULT '-2'::integer, p_dlx text DEFAULT NULL::text, p_dead_key bytea DEFAULT NULL::bytea, p_timeout bigint DEFAULT NULL::bigint)
 RETURNS TABLE(qname text, ready_count bigint, qid bigint, consumers bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_timeout NOT BETWEEN 1 AND 4294967295 THEN RAISE EXCEPTION 'invalid consumer timeout'; END IF;
        IF octet_length(p_dlx)>255 OR octet_length(p_dead_key)>255
           OR (p_dlx IS NULL AND (p_dead_key IS NOT NULL OR p_overflow=2)) THEN
            RAISE EXCEPTION 'invalid dead letter arguments';
        END IF;
        IF p_delivery_limit IS NULL OR p_delivery_limit NOT BETWEEN -2 AND 2147483647 THEN
            RAISE EXCEPTION 'invalid delivery limit';
        END IF;
        IF p_priority IS NULL OR p_priority NOT BETWEEN 0 AND 255 THEN
            RAISE EXCEPTION 'invalid max priority';
        END IF;
        IF p_single IS NULL THEN RAISE EXCEPTION 'missing single active flag'; END IF;
        IF p_expires IS NULL OR (p_expires<>-1 AND p_expires NOT BETWEEN 1 AND 9007199254740991) THEN
            RAISE EXCEPTION 'invalid queue expiry';
        END IF;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 OR p_length IS NULL OR p_bytes IS NULL OR p_overflow IS NULL
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 2 THEN
            RAISE EXCEPTION 'invalid length arguments';
        END IF;
        IF p_length>=0 OR p_bytes>=0 OR p_overflow>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow);
        END IF;
        IF p_ttl>=0 OR p_expires>=0 THEN
            args:=int8send(p_length)||int8send(p_bytes)||int8send(p_overflow)||int8send(p_ttl);
        END IF;
        IF p_expires>=0 THEN args:=args||int8send(p_expires); END IF;
        -- Existing argument encodings have lengths divisible by eight.
        IF p_single THEN args:=args||boolsend(true); END IF;
        -- A two-byte suffix is distinct from the optional single active flag.
        IF p_priority>0 THEN args:=args||int2send(p_priority::smallint); END IF;
        -- Four-byte suffix is distinct from the existing 0..3 byte suffixes.
        IF p_delivery_limit<>-2 THEN args:=args||int4send(p_delivery_limit::int); END IF;
        qname:=CASE WHEN p_name='' AND NOT p_passive THEN 'amq.gen-'||gen_random_uuid()::text ELSE p_name END;
        PERFORM amqp.queue_access(qname,p_owner,p_client,CASE WHEN p_passive THEN 'passive' ELSE 'declare' END);
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND EXISTS (SELECT 1 FROM amqp.vhosts WHERE id=host
                    AND queue_count>=least(p_max,max_queues)) THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,args,p_limit,p_leased);
            IF owned IS NULL AND p_timeout IS NOT NULL THEN
                UPDATE amqp.queues SET consumer_timeout=p_timeout WHERE id=qid;
            ELSIF owned IS NOT NULL AND
                (SELECT consumer_timeout FROM amqp.queues WHERE id=qid) IS DISTINCT FROM p_timeout THEN
                RAISE EXCEPTION 'queue declaration mismatch';
            END IF;
            IF owned IS NULL AND p_dlx IS NOT NULL THEN
                INSERT INTO amqp.dead_sources(queue_id,exchange_name,routing_key,capacity)
                    VALUES(qid,p_dlx,p_dead_key,p_leased);
                UPDATE amqp.dispatch SET has_dlx=true,reject_dlx=p_overflow=2 WHERE queue_id=qid;
            ELSIF owned IS NOT NULL AND (
                (SELECT exchange_name FROM amqp.dead_sources WHERE queue_id=qid) IS DISTINCT FROM p_dlx
                OR (SELECT routing_key FROM amqp.dead_sources WHERE queue_id=qid) IS DISTINCT FROM p_dead_key
            ) THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF owned IS NULL AND p_single THEN
                UPDATE amqp.queues SET single_active=true WHERE id=qid;
            END IF;
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_ttl>=0 OR p_priority>0 OR p_delivery_limit<>-2) THEN
                UPDATE amqp.dispatch SET
                    delivery_limit=nullif(p_delivery_limit,-2),
                    priority_heads=CASE WHEN p_priority>0 THEN array_fill(NULL::bigint,ARRAY[p_priority::int+1]) END,
                    message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow>=1
                    WHERE queue_id=qid;
            END IF;
            IF p_expires>0 THEN
                UPDATE amqp.queues SET idle_ms=p_expires,
                    idle_until=clock_timestamp()+p_expires*interval '1 millisecond'
                    WHERE id=qid AND (idle_ms IS NULL OR idle_until IS NOT NULL);
            END IF;
            IF p_exclusive AND owned IS NULL THEN
                UPDATE amqp.queues SET exclusive_owner=p_owner,exclusive_client=p_client,
                    exclusive_until=clock_timestamp()+interval '60 seconds' WHERE id=qid;
            END IF;
        END IF;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=qid AND head_expires<=clock_timestamp()) THEN
            PERFORM amqp.expire_ready(qid);
        END IF;
        SELECT ready INTO STRICT ready_count FROM amqp.dispatch WHERE queue_id=qid;
        SELECT count(*) INTO consumers FROM amqp.subscriptions WHERE queue_id=qid AND expires>statement_timestamp();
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
        pinned bigint;
        winner record;
        single_mode boolean;
        instant timestamptz;
    BEGIN
        code:=0;
        receiver:=receiver_id;
        SELECT t.id,t.single_active,coalesce(t.consumer_timeout,p_default_ms) INTO q,single_mode,timeout_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
            WHERE v.id=amqp.active_vhost() AND t.name=qname;
        IF NOT FOUND THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF p_token IS NOT NULL THEN
            -- Serialize selection with the claim. An active lease makes
            -- subscribers on other dispatchers ineligible until release.
            SELECT CASE WHEN lease_until>clock_timestamp() THEN lease_owner END
                INTO STRICT pinned FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
            IF pinned IS NOT NULL AND pinned<>owner_id THEN RETURN NEXT; RETURN; END IF;
            instant:=clock_timestamp();
            IF single_mode THEN
                -- Never skip a live active consumer for lack of credit.
                SELECT s.owner_id,s.token,s.priority,s.ready_until INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant
                    ORDER BY s.last_turn LIMIT 1;
            ELSE
                SELECT s.owner_id,s.token,s.priority,s.ready_until INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                        AND (pinned IS NULL OR s.owner_id=pinned)
                    ORDER BY s.priority DESC,s.last_turn,s.owner_id,s.token LIMIT 1;
            END IF;
            IF NOT FOUND OR winner.owner_id<>owner_id OR winner.token<>p_token
               OR winner.ready_until<=instant THEN
                RETURN NEXT; RETURN;
            END IF;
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
        SELECT * INTO item FROM amqp.claim(q,owner_id,fence,automatic);
        IF FOUND THEN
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

CREATE OR REPLACE FUNCTION amqp.clear_queue(p_name text, remove_queue boolean, unused boolean, empty_only boolean)
 RETURNS TABLE(code bigint, removed bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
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
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        ELSE
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE id=amqp.active_vhost();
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
                SELECT state.lease_owner,receiver,tag,issued_ns,expires,deadline_ns FROM amqp.outstanding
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
    $function$;

CREATE OR REPLACE FUNCTION amqp.unsubscribe_queue(p_owner bigint, p_token bigint, p_client bigint, p_channel bigint, maximum bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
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
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE queue_id IN (SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost()) AND expires<=cutoff
                       ORDER BY expires LIMIT maximum);
        ELSIF p_token IS NOT NULL THEN
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE queue_id IN (SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost()) AND owner_id=p_owner AND token=p_token);
        ELSE
            ids:=ARRAY(SELECT queue_id FROM amqp.subscriptions WHERE queue_id IN (SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost()) AND owner_id=p_owner AND client=p_client
                       AND (p_channel=0 OR channel=p_channel) LIMIT maximum+1);
        END IF;
        IF cardinality(ids)=0 THEN RETURN 0; END IF;
        IF cardinality(ids)>maximum THEN RAISE EXCEPTION 'consumer limit exceeded'; END IF;

        -- Take the same locks as clear_queue before touching registrations.
        -- Never use a name observed before the lock to delete a replacement.
        IF EXISTS (SELECT 1 FROM amqp.queues WHERE id=ANY(ids) AND auto_delete) THEN
            PERFORM id FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR UPDATE;
        END IF;
        FOR q IN SELECT t.id,t.name,t.auto_delete,t.idle_ms FROM amqp.queues t JOIN amqp.vhosts v ON v.id=t.vhost
                 WHERE v.id=amqp.active_vhost() AND t.id=ANY(ids) ORDER BY t.id FOR UPDATE OF t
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
            ELSIF removed>0 AND q.idle_ms IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM amqp.subscriptions WHERE queue_id=q.id) THEN
                -- Start a full idle period after the last cancellation or
                -- after collecting the last batch of abandoned registrations.
                UPDATE amqp.queues SET idle_until=clock_timestamp()+q.idle_ms*interval '1 millisecond'
                    WHERE id=q.id;
            END IF;
        END LOOP;
        RETURN 0;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.unsubscribe(p_owner bigint, p_token bigint, p_client bigint, p_channel bigint, maximum bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    BEGIN
        IF maximum IS NULL OR maximum<1 OR maximum>4294967295 THEN RAISE EXCEPTION 'invalid consumer limit'; END IF;
        IF p_owner IS NULL THEN
            DELETE FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND (owner_id,token) IN (
                SELECT owner_id,token FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND expires<=statement_timestamp()
                ORDER BY expires LIMIT maximum FOR UPDATE SKIP LOCKED);
        ELSIF p_token IS NOT NULL THEN
            DELETE FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND owner_id=p_owner AND token=p_token;
            IF FOUND THEN RETURN 0; END IF;
        ELSE
            DELETE FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND owner_id=p_owner AND client=p_client
                AND (p_channel=0 OR channel=p_channel);
        END IF;
        RETURN amqp.unsubscribe_queue(p_owner,p_token,p_client,p_channel,maximum);
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.offer_replies(names text[], props bytea, payload bytea, ttl bigint, absolute_ms bigint)
 RETURNS boolean
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE dest text; item bigint; routed boolean:=false; instant timestamptz:=clock_timestamp();
    BEGIN
        IF cardinality(names)>17 THEN RAISE EXCEPTION 'too many reply destinations'; END IF;
        FOR dest IN SELECT DISTINCT k FROM unnest(names) k WHERE starts_with(k,'amq.rabbitmq.reply-to.') ORDER BY k
        LOOP
            routed:=true;
            IF ttl=0 OR (absolute_ms>=0 AND absolute_ms<=extract(epoch FROM instant)*1000) THEN CONTINUE; END IF;
            -- Do not wait on a busy requester or overwrite an in-flight reply.
            PERFORM 1 FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND address=dest AND expires>instant
                AND (pending IS NULL OR until_time<=instant) FOR UPDATE SKIP LOCKED;
            IF NOT FOUND THEN CONTINUE; END IF;
            item:=nextval('amqp.message_seq');
            INSERT INTO amqp.reply_log VALUES(item,props,payload);
            UPDATE amqp.reply_slots SET pending=item,until_time=least(
                instant+interval '2 seconds',
                instant+least(nullif(ttl,-1),2000)*interval '1 millisecond',
                CASE WHEN absolute_ms>=0 AND absolute_ms<extract(epoch FROM instant)*1000+2000
                     THEN to_timestamp(absolute_ms/1000.0) END)
                WHERE vhost=amqp.active_vhost() AND address=dest;
        END LOOP;
        RETURN routed;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.take_reply(p_owner bigint, p_token bigint, capacity bigint, frame_limit bigint)
 RETURNS TABLE(code bigint, destination bytea, props bytea, payload bytea)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE s amqp.reply_slots; instant timestamptz:=clock_timestamp();
    BEGIN
        code:=0;
        SELECT * INTO s FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND owner_id=p_owner AND token=p_token;
        IF NOT FOUND OR s.expires<=instant THEN code:=404; RETURN NEXT; RETURN; END IF;
        IF s.pending IS NOT NULL THEN
            UPDATE amqp.reply_slots SET pending=NULL,until_time=NULL,expires=instant+interval '60 seconds'
                WHERE owner_id=p_owner AND token=p_token AND pending=s.pending AND expires>instant;
            IF FOUND AND s.until_time>instant THEN
                SELECT properties,body INTO props,payload FROM amqp.reply_log
                    WHERE seq=s.pending AND octet_length(properties)::bigint+20<=frame_limit
                    AND octet_length(properties)::bigint+octet_length(body)<=capacity;
                IF FOUND THEN destination:=convert_to(s.address,'UTF8'); END IF;
            END IF;
        ELSIF s.expires<=instant+interval '30 seconds' THEN
            UPDATE amqp.reply_slots SET expires=instant+interval '60 seconds'
                WHERE owner_id=p_owner AND token=p_token AND expires>instant;
        END IF;
        RETURN NEXT;
    END
    $function$;

CREATE OR REPLACE FUNCTION amqp.tx_publish(targets bigint[], versions bigint[], exchange_name bytea, routing_key bytea, props bytea, payload bytea, ttl bigint, priority bigint, names text[], absolute_ms bigint DEFAULT '-1'::integer)
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE sender bigint; accepted boolean;
    BEGIN
        INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts WHERE id=amqp.active_vhost() RETURNING id INTO STRICT sender;
        IF exchange_name=''::bytea THEN
            accepted:=amqp.publish(sender,1,targets,exchange_name,routing_key,props,payload,ttl,absolute_ms,priority);
            PERFORM amqp.offer_replies(names,props,payload,ttl,absolute_ms);
        ELSE
            accepted:=amqp.publish_graph(sender,1,targets,versions,exchange_name,routing_key,props,payload,ttl,absolute_ms,priority);
        END IF;
        IF accepted IS DISTINCT FROM true THEN RAISE EXCEPTION 'transaction publish rejected'; END IF;
        DELETE FROM amqp.publishers WHERE id=sender;
        RETURN 0;
    END
    $function$;

    UPDATE amqp.schema_version SET version=29;
END
$vhosts$;
