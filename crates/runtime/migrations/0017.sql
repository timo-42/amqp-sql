DO $priority$
DECLARE segment bigint; prepared bigint:=0;
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=17 THEN RETURN; END IF;
    -- One cached unread head per level. NULL array means ordinary FIFO.
    ALTER TABLE amqp.dispatch ADD COLUMN priority_cutoff bigint, ADD COLUMN priority_heads bigint[]
        CHECK (cardinality(priority_heads) BETWEEN 2 AND 256);
    ALTER TABLE amqp.messages ADD COLUMN priority bigint;
    ALTER TABLE amqp.outstanding ADD COLUMN priority bigint CHECK (priority BETWEEN 0 AND 255);
    CREATE INDEX returned_priority ON amqp.outstanding(queue_id,priority DESC,seq)
        WHERE delivery IS NULL AND priority IS NOT NULL;

    -- Historical ranges cannot receive priority entries. Avoid scanning
    -- their bodies during upgrade. New partitions inherit the index.
    CREATE INDEX messages_priority ON ONLY amqp.messages(queue_id,priority,seq)
        WHERE priority IS NOT NULL;
    FOR segment IN SELECT first_seq FROM amqp.segments
        WHERE end_seq>(SELECT last_value FROM amqp.message_seq) ORDER BY first_seq LIMIT 65
    LOOP
        prepared:=prepared+1;
        IF prepared>64 THEN
            RAISE EXCEPTION 'too many prepared segments';
        END IF;
        EXECUTE format('CREATE INDEX priority_%s ON amqp.messages_%s(queue_id,priority,seq) WHERE priority IS NOT NULL',segment,segment);
        EXECUTE format('ALTER INDEX amqp.messages_priority ATTACH PARTITION amqp.priority_%s',segment);
    END LOOP;

    DROP FUNCTION amqp.open_queue;
    CREATE OR REPLACE FUNCTION amqp.open_queue(p_name text,p_durable boolean,p_auto boolean,p_limit bigint,
        p_leased bigint,p_owner bigint,p_client bigint,p_exclusive boolean,p_passive boolean,p_max bigint,
        p_length bigint DEFAULT -1,p_bytes bigint DEFAULT -1,p_overflow bigint DEFAULT -1,
        p_ttl bigint DEFAULT -1,p_expires bigint DEFAULT -1,p_single boolean DEFAULT false,p_priority bigint DEFAULT 0)
    RETURNS TABLE(qname text,ready_count bigint,qid bigint,consumers bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; owned boolean; args bytea:=''::bytea;
    BEGIN
        IF p_priority IS NULL OR p_priority NOT BETWEEN 0 AND 255 THEN
            RAISE EXCEPTION 'invalid max priority';
        END IF;
        IF p_single IS NULL THEN RAISE EXCEPTION 'missing single active flag'; END IF;
        IF p_expires IS NULL OR (p_expires<>-1 AND p_expires NOT BETWEEN 1 AND 9007199254740991) THEN
            RAISE EXCEPTION 'invalid queue expiry';
        END IF;
        IF p_ttl IS NULL OR p_ttl NOT BETWEEN -1 AND 9007199254740991 OR p_length IS NULL OR p_bytes IS NULL OR p_overflow IS NULL
           OR p_length < -1 OR p_bytes < -1 OR p_overflow NOT BETWEEN -1 AND 1 THEN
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
        qname:=CASE WHEN p_name='' AND NOT p_passive THEN 'amq.gen-'||gen_random_uuid()::text ELSE p_name END;
        PERFORM amqp.queue_access(qname,p_owner,p_client,CASE WHEN p_passive THEN 'passive' ELSE 'declare' END);
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/';
        SELECT id,exclusive_owner IS NOT NULL INTO qid,owned FROM amqp.queues WHERE vhost=host AND name=qname;
        IF NOT p_passive THEN
            IF qid IS NOT NULL AND owned<>p_exclusive THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
            IF qid IS NULL AND (SELECT count(*) FROM amqp.queues WHERE vhost=host)>=p_max THEN
                RAISE EXCEPTION 'queue limit' USING ERRCODE='AQ506';
            END IF;
            qid:=amqp.declare_queue(host,qname,p_durable,p_auto,args,p_limit,p_leased);
            IF owned IS NULL AND p_single THEN
                UPDATE amqp.queues SET single_active=true WHERE id=qid;
            END IF;
            IF owned IS NULL AND (p_length>=0 OR p_bytes>=0 OR p_ttl>=0 OR p_priority>0) THEN
                UPDATE amqp.dispatch SET
                    priority_heads=CASE WHEN p_priority>0 THEN array_fill(NULL::bigint,ARRAY[p_priority::int+1]) END,
                    message_ttl=nullif(p_ttl,-1),max_length=nullif(p_length,-1),max_bytes=nullif(p_bytes,-1),
                    ready_bytes=CASE WHEN p_bytes>=0 THEN 0 END,reject_publish=p_overflow=1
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
    $fn$;


    -- Called under the dispatch lock. For equal priority the oldest
    -- returned sequence precedes every unread entry at that level.
    CREATE FUNCTION amqp.priority_head(d amqp.dispatch)
    RETURNS TABLE(chosen bigint,returned boolean,level bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE top_level bigint; cutoff bigint:=d.priority_cutoff;
    BEGIN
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
    $fn$;

    CREATE FUNCTION amqp.advance_priority(d amqp.dispatch,chosen bigint,level bigint)
    RETURNS bigint[] LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE following bigint;
    BEGIN
        SELECT m.seq INTO following FROM amqp.messages m WHERE m.queue_id=d.queue_id
            AND m.priority=level AND m.seq>chosen ORDER BY m.seq LIMIT 1;
        d.priority_heads[level+1]:=following;
        RETURN d.priority_heads;
    END
    $fn$;

    -- Publish increases ready with unchanged lease count. Requeue and
    -- takeover always decrease leased, and never append a new message.
    CREATE FUNCTION amqp.priority_append() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE level bigint; appended bigint;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.priority_cutoff:=NULL;
            NEW.priority_heads:=array_fill(NULL::bigint,ARRAY[cardinality(NEW.priority_heads)]);
        ELSIF NEW.ready>OLD.ready AND NEW.leased=OLD.leased THEN
            SELECT priority,seq INTO STRICT level,appended FROM amqp.messages
                WHERE queue_id=NEW.queue_id ORDER BY seq DESC LIMIT 1;
            IF level IS NULL OR level NOT BETWEEN 0 AND cardinality(NEW.priority_heads)-1 THEN
                RAISE EXCEPTION 'invalid priority';
            END IF;
            IF NEW.priority_heads[level+1] IS NULL THEN NEW.priority_heads[level+1]:=appended; END IF;
        END IF;
        RETURN NEW;
    END
    $fn$;
    -- Runs before trim_ready and update_head_expiry in trigger name order.
    CREATE TRIGGER priority_append BEFORE UPDATE OF ready ON amqp.dispatch
        FOR EACH ROW WHEN (NEW.priority_heads IS NOT NULL) EXECUTE FUNCTION amqp.priority_append();

    CREATE OR REPLACE FUNCTION amqp.trim_ready() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE chosen bigint; returned boolean; level bigint; body_size bigint; stored_size bigint;
    BEGIN
        IF NEW.ready=0 THEN
            IF NEW.max_bytes IS NOT NULL THEN NEW.ready_bytes:=0; END IF;
            RETURN NEW;
        END IF;
        IF NEW.reject_publish OR NEW.ready<=OLD.ready THEN RETURN NEW; END IF;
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

    CREATE OR REPLACE FUNCTION amqp.update_head_expiry() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE returned bigint;
    BEGIN
        IF NEW.ready=0 THEN
            NEW.head_expires:=NULL;
            NEW.has_expiry:=NEW.leased>0;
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
        RETURN NEW;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.expire_ready(q bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE d amqp.dispatch%ROWTYPE; removed bigint:=0; chosen bigint; level bigint;
            returned boolean; deadline timestamptz; body_size bigint; stored_size bigint;
    BEGIN
        SELECT * INTO STRICT d FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        FOR step IN 1..64 LOOP
            EXIT WHEN d.ready=0;
            IF d.priority_heads IS NOT NULL THEN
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
    $fn$;

    DROP FUNCTION amqp.publish_graph, amqp.publish_named, amqp.publish;
    CREATE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1,p_priority bigint DEFAULT 0)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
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
        SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
            WHERE id=p_publisher FOR UPDATE;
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
        instant:=clock_timestamp();
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body,expires_at,absolute_ms,priority)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body,
                least(absolute_deadline,instant+least(message_ttl,nullif(p_ttl,-1))*interval '1 millisecond'),
                nullif(p_absolute,-1),
                CASE WHEN priority_heads IS NOT NULL THEN least(p_priority,cardinality(priority_heads)-1) END
            FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1,live_bytes=live_bytes+bytes,ready_bytes=ready_bytes+body_size,
            has_expiry=has_expiry OR message_ttl IS NOT NULL OR p_ttl>=0 OR p_absolute>=0
            WHERE queue_id=ANY(accepted) AND vhost=host;
        IF EXISTS(SELECT 1 FROM amqp.dispatch WHERE queue_id=ANY(accepted) AND live_bytes>byte_limit) THEN
            RAISE EXCEPTION 'queue unavailable or full';
        END IF;
        UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher;
        RETURN cardinality(accepted)=targets;
    END
    $fn$;

    CREATE FUNCTION amqp.publish_named(sender bigint, sequence_number bigint, targets bigint[],
                  source_id bigint, expected_revision bigint, exchange_name bytea,
                  routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1,p_priority bigint DEFAULT 0)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        PERFORM id FROM amqp.exchanges WHERE id=source_id AND revision=expected_revision
            AND NOT internal AND convert_to(name,'UTF8')=exchange_name FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,targets,exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
    END
    $fn$;

    CREATE FUNCTION amqp.publish_graph(sender bigint, sequence_number bigint, targets bigint[],
                  versions bigint[], exchange_name bytea, routing_key bytea, properties bytea, body bytea,p_ttl bigint DEFAULT -1,p_absolute bigint DEFAULT -1,p_priority bigint DEFAULT 0)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE host bigint; matched bigint;
    BEGIN
        IF cardinality(versions)=2 THEN
            RETURN amqp.publish_named(sender,sequence_number,targets,versions[1],versions[2],
                                      exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
        END IF;
        IF versions IS NULL OR cardinality(versions)<4 OR cardinality(versions)%2<>0 THEN
            RAISE EXCEPTION 'invalid routing snapshot';
        END IF;
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name='/' FOR SHARE;
        SELECT count(*) INTO matched FROM generate_series(1,cardinality(versions),2) i
            JOIN amqp.exchanges e ON e.id=versions[i] AND e.revision=versions[i+1] AND e.vhost=host
            WHERE i<>1 OR (NOT e.internal AND convert_to(e.name,'UTF8')=exchange_name);
        IF matched<>cardinality(versions)/2 THEN RAISE EXCEPTION 'stale routing snapshot'; END IF;
        RETURN amqp.publish(sender,sequence_number,ARRAY(SELECT DISTINCT q FROM unnest(targets) q),
                            exchange_name,routing_key,properties,body,p_ttl,p_absolute,p_priority);
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea,ttl_left bigint,absolute_ms bigint)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint; level bigint;
        bytes bigint := 0;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.head_expires<=clock_timestamp() THEN
            PERFORM amqp.expire_ready(p_queue);
            state:=amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        END IF;
        IF state.ready=0 THEN RETURN; END IF;
        IF state.head_expires IS NOT NULL THEN
            ttl_left:=least(4294967295,ceil(extract(epoch FROM state.head_expires-clock_timestamp())*1000))::bigint;
            IF ttl_left<=0 THEN RETURN; END IF;
        END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        IF state.priority_heads IS NOT NULL THEN
            SELECT * INTO STRICT chosen,redelivered,level FROM amqp.priority_head(state);
            IF state.priority_cutoff IS NULL OR chosen>state.priority_cutoff THEN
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
        IF p_auto_ack THEN
            IF redelivered THEN
                DELETE FROM amqp.outstanding WHERE queue_id=p_queue AND seq=chosen;
            END IF;
            bytes := octet_length(properties)::bigint + octet_length(body);
        ELSE
            state.leased := state.leased+1;
            delivery_id := nextval('amqp.delivery_id');
            IF redelivered THEN
                UPDATE amqp.outstanding SET delivery=delivery_id,epoch=p_epoch
                    WHERE queue_id=p_queue AND seq=chosen;
            ELSE
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,delivery,body_bytes,priority)
                    VALUES(p_queue,chosen,p_epoch,delivery_id,octet_length(body),level);
            END IF;
        END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET priority_cutoff=state.priority_cutoff,
            priority_heads=state.priority_heads,cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            ready_bytes=ready_bytes-octet_length(body),live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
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
                      WHERE m.seq>=p_first AND m.seq<hi AND (d.queue_id IS NULL OR CASE WHEN m.priority IS NULL THEN m.seq>d.cursor_seq
                            ELSE m.seq>=d.priority_heads[m.priority+1] END)) THEN
            RETURN false;
        END IF;
        EXECUTE format('DROP TABLE amqp.messages_%s',p_first);
        DELETE FROM amqp.segments WHERE first_seq=p_first;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.maintain_segments(after_seq bigint) RETURNS bigint
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET lock_timeout = '10ms' AS $fn$
    DECLARE
        high_water bigint;
        candidate amqp.segments%ROWTYPE;
    BEGIN
        -- Read the frontier after serializing with other instances. A lost
        -- response is safe to retry even when the previous DDL committed.
        IF current_setting('transaction_isolation') <> 'read committed' THEN
            RAISE EXCEPTION 'maintenance requires read committed';
        END IF;
        IF NOT pg_try_advisory_xact_lock(1634562416,2) THEN RETURN -1; END IF;
        SELECT last_value INTO high_water FROM amqp.message_seq;
        IF (SELECT max(end_seq) FROM amqp.segments) - high_water <= 65536 THEN
            LOCK TABLE ONLY amqp.messages IN ACCESS EXCLUSIVE MODE NOWAIT;
            PERFORM amqp.prepare_segment();
            RETURN after_seq;
        END IF;

        -- Walk past pins. Zero wraps the next pass to the oldest range.
        SELECT * INTO candidate FROM amqp.segments
            WHERE first_seq > after_seq ORDER BY first_seq LIMIT 1;
        IF NOT FOUND OR candidate.end_seq > high_water THEN RETURN 0; END IF;
        -- Avoid locking the parent exclusively just to rediscover a pin.
        -- reclaim_segment repeats both tests under lock before dropping.
        IF NOT EXISTS (SELECT 1 FROM amqp.outstanding
                       WHERE seq>=candidate.first_seq AND seq<candidate.end_seq)
           AND NOT EXISTS (SELECT 1 FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id
                           LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                           WHERE m.seq>=candidate.first_seq AND m.seq<candidate.end_seq
                           AND (d.queue_id IS NULL OR CASE WHEN m.priority IS NULL THEN m.seq>d.cursor_seq
                                 ELSE m.seq>=d.priority_heads[m.priority+1] END)) THEN
            PERFORM amqp.reclaim_segment(candidate.first_seq);
        END IF;
        RETURN candidate.first_seq;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=17;
END
$priority$;
