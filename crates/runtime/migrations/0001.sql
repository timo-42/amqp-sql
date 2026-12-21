-- Initial broker schema. Run as the owner in a dedicated database.
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '500ms';
SET LOCAL statement_timeout = '10s';
SET LOCAL idle_in_transaction_session_timeout = '10s';

DO $check$
BEGIN
    IF current_setting('synchronous_commit') <> 'remote_apply' THEN
        PERFORM set_config('synchronous_commit','on',true);
    END IF;
    IF current_setting('server_version_num')::bigint < 160000 THEN
        RAISE EXCEPTION 'PostgreSQL 16 or newer required';
    END IF;
    IF current_setting('server_version_num')::bigint >= 170000 THEN
        PERFORM set_config('transaction_timeout', '15s', true);
    END IF;
    IF pg_is_in_recovery() OR current_setting('transaction_read_only') <> 'off'
       OR current_setting('fsync') <> 'on' OR current_setting('full_page_writes') <> 'on'
       OR current_setting('data_sync_retry') <> 'off' THEN
        RAISE EXCEPTION 'broker requires a writable primary, fsync, full_page_writes and data_sync_retry=off';
    END IF;
END
$check$;

-- Serialize competing startups. A lock timeout rolls back the entire migration.
SELECT pg_advisory_xact_lock(1634562416, 1);
CREATE SCHEMA IF NOT EXISTS amqp;
CREATE TABLE IF NOT EXISTS amqp.schema_version (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL CHECK (version > 0)
);

DO $migration$
DECLARE
    installed bigint;
BEGIN
    SELECT version INTO installed FROM amqp.schema_version;
    IF installed IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76) THEN RETURN; END IF;
    IF installed IS NOT NULL THEN
        RAISE EXCEPTION 'incompatible broker schema version %', installed;
    END IF;

    CREATE TABLE amqp.vhosts (
        id bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE) PRIMARY KEY,
        name text COLLATE "C" UNIQUE NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255)
    );
    CREATE TABLE amqp.exchanges (
        id bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE) PRIMARY KEY,
        vhost bigint NOT NULL REFERENCES amqp.vhosts,
        name text COLLATE "C" NOT NULL CHECK (octet_length(name) <= 255),
        kind text NOT NULL CHECK (kind IN ('direct','fanout','topic','headers')),
        durable boolean NOT NULL,
        auto_delete boolean NOT NULL DEFAULT false,
        internal boolean NOT NULL DEFAULT false,
        arguments bytea NOT NULL DEFAULT '',
        UNIQUE (vhost,name),
        UNIQUE (vhost,id)
    );
    CREATE TABLE amqp.queues (
        id bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE) PRIMARY KEY,
        vhost bigint NOT NULL REFERENCES amqp.vhosts,
        name text COLLATE "C" NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255),
        durable boolean NOT NULL,
        auto_delete boolean NOT NULL DEFAULT false,
        arguments bytea NOT NULL DEFAULT '',
        UNIQUE (vhost,name),
        UNIQUE (vhost,id)
    );
    CREATE TABLE amqp.bindings (
        id bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE) PRIMARY KEY,
        vhost bigint NOT NULL,
        source bigint NOT NULL,
        target_queue bigint,
        target_exchange bigint,
        routing_key bytea NOT NULL CHECK (octet_length(routing_key) <= 255),
        arguments bytea NOT NULL DEFAULT '',
        CHECK (num_nonnulls(target_queue,target_exchange) = 1),
        FOREIGN KEY (vhost,source) REFERENCES amqp.exchanges(vhost,id),
        FOREIGN KEY (vhost,target_exchange) REFERENCES amqp.exchanges(vhost,id),
        FOREIGN KEY (vhost,target_queue) REFERENCES amqp.queues(vhost,id),
        UNIQUE NULLS NOT DISTINCT (vhost,source,target_queue,target_exchange,routing_key,arguments)
    );
    CREATE FUNCTION amqp.create_vhost(p_name text) RETURNS bigint
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        host bigint;
    BEGIN
        INSERT INTO amqp.vhosts(name) VALUES(p_name) RETURNING id INTO host;
        INSERT INTO amqp.exchanges(vhost,name,kind,durable) VALUES
            (host,'','direct',true), (host,'amq.direct','direct',true),
            (host,'amq.topic','topic',true), (host,'amq.fanout','fanout',true),
            (host,'amq.headers','headers',true), (host,'amq.match','headers',true);
        RETURN host;
    END
    $fn$;
    PERFORM amqp.create_vhost('/');

    -- Only topology tables use foreign keys. These mutable rows are bounded
    -- by queue, outstanding delivery and active publisher counts (P1, P7).
    CREATE TABLE amqp.dispatch (
        queue_id bigint PRIMARY KEY,
        vhost bigint NOT NULL,
        cursor_seq bigint NOT NULL DEFAULT 0 CHECK (cursor_seq >= 0),
        ready bigint NOT NULL DEFAULT 0 CHECK (ready >= 0),
        leased bigint NOT NULL DEFAULT 0 CHECK (leased >= 0),
        max_leased bigint NOT NULL CHECK (max_leased > 0),
        live_bytes bigint NOT NULL DEFAULT 0 CHECK (live_bytes >= 0),
        byte_limit bigint NOT NULL CHECK (byte_limit > 0),
        lease_owner bigint,
        lease_epoch bigint NOT NULL DEFAULT 0,
        lease_until timestamptz NOT NULL DEFAULT '-infinity'
    );
    CREATE FUNCTION amqp.declare_queue(p_vhost bigint, p_name text, p_durable boolean,
                                       p_auto_delete boolean, p_args bytea, p_limit bigint,
                                       p_max_leased bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        q bigint;
    BEGIN
        INSERT INTO amqp.queues(vhost,name,durable,auto_delete,arguments)
            VALUES(p_vhost,p_name,p_durable,p_auto_delete,p_args)
            ON CONFLICT (vhost,name) DO NOTHING RETURNING id INTO q;
        IF FOUND THEN
            INSERT INTO amqp.dispatch(queue_id,vhost,byte_limit,max_leased) VALUES(q,p_vhost,p_limit,p_max_leased);
        ELSE
            SELECT id INTO q FROM amqp.queues
            WHERE vhost=p_vhost AND name=p_name AND durable=p_durable
              AND auto_delete=p_auto_delete AND arguments=p_args FOR UPDATE;
            IF NOT FOUND THEN RAISE EXCEPTION 'queue declaration mismatch'; END IF;
        END IF;
        RETURN q;
    END
    $fn$;

    CREATE SEQUENCE amqp.message_seq AS bigint NO CYCLE CACHE 1;
    CREATE TABLE amqp.messages (
        seq bigint NOT NULL PRIMARY KEY,
        queue_id bigint NOT NULL,
        publisher bigint NOT NULL,
        publish_seq bigint NOT NULL,
        exchange_name bytea NOT NULL CHECK (octet_length(exchange_name) <= 255),
        routing_key bytea NOT NULL CHECK (octet_length(routing_key) <= 255),
        properties bytea NOT NULL,
        body bytea NOT NULL
    ) PARTITION BY RANGE (seq);
    ALTER TABLE amqp.messages ALTER COLUMN body SET STORAGE EXTERNAL;
    CREATE INDEX messages_queue ON amqp.messages(queue_id,seq);

    -- One entry per currently outstanding delivery, including returned
    -- deliveries awaiting another claim. The immutable log is never updated.
    CREATE TABLE amqp.outstanding (
        queue_id bigint NOT NULL,
        seq bigint NOT NULL,
        epoch bigint NOT NULL,
        delivery bigint UNIQUE,
        PRIMARY KEY(queue_id,seq)
    );
    CREATE INDEX returned_messages ON amqp.outstanding(queue_id,seq) WHERE delivery IS NULL;
    CREATE INDEX outstanding_seq ON amqp.outstanding(seq);
    CREATE SEQUENCE amqp.delivery_id AS bigint NO CYCLE;
    CREATE TABLE amqp.publishers (
        id bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE) PRIMARY KEY,
        vhost bigint NOT NULL,
        last_seq bigint NOT NULL DEFAULT 0 CHECK (last_seq >= 0)
    );

    -- Prepare one range per maintenance transaction. Never perform DDL in
    -- publish. Exhaustion of prepared ranges fails the transaction.
    CREATE TABLE amqp.segments (
        first_seq bigint PRIMARY KEY CHECK (first_seq > 0),
        end_seq bigint NOT NULL CHECK (end_seq > first_seq)
    );
    CREATE FUNCTION amqp.prepare_segment() RETURNS bigint
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        lo bigint;
        hi bigint;
    BEGIN
        PERFORM pg_advisory_xact_lock(1634562416,2);
        SELECT coalesce(max(end_seq),1) INTO lo FROM amqp.segments;
        hi := lo + 65536;
        EXECUTE format('CREATE TABLE amqp.messages_%s PARTITION OF amqp.messages FOR VALUES FROM (%s) TO (%s)',lo,lo,hi);
        INSERT INTO amqp.segments(first_seq,end_seq) VALUES(lo,hi);
        RETURN lo;
    END
    $fn$;
    PERFORM amqp.prepare_segment();
    PERFORM amqp.prepare_segment();

    -- The caller supplies the complete set computed by the shared routing
    -- core. All dispatch locks precede nextval, so a lower sequence cannot
    -- become visible after a higher one on the same queue.
    CREATE FUNCTION amqp.publish(p_publisher bigint, p_seq bigint, p_queues bigint[],
        p_exchange bytea, p_key bytea, p_properties bytea, p_body bytea)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        host bigint;
        previous bigint;
        targets bigint;
        locked bigint;
        bytes bigint;
    BEGIN
        SELECT vhost,last_seq INTO STRICT host,previous FROM amqp.publishers
            WHERE id=p_publisher FOR UPDATE;
        IF p_seq IS NULL OR p_seq < 1 THEN RAISE EXCEPTION 'invalid publish sequence'; END IF;
        IF p_seq <= previous THEN RETURN false; END IF;
        IF p_seq <> previous+1 THEN RAISE EXCEPTION 'publish sequence gap'; END IF;
        IF p_queues IS NULL OR array_position(p_queues,NULL) IS NOT NULL THEN
            RAISE EXCEPTION 'missing publish target';
        END IF;
        bytes := octet_length(p_properties)::bigint + octet_length(p_body);
        SELECT count(DISTINCT target) INTO targets FROM unnest(p_queues) AS t(target);
        PERFORM queue_id FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND vhost=host
            AND live_bytes <= byte_limit-bytes ORDER BY queue_id FOR UPDATE;
        GET DIAGNOSTICS locked = ROW_COUNT;
        IF locked <> targets THEN RAISE EXCEPTION 'queue unavailable or full'; END IF;
        INSERT INTO amqp.messages(seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
            SELECT nextval('amqp.message_seq'),queue_id,p_publisher,p_seq,p_exchange,p_key,p_properties,p_body
            FROM amqp.dispatch WHERE queue_id=ANY(p_queues) AND vhost=host;
        UPDATE amqp.dispatch SET ready=ready+1, live_bytes=live_bytes+bytes
            WHERE queue_id=ANY(p_queues) AND vhost=host;
        UPDATE amqp.publishers SET last_seq=p_seq WHERE id=p_publisher;
        RETURN true;
    END
    $fn$;

    -- Allocate an instance id per process incarnation. Renewals preserve the
    -- epoch only while the existing lease is still valid. Expiry fences all
    -- old delivery ids, even if the same process regains ownership.
    CREATE SEQUENCE amqp.instance_id AS bigint NO CYCLE;
    CREATE FUNCTION amqp.acquire(p_queue bigint, p_owner bigint, p_ttl_ms bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        released bigint := 0;
        instant timestamptz;
    BEGIN
        IF p_owner IS NULL OR p_owner <= 0 OR p_ttl_ms IS NULL OR p_ttl_ms NOT BETWEEN 1 AND 3600000 THEN
            RAISE EXCEPTION 'invalid lease parameters';
        END IF;
        SELECT d.queue_id,d.vhost,d.cursor_seq,d.ready,d.leased,d.max_leased,d.live_bytes,
               d.byte_limit,d.lease_owner,d.lease_epoch,d.lease_until
          INTO STRICT state FROM amqp.dispatch d WHERE d.queue_id=p_queue FOR UPDATE;
        instant := clock_timestamp();
        IF state.lease_until > instant THEN
            IF state.lease_owner <> p_owner THEN RETURN NULL; END IF;
        ELSE
            state.lease_epoch := state.lease_epoch + 1;
            UPDATE amqp.outstanding SET delivery=NULL
                WHERE queue_id=p_queue AND delivery IS NOT NULL;
            GET DIAGNOSTICS released = ROW_COUNT;
        END IF;
        UPDATE amqp.dispatch SET lease_owner=p_owner, lease_epoch=state.lease_epoch,
            lease_until=instant + p_ttl_ms * interval '1 millisecond',
            ready=ready+released,leased=leased-released WHERE queue_id=p_queue;
        RETURN state.lease_epoch;
    END
    $fn$;

    CREATE FUNCTION amqp.lock_dispatch(p_queue bigint, p_owner bigint, p_epoch bigint)
    RETURNS amqp.dispatch LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
    BEGIN
        SELECT d.queue_id,d.vhost,d.cursor_seq,d.ready,d.leased,d.max_leased,d.live_bytes,
               d.byte_limit,d.lease_owner,d.lease_epoch,d.lease_until
          INTO STRICT state FROM amqp.dispatch d WHERE d.queue_id=p_queue FOR UPDATE;
        IF state.lease_owner IS DISTINCT FROM p_owner OR state.lease_epoch IS DISTINCT FROM p_epoch
           OR state.lease_until <= clock_timestamp() THEN
            RAISE EXCEPTION 'stale dispatch lease';
        END IF;
        RETURN state;
    END
    $fn$;

    CREATE FUNCTION amqp.claim(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean)
    RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint,
                  exchange_name bytea, routing_key bytea, properties bytea, body bytea)
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint;
        bytes bigint := 0;
    BEGIN
        IF p_auto_ack IS NULL THEN RAISE EXCEPTION 'missing settlement mode'; END IF;
        state := amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF state.ready = 0 THEN RETURN; END IF;
        IF NOT p_auto_ack AND state.leased >= state.max_leased THEN
            RAISE EXCEPTION 'outstanding delivery limit reached';
        END IF;
        SELECT o.seq INTO chosen FROM amqp.outstanding o
            WHERE o.queue_id=p_queue AND o.delivery IS NULL ORDER BY o.seq LIMIT 1;
        redelivered := FOUND;
        IF NOT redelivered THEN
            SELECT m.seq INTO STRICT chosen FROM amqp.messages m
                WHERE m.queue_id=p_queue AND m.seq>state.cursor_seq ORDER BY m.seq LIMIT 1;
            state.cursor_seq := chosen;
        END IF;
        SELECT m.exchange_name,m.routing_key,m.properties,m.body
            INTO STRICT exchange_name,routing_key,properties,body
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
                INSERT INTO amqp.outstanding(queue_id,seq,epoch,delivery)
                    VALUES(p_queue,chosen,p_epoch,delivery_id);
            END IF;
        END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
        RETURN NEXT;
    END
    $fn$;

    CREATE FUNCTION amqp.settle(p_queue bigint,p_owner bigint,p_epoch bigint,
                                p_delivery bigint,p_requeue boolean)
    RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    DECLARE
        chosen bigint;
        bytes bigint;
    BEGIN
        IF p_requeue IS NULL THEN RAISE EXCEPTION 'missing settlement outcome'; END IF;
        PERFORM amqp.lock_dispatch(p_queue,p_owner,p_epoch);
        IF p_requeue THEN
            UPDATE amqp.outstanding SET delivery=NULL
                WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch;
            IF NOT FOUND THEN RETURN false; END IF;
            UPDATE amqp.dispatch SET ready=ready+1,leased=leased-1 WHERE queue_id=p_queue;
        ELSE
            DELETE FROM amqp.outstanding
                WHERE delivery=p_delivery AND queue_id=p_queue AND epoch=p_epoch
                RETURNING seq INTO chosen;
            IF NOT FOUND THEN RETURN false; END IF;
            SELECT octet_length(properties)::bigint + octet_length(body) INTO STRICT bytes
                FROM amqp.messages WHERE seq=chosen AND queue_id=p_queue;
            UPDATE amqp.dispatch SET live_bytes=live_bytes-bytes,leased=leased-1 WHERE queue_id=p_queue;
        END IF;
        RETURN true;
    END
    $fn$;

    -- Reclaim at most one sealed segment. Take the parent lock before
    -- checking pins so even an in-flight publish with an earlier sequence
    -- must finish first. Never wait behind a reader or publisher.
    CREATE FUNCTION amqp.reclaim_segment(p_first bigint) RETURNS boolean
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
           OR EXISTS (SELECT 1 FROM amqp.messages m LEFT JOIN amqp.dispatch d ON d.queue_id=m.queue_id
                      WHERE m.seq>=p_first AND m.seq<hi AND (d.queue_id IS NULL OR m.seq>d.cursor_seq)) THEN
            RETURN false;
        END IF;
        EXECUTE format('DROP TABLE amqp.messages_%s',p_first);
        DELETE FROM amqp.segments WHERE first_seq=p_first;
        RETURN true;
    END
    $fn$;

    INSERT INTO amqp.schema_version(version) VALUES(1);
END
$migration$;
