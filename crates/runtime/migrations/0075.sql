-- A durable work delivery keeps its log pin and delivery ID between leases.
DO $work_windows$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=75 THEN RETURN; END IF;
    ALTER TABLE amqp.outstanding ADD COLUMN IF NOT EXISTS source_owner bigint,
        ADD COLUMN IF NOT EXISTS source_token bigint,
        ADD COLUMN IF NOT EXISTS provisional boolean NOT NULL DEFAULT false;
    CREATE INDEX IF NOT EXISTS work_window ON amqp.outstanding(source_owner,source_token,delivery)
        WHERE source_owner IS NOT NULL;

    CREATE INDEX IF NOT EXISTS active_work_claims ON amqp.outstanding(queue_id,expires)
        WHERE source_owner IS NOT NULL AND delivery IS NOT NULL AND epoch<>0 AND NOT provisional;

    -- Requeue, including rollback, ends the old delivery identity.
    CREATE OR REPLACE FUNCTION amqp.clear_work_claim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        NEW.source_owner:=NULL; NEW.source_token:=NULL; NEW.provisional:=false;
        RETURN NEW;
    END
    $f$;
    CREATE OR REPLACE TRIGGER clear_work_claim BEFORE UPDATE OF delivery ON amqp.outstanding
        FOR EACH ROW WHEN (OLD.source_owner IS NOT NULL AND NEW.delivery IS NULL)
        EXECUTE FUNCTION amqp.clear_work_claim();

    CREATE OR REPLACE FUNCTION amqp.record_work(own bigint,tok bigint,recv bigint,serial bigint,acquired boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE result bigint;
    BEGIN
        IF (SELECT count(*) FROM (SELECT FROM amqp.outstanding WHERE source_owner=own
            AND source_token=tok LIMIT 8) w)>=8 THEN RAISE EXCEPTION 'full work window'; END IF;
        UPDATE amqp.outstanding o SET source_owner=own,source_token=tok,provisional=acquired
          FROM amqp.durable_sources d JOIN amqp.subscriptions s USING(owner_id,token,queue_id)
          WHERE d.owner_id=own AND d.token=tok AND d.queue_id=o.queue_id AND d.vhost=amqp.active_vhost()
          AND get_byte(d.config,0)=2 AND d.checkpoint IS NULL AND s.expires>clock_timestamp()
          AND o.receiver=recv AND o.tag=serial AND o.delivery IS NOT NULL AND o.source_owner IS NULL
          RETURNING o.delivery INTO STRICT result;
        RETURN result;
    END
    $f$;

    -- Epoch zero never belongs to a live dispatcher. Parked claims cannot
    -- match receiver settlements or ordinary returned-message scans.
    CREATE OR REPLACE FUNCTION amqp.park_work(q bigint,own bigint,tok bigint,cutoff timestamptz)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE parked bigint;
    BEGIN
        PERFORM FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        UPDATE amqp.outstanding SET receiver=NULL,tag=NULL,issued_ns=NULL,deadline_ns=NULL,expires=NULL,epoch=0
          WHERE queue_id=q AND source_owner IS NOT NULL AND delivery IS NOT NULL AND epoch<>0 AND NOT provisional
          AND (own IS NULL OR (source_owner=own AND source_token=tok))
          AND (cutoff IS NULL OR expires<=cutoff);
        GET DIAGNOSTICS parked=ROW_COUNT;
        IF parked>0 THEN
            UPDATE amqp.dispatch SET leased=leased-parked,
                lease_until=CASE WHEN own IS NOT NULL AND leased=parked THEN '-infinity'::timestamptz ELSE lease_until END
                WHERE queue_id=q;
        END IF;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.disconnect_work() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF EXISTS(SELECT FROM amqp.outstanding WHERE source_owner=OLD.owner_id AND source_token=OLD.token) THEN
            PERFORM amqp.park_work(OLD.queue_id,OLD.owner_id,OLD.token,NULL);
        END IF;
        RETURN NULL;
    END
    $f$;
    CREATE OR REPLACE TRIGGER disconnect_work AFTER DELETE ON amqp.subscriptions FOR EACH ROW
        WHEN (OLD.persistent AND OLD.stream_pos IS NULL) EXECUTE FUNCTION amqp.disconnect_work();

    -- Explicit closing Detach leaves live claims to normal cleanup.
    -- Account deletion can also remove an offline source with parked claims.
    CREATE OR REPLACE FUNCTION amqp.forget_work() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE released bigint; bytes bigint; had_expiry boolean;
    BEGIN
        PERFORM FROM amqp.dispatch WHERE queue_id=OLD.queue_id FOR UPDATE;
        WITH returned AS (
            UPDATE amqp.outstanding SET delivery=NULL,returns=least(4294967295,returns+1)
              WHERE source_owner=OLD.owner_id AND source_token=OLD.token AND epoch=0
              RETURNING seq,body_bytes
        ) SELECT count(*),coalesce(sum(r.body_bytes),0),
                 coalesce(bool_or(m.expires_at IS NOT NULL),false)
          INTO released,bytes,had_expiry
          FROM returned r JOIN amqp.messages m ON m.queue_id=OLD.queue_id AND m.seq=r.seq;
        IF released>0 THEN
            UPDATE amqp.dispatch SET ready=ready+released,ready_bytes=ready_bytes+bytes,
                has_expiry=has_expiry OR had_expiry
                WHERE queue_id=OLD.queue_id;
            -- Recompute FIFO head_expires after trim_ready has finished any drop-head eviction.
            -- Resolve the head seq first so a non-expiring returned head (expires_at IS NULL)
            -- does not fall through to a later message's expiry.
            UPDATE amqp.dispatch SET head_expires=CASE WHEN ready=0 THEN NULL ELSE (
                SELECT m.expires_at FROM amqp.messages m
                WHERE m.queue_id=OLD.queue_id AND m.seq=coalesce(
                    (SELECT o.seq FROM amqp.outstanding o
                     WHERE o.queue_id=OLD.queue_id AND o.delivery IS NULL ORDER BY o.seq LIMIT 1),
                    (SELECT m2.seq FROM amqp.messages m2
                     WHERE m2.queue_id=OLD.queue_id AND m2.seq>amqp.dispatch.cursor_seq ORDER BY m2.seq LIMIT 1)
                )
            ) END
                WHERE queue_id=OLD.queue_id AND NOT quorum AND priority_heads IS NULL AND has_expiry AND handoff_seq IS NULL;
        END IF;
        UPDATE amqp.outstanding SET source_owner=NULL,source_token=NULL,provisional=false
            WHERE source_owner=OLD.owner_id AND source_token=OLD.token;
        RETURN NULL;
    END
    $f$;
    CREATE OR REPLACE TRIGGER forget_work AFTER DELETE ON amqp.durable_sources FOR EACH ROW
        WHEN (OLD.checkpoint IS NULL AND get_byte(OLD.config,0)=2) EXECUTE FUNCTION amqp.forget_work();

    CREATE OR REPLACE FUNCTION amqp.recover_leases(q bigint, cutoff timestamptz)
    RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE cap bigint; forward boolean; discarded bigint:=0; removed_bytes bigint:=0;
            released bigint; returned_bytes bigint;
    BEGIN
        SELECT delivery_limit,has_dlx INTO STRICT cap,forward FROM amqp.dispatch WHERE queue_id=q FOR UPDATE;
        PERFORM amqp.park_work(q,NULL,NULL,cutoff);
        IF cap>=0 THEN
            IF forward THEN
                PERFORM amqp.stage_letter(q,seq,'delivery_limit') FROM amqp.outstanding
                    WHERE queue_id=q AND delivery IS NOT NULL AND epoch<>0 AND (cutoff IS NULL OR expires<=cutoff)
                      AND failures>=cap;
            END IF;
            WITH lost AS (
                DELETE FROM amqp.outstanding WHERE queue_id=q AND delivery IS NOT NULL AND epoch<>0
                    AND (cutoff IS NULL OR expires<=cutoff) AND failures>=cap RETURNING seq
            ) SELECT count(*),coalesce(sum(octet_length(m.body)::bigint+octet_length(m.properties)),0)
                INTO discarded,removed_bytes FROM lost JOIN amqp.messages m ON m.seq=lost.seq AND m.queue_id=q;
        END IF;
        WITH expired AS (
            UPDATE amqp.outstanding SET delivery=NULL,returns=least(4294967295,returns+1),
                failures=least(4294967295,failures+1)
                WHERE queue_id=q AND delivery IS NOT NULL AND epoch<>0 AND (cutoff IS NULL OR expires<=cutoff)
                RETURNING body_bytes
        ) SELECT count(*),coalesce(sum(body_bytes),0) INTO released,returned_bytes FROM expired;
        IF released+discarded>0 THEN
            UPDATE amqp.dispatch SET ready=ready+released,ready_bytes=ready_bytes+returned_bytes,
                live_bytes=live_bytes-removed_bytes,leased=leased-released-discarded WHERE queue_id=q;
        END IF;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.resume_source(n text,own bigint,tok bigint,peer bigint,
        ch bigint,rank bigint,wanted bytea,topic boolean,mode text,requested bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint,issued bigint,default_ms bigint)
    RETURNS TABLE(status bigint,recv bigint,offsets bytea,work boolean,timeout_ms bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; old_owner bigint; old_token bigint; fence bigint; saved bigint; serial bigint:=0;
    BEGIN
        recv:=0; offsets:=''; work:=false; timeout_ms:=default_ms;
        IF get_byte(settings,0)<>2 OR issued<0 OR default_ms NOT BETWEEN 1 AND 4294967295 THEN
            RAISE EXCEPTION 'invalid recovery parameters';
        END IF;
        PERFORM FROM amqp.vhosts WHERE id=amqp.active_vhost() FOR NO KEY UPDATE;
        SELECT b.id,d.stream_next IS NULL,coalesce(least(b.consumer_timeout,b.policy_timeout),default_ms)
          INTO q,work,timeout_ms FROM amqp.dispatch d JOIN amqp.queues b ON b.id=d.queue_id
          WHERE b.vhost=amqp.active_vhost() AND b.name=n FOR KEY SHARE OF b;
        IF NOT FOUND THEN
            status:=404; work:=false; timeout_ms:=default_ms; RETURN NEXT; RETURN;
        END IF;
        IF NOT work THEN
            RETURN QUERY SELECT r.*,false,default_ms FROM amqp.resume_stream(n,own,tok,peer,ch,rank,
                wanted,topic,mode,requested,cid,lname,uid,settings,maximum,issued,default_ms) r;
            RETURN;
        END IF;
        SELECT d.owner_id,d.token INTO old_owner,old_token FROM amqp.durable_sources d
          WHERE d.vhost=amqp.active_vhost() AND d.container=cid AND d.link_name=lname FOR UPDATE;
        status:=amqp.subscribe_durable(n,own,tok,peer,ch,rank,wanted,topic,mode,requested,cid,lname,uid,settings,maximum);
        IF status<>0 OR old_owner IS NULL THEN RETURN NEXT; RETURN; END IF;
        PERFORM amqp.park_work(q,old_owner,old_token,NULL);
        -- Disconnected acquisitions that never committed are ordinary failed claims.
        UPDATE amqp.outstanding SET expires='-infinity'
          WHERE source_owner=old_owner AND source_token=old_token AND provisional;
        IF FOUND THEN
            PERFORM amqp.recover_leases(q,clock_timestamp());
            -- The last live claim may have been provisional. Do not retain
            -- its old dispatcher lease after rolling it back.
            UPDATE amqp.dispatch SET lease_until='-infinity'
                WHERE queue_id=q AND leased=0 AND lease_owner=old_owner;
        END IF;
        IF EXISTS(SELECT FROM amqp.outstanding WHERE source_owner=old_owner AND source_token=old_token) THEN
            fence:=amqp.acquire(q,own,60000);
            IF fence IS NULL THEN RAISE SQLSTATE 'P0075'; END IF;
            recv:=nextval('amqp.instance_id');
            FOR saved IN SELECT delivery FROM amqp.outstanding WHERE source_owner=old_owner AND source_token=old_token
                ORDER BY delivery LIMIT 9
            LOOP
                serial:=serial+1;
                IF serial>8 THEN RAISE EXCEPTION 'invalid work window'; END IF;
                UPDATE amqp.outstanding SET epoch=fence,receiver=recv,tag=serial,issued_ns=issued,
                    expires=clock_timestamp()+greatest(60000,timeout_ms+15000)*interval '1 millisecond',
                    deadline_ns=issued+timeout_ms*1000000,source_owner=own,source_token=tok
                  WHERE queue_id=q AND delivery=saved AND epoch=0 AND NOT provisional;
                IF NOT FOUND THEN RAISE EXCEPTION 'missing work delivery'; END IF;
                offsets:=offsets||int8send(saved);
            END LOOP;
            UPDATE amqp.dispatch SET leased=leased+serial WHERE queue_id=q AND leased+serial<=max_leased;
            IF NOT FOUND THEN RAISE SQLSTATE 'P0075'; END IF;
        END IF;
        RETURN NEXT;
    EXCEPTION WHEN SQLSTATE 'P0075' THEN
        -- Roll back registration as well as the partial window.
        status:=506; recv:=0; offsets:=''; RETURN NEXT;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.commit_source(own bigint,tok bigint,pos bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; restored bigint;
    BEGIN
        SELECT d.queue_id INTO q FROM amqp.durable_sources d JOIN amqp.subscriptions s USING(owner_id,token,queue_id)
          WHERE d.owner_id=own AND d.token=tok AND d.checkpoint IS NULL AND d.vhost=amqp.active_vhost()
          AND s.expires>clock_timestamp() AND get_byte(d.config,0)=2 FOR UPDATE OF d,s;
        IF NOT FOUND THEN RETURN amqp.commit_stream(own,tok,pos); END IF;
        PERFORM FROM amqp.dispatch WHERE queue_id=q AND lease_owner=own AND lease_until>clock_timestamp() FOR UPDATE;
        IF NOT FOUND AND EXISTS(SELECT FROM amqp.outstanding WHERE source_owner=own AND source_token=tok AND provisional)
            THEN RAISE EXCEPTION 'lost work acquisition'; END IF;
        -- For work queues the argument counts acquisitions with no outcome.
        -- The preceding settlement commands removed all other acquisitions.
        UPDATE amqp.outstanding SET provisional=false
          WHERE source_owner=own AND source_token=tok AND provisional AND expires>clock_timestamp();
        GET DIAGNOSTICS restored=ROW_COUNT;
        IF restored<>pos OR pos NOT BETWEEN 0 AND 8 THEN RAISE EXCEPTION 'incomplete work acquisition'; END IF;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.abort_source(own bigint,tok bigint,recv bigint,delivery_tag bigint,pos bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF EXISTS(SELECT FROM amqp.outstanding WHERE source_owner=own AND source_token=tok
            AND delivery=pos AND receiver=recv AND tag=delivery_tag AND provisional) THEN
            RETURN (SELECT settled FROM amqp.finish_deliveries(own,recv,delivery_tag,false,true,1,false));
        END IF;
        RETURN amqp.abort_stream(own,tok,recv,delivery_tag,pos);
    END
    $f$;
    UPDATE amqp.schema_version SET version=75;
END
$work_windows$;
