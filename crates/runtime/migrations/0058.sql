DO $annotations$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=58 THEN RETURN; END IF;

    -- Keep the partitioned message log and its byte accounting immutable.
    ALTER TABLE amqp.outstanding ADD COLUMN IF NOT EXISTS modified_properties bytea
        CHECK (octet_length(modified_properties) BETWEEN 6 AND 4076);
    ALTER TABLE amqp.dead_letters ADD COLUMN IF NOT EXISTS modified_properties bytea
        CHECK (octet_length(modified_properties) BETWEEN 6 AND 4076);

    -- Walk each bounded Basic table once. Keep the original encoded fields,
    -- including nested values, except for keys overwritten by the patch.
    CREATE OR REPLACE FUNCTION amqp.merge_annotations(props bytea,patch bytea)
    RETURNS bytea IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        flags integer:=get_byte(props,0); prefix integer:=2; suffix integer;
        block bytea; pos integer; stop integer; n integer; tag integer; start_at integer;
        k text; keys jsonb:='{}'; kept bytea:=''; total integer:=0; result bytea;
    BEGIN
        IF octet_length(props) NOT BETWEEN 2 AND 8192 OR octet_length(patch) NOT BETWEEN 6 AND 4076
            OR substring(patch FROM 1 FOR 2)<>decode('2000','hex') THEN
            RAISE EXCEPTION 'invalid annotation block';
        END IF;
        IF (flags & 128)<>0 THEN prefix:=prefix+1+get_byte(props,prefix); END IF;
        IF (flags & 64)<>0 THEN prefix:=prefix+1+get_byte(props,prefix); END IF;
        IF prefix>octet_length(props) THEN RAISE EXCEPTION 'invalid property prefix'; END IF;
        suffix:=prefix;
        FOR pass IN 1..2 LOOP
            IF pass=1 THEN block:=patch; pos:=2;
            ELSIF (flags & 32)=0 THEN EXIT;
            ELSE block:=props; pos:=prefix;
            END IF;
            IF pos+4>octet_length(block) THEN RAISE EXCEPTION 'missing header length'; END IF;
            n:=('x'||encode(substring(block FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
            pos:=pos+4;
            IF n NOT BETWEEN 0 AND octet_length(block)-pos THEN RAISE EXCEPTION 'invalid header length'; END IF;
            stop:=pos+n;
            IF pass=1 AND stop<>octet_length(block) THEN RAISE EXCEPTION 'trailing patch data'; END IF;
            IF pass=2 THEN suffix:=stop; END IF;
            FOR i IN 1..256 LOOP
                EXIT WHEN pos=stop;
                start_at:=pos;
                n:=get_byte(block,pos);
                IF pos+1+n>=stop THEN RAISE EXCEPTION 'missing header tag'; END IF;
                k:=encode(substring(block FROM pos+2 FOR n),'hex');
                pos:=pos+1+n;
                tag:=get_byte(block,pos);
                pos:=pos+1;
                CASE
                    WHEN tag IN (83,120,65,70) THEN
                        IF pos+4>stop THEN RAISE EXCEPTION 'missing field length'; END IF;
                        n:=('x'||encode(substring(block FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
                        pos:=pos+4;
                    WHEN tag IN (116,98,66) THEN n:=1;
                    WHEN tag IN (115,117) THEN n:=2;
                    WHEN tag IN (73,105,102) THEN n:=4;
                    WHEN tag=68 THEN n:=5;
                    WHEN tag IN (108,76,100,84) THEN n:=8;
                    WHEN tag=86 THEN n:=0;
                    ELSE RAISE EXCEPTION 'invalid field tag';
                END CASE;
                IF n NOT BETWEEN 0 AND stop-pos THEN RAISE EXCEPTION 'invalid field length'; END IF;
                pos:=pos+n;
                IF pass=1 THEN
                    IF left(k,4)<>'782d' OR keys ? k OR tag IN (65,70) THEN
                        RAISE EXCEPTION 'invalid annotation key or value';
                    END IF;
                    keys:=jsonb_set(keys,ARRAY[k],'true');
                ELSIF keys ? k THEN CONTINUE;
                ELSE kept:=kept||substring(block FROM start_at+1 FOR pos-start_at);
                END IF;
                total:=total+1;
            END LOOP;
            IF pos<>stop OR total>256 THEN RAISE EXCEPTION 'too many headers' USING ERRCODE='AQ507'; END IF;
        END LOOP;
        result:=set_byte(substring(props FROM 1 FOR prefix),0,flags | 32)
            ||int4send(octet_length(kept)+octet_length(patch)-6)||kept
            ||substring(patch FROM 7)||substring(props FROM suffix+1);
        IF octet_length(result)>4076 THEN RAISE EXCEPTION 'modified properties too large' USING ERRCODE='AQ507'; END IF;
        RETURN result;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.finish_modified(own bigint,recv bigint,delivery_tag bigint,
        many boolean,retry boolean,maximum bigint,failed boolean,excluded_token bigint,patch bytea,capacity bigint)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE q bigint; item bigint; updated bytea; body_size bigint;
    BEGIN
        IF octet_length(patch)>0 THEN
            IF many OR NOT retry OR delivery_tag<=0 THEN RAISE EXCEPTION 'invalid modified outcome'; END IF;
            -- Use the same lock order as settlement, including concurrent queue deletion.
            SELECT d.queue_id INTO q FROM amqp.outstanding o JOIN amqp.dispatch d USING(queue_id)
                WHERE o.receiver=recv AND o.tag=delivery_tag AND o.delivery IS NOT NULL FOR UPDATE OF d;
            IF FOUND THEN
                SELECT o.seq,amqp.merge_annotations(coalesce(o.modified_properties,m.properties),patch),o.body_bytes
                    INTO item,updated,body_size FROM amqp.outstanding o JOIN amqp.messages m USING(queue_id,seq)
                    WHERE o.queue_id=q AND o.receiver=recv AND o.tag=delivery_tag AND o.delivery IS NOT NULL;
                IF FOUND THEN
                    IF capacity IS NULL OR body_size+octet_length(updated)>capacity THEN
                        RAISE EXCEPTION 'modified message too large' USING ERRCODE='AQ507';
                    END IF;
                    UPDATE amqp.outstanding SET modified_properties=updated WHERE queue_id=q AND seq=item;
                END IF;
            END IF;
        END IF;
        RETURN QUERY SELECT * FROM amqp.finish_scoped(own,recv,delivery_tag,many,retry,maximum,failed,excluded_token);
    END
    $f$;

    -- Some removal paths stage a dead letter after deleting the claim.
    -- Wait until both operations have run in the same transaction.
    CREATE OR REPLACE FUNCTION amqp.forward_annotations() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.dead_letters SET modified_properties=OLD.modified_properties
            WHERE seq=OLD.seq AND queue_id=OLD.queue_id;
        RETURN NULL;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.selection_window(q bigint,after_seq bigint)
    RETURNS TABLE(id bigint,subject bytea,metadata bytea) VOLATILE STRICT LANGUAGE sql
    SET search_path=pg_catalog,pg_temp AS $f$
        SELECT c.seq,amqp.message_subject(coalesce(o.modified_properties,m.properties),m.routing_key),
            CASE WHEN octet_length(coalesce(o.modified_properties,m.properties))<=8192
                THEN coalesce(o.modified_properties,m.properties) END
        FROM amqp.filter_sequences(q,after_seq) WITH ORDINALITY c(seq,ord)
        CROSS JOIN LATERAL (
            SELECT properties,routing_key,expires_at FROM amqp.messages WHERE queue_id=q AND seq=c.seq LIMIT 1
        ) m
        LEFT JOIN amqp.outstanding o ON o.queue_id=q AND o.seq=c.seq
        WHERE m.expires_at IS NULL OR m.expires_at>clock_timestamp()
        ORDER BY c.ord
    $f$;
    DROP TRIGGER IF EXISTS forward_annotations ON amqp.outstanding;
    CREATE CONSTRAINT TRIGGER forward_annotations AFTER DELETE ON amqp.outstanding
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.modified_properties IS NOT NULL)
        EXECUTE FUNCTION amqp.forward_annotations();

CREATE OR REPLACE FUNCTION amqp.claim_for(p_queue bigint, p_owner bigint, p_epoch bigint, p_auto_ack boolean, wanted bytea, program jsonb, consumer_token bigint)
 RETURNS TABLE(delivery_id bigint, redelivered boolean, remaining bigint, exchange_name bytea, routing_key bytea, properties bytea, body bytea, ttl_left bigint, absolute_ms bigint, prior bigint, failed_count bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE
        state amqp.dispatch%ROWTYPE;
        chosen bigint; level bigint; head bigint; skipped bigint[]; held bigint;
        modified bytea; bytes bigint := 0; unseen_row boolean:=false; selected bigint; too_large boolean;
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
            SELECT CASE WHEN o.unseen THEN 0 ELSE greatest(1,o.returns) END,o.failures,o.unseen,o.modified_properties INTO STRICT prior,failed_count,unseen_row,modified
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
        IF modified IS NOT NULL THEN properties:=modified; END IF;
        IF unseen_row THEN redelivered:=false; END IF;
        remaining := state.ready-1;
        UPDATE amqp.dispatch SET priority_cutoff=state.priority_cutoff,
            priority_heads=state.priority_heads,cursor_seq=state.cursor_seq,ready=remaining,leased=state.leased,
            ready_bytes=ready_bytes-octet_length(body),live_bytes=live_bytes-bytes WHERE queue_id=p_queue;
        RETURN NEXT;
    END
    $function$;

    UPDATE amqp.schema_version SET version=58;
END
$annotations$;
