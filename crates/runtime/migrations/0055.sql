DO $property_filters$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=55 THEN RETURN; END IF;

    -- Decode the postfix program once when the subscription is written.
    -- Each predicate pushes one nullable boolean. Validate operand counts
    -- here so the evaluator never needs an unbounded stack.
    CREATE OR REPLACE FUNCTION amqp.compile_predicates(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        pos integer:=5; total integer:=octet_length(pattern); depth integer:=0;
        ops jsonb:='[]'; names jsonb:='{}'; op text; k text; v jsonb;
        n integer; stop integer;
    BEGIN
        IF total NOT BETWEEN 6 AND 255 OR substring(pattern FROM 1 FOR 5)<>decode('ff4a4d5302','hex')
            THEN RAISE EXCEPTION 'invalid predicate program'; END IF;
        FOR i IN 1..250 LOOP
            EXIT WHEN pos=total;
            op:=chr(get_byte(pattern,pos));
            pos:=pos+1;
            k:=NULL;
            v:=NULL;
            IF op IN ('&','|','!') THEN
                IF op<>'!' THEN depth:=depth-1; END IF;
                IF depth<1 THEN RAISE EXCEPTION 'predicate stack underflow'; END IF;
            ELSE
                depth:=depth+1;
                IF depth>64 THEN RAISE EXCEPTION 'predicate stack overflow'; END IF;
                IF op NOT IN ('T','F') THEN
                    n:=get_byte(pattern,pos);
                    pos:=pos+1;
                    IF n=0 OR pos+n>total THEN RAISE EXCEPTION 'invalid property name'; END IF;
                    k:=encode(substring(pattern FROM pos+1 FOR n),'hex');
                    names:=jsonb_set(names,ARRAY[k],'true');
                    pos:=pos+n;
                    IF op IN ('S','I') THEN
                        n:=get_byte(pattern,pos);
                        pos:=pos+1;
                        stop:=pos+n;
                        IF stop>total THEN RAISE EXCEPTION 'invalid string comparison'; END IF;
                        IF op='S' THEN
                            v:=to_jsonb(encode(substring(pattern FROM pos+1 FOR n),'hex'));
                            pos:=stop;
                        ELSE
                            IF n=0 THEN RAISE EXCEPTION 'empty membership list'; END IF;
                            v:='{}';
                            FOR j IN 1..85 LOOP
                                EXIT WHEN pos=stop;
                                n:=get_byte(pattern,pos);
                                pos:=pos+1;
                                IF pos+n>stop THEN RAISE EXCEPTION 'invalid list item'; END IF;
                                v:=jsonb_set(v,ARRAY[encode(substring(pattern FROM pos+1 FOR n),'hex')],'true');
                                pos:=pos+n;
                            END LOOP;
                            IF pos<>stop THEN RAISE EXCEPTION 'too many list items'; END IF;
                        END IF;
                    ELSIF op IN ('=','<','>','L','G') THEN
                        IF pos+8>total THEN RAISE EXCEPTION 'missing integer'; END IF;
                        v:=to_jsonb(('x'||encode(substring(pattern FROM pos+1 FOR 8),'hex'))::bit(64)::bigint);
                        pos:=pos+8;
                    ELSIF op NOT IN ('t','f','P','Z') THEN
                        RAISE EXCEPTION 'invalid selector opcode';
                    END IF;
                END IF;
            END IF;
            ops:=ops||jsonb_build_array(jsonb_build_array(op,k,v));
        END LOOP;
        IF depth<>1 OR pos<>total THEN RAISE EXCEPTION 'invalid predicate result'; END IF;
        RETURN jsonb_build_object('ops',ops,'names',names);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.compile_selector(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        items jsonb:='{}'; pos integer:=5; n integer; total integer:=octet_length(pattern);
    BEGIN
        IF total>=5 AND get_byte(pattern,4)=2 THEN
            RETURN amqp.compile_predicates(pattern);
        END IF;
        IF total NOT BETWEEN 5 AND 255 OR substring(pattern FROM 1 FOR 4)<>decode('ff4a4d53','hex')
           OR get_byte(pattern,4)>1 THEN RAISE EXCEPTION 'invalid selector'; END IF;
        FOR i IN 1..85 LOOP
            EXIT WHEN pos=total;
            n:=get_byte(pattern,pos);
            pos:=pos+1;
            IF pos+n>total THEN RAISE EXCEPTION 'invalid selector length'; END IF;
            items:=jsonb_set(items,ARRAY[encode(substring(pattern FROM pos+1 FOR n),'hex')],'true');
            pos:=pos+n;
        END LOOP;
        IF pos<>total THEN RAISE EXCEPTION 'too many selector items'; END IF;
        RETURN jsonb_build_object('selector',items,'negative',get_byte(pattern,4)=1);
    END
    $f$;

    -- Decode only requested scalar fields. Use hex for byte-exact string
    -- comparisons including empty values and embedded zero bytes.
    CREATE OR REPLACE FUNCTION amqp.selector_values(props bytea,subject bytea,names jsonb)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE flags integer:=get_byte(props,0); pos integer:=2; stop integer;
        n integer; tag integer; k text; v jsonb; fields jsonb:='{}'; num numeric;
        type_key constant text:='4a4d5354797065';
    BEGIN
        IF octet_length(props)>8192 OR octet_length(subject)>8192 THEN
            RAISE EXCEPTION 'selector metadata too large';
        END IF;
        IF names ? type_key THEN
            fields:=jsonb_set(fields,ARRAY[type_key],to_jsonb(encode(subject,'hex')));
        END IF;
        IF (flags & 32)=0 THEN RETURN fields; END IF;
        IF (flags & 128)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF (flags & 64)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF pos+4>octet_length(props) THEN RAISE EXCEPTION 'missing table length'; END IF;
        n:=('x'||encode(substring(props FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
        pos:=pos+4;
        IF n<0 OR n>octet_length(props)-pos THEN RAISE EXCEPTION 'invalid header length'; END IF;
        stop:=pos+n;
        FOR i IN 1..256 LOOP
            EXIT WHEN pos=stop;
            n:=get_byte(props,pos);
            k:=encode(substring(props FROM pos+2 FOR n),'hex');
            pos:=pos+1+n;
            tag:=get_byte(props,pos);
            pos:=pos+1;
            CASE
                WHEN tag IN (83,120,65,70) THEN
                    IF pos+4>stop THEN RAISE EXCEPTION 'missing field length'; END IF;
                    n:=('x'||encode(substring(props FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
                    pos:=pos+4;
                WHEN tag IN (116,98,66) THEN n:=1;
                WHEN tag IN (115,117) THEN n:=2;
                WHEN tag IN (73,105,102) THEN n:=4;
                WHEN tag=68 THEN n:=5;
                WHEN tag IN (108,76,100,84) THEN n:=8;
                WHEN tag=86 THEN n:=0;
                ELSE RAISE EXCEPTION 'invalid field type';
            END CASE;
            IF n<0 OR n>stop-pos THEN RAISE EXCEPTION 'invalid field length'; END IF;
            IF k<>type_key AND names ? k AND tag<>86 THEN
                IF tag=83 THEN
                    v:=to_jsonb(encode(substring(props FROM pos+1 FOR n),'hex'));
                ELSIF tag=116 THEN
                    IF get_byte(props,pos)>1 THEN RAISE EXCEPTION 'invalid boolean'; END IF;
                    v:=to_jsonb(get_byte(props,pos)=1);
                ELSIF tag IN (98,66,115,117,73,105,108,76) THEN
                    num:=CASE WHEN tag IN (98,115,73,76) AND get_byte(props,pos)>=128 THEN -1 ELSE 0 END;
                    FOR j IN 0..n-1 LOOP
                        num:=num*256+get_byte(props,pos+j);
                    END LOOP;
                    v:=to_jsonb(num);
                ELSE
                    -- Present but not comparable to any supported literal.
                    v:='{}';
                END IF;
                fields:=jsonb_set(fields,ARRAY[k],v);
            END IF;
            pos:=pos+n;
        END LOOP;
        IF pos<>stop THEN RAISE EXCEPTION 'invalid header table'; END IF;
        RETURN fields;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.message_matches(pattern bytea,program jsonb,subject bytea,props bytea)
    RETURNS boolean IMMUTABLE LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        ops jsonb; instr jsonb; op text; field jsonb; value jsonb; fields jsonb;
        stack boolean[]; depth integer:=0;
    BEGIN
        IF program IS NULL OR NOT (program ? 'ops') THEN
            RETURN amqp.subject_matches(pattern,program,subject);
        END IF;
        -- SQL NULL here signals a link-local resource limit to dispatch.
        IF props IS NULL OR octet_length(subject)>8192 THEN RETURN NULL; END IF;
        stack:=array_fill(NULL::boolean,ARRAY[64]);
        fields:=amqp.selector_values(props,subject,program->'names');
        ops:=program->'ops';
        IF jsonb_array_length(ops) NOT BETWEEN 1 AND 250 THEN RAISE EXCEPTION 'invalid predicates'; END IF;
        FOR i IN 0..jsonb_array_length(ops)-1 LOOP
            instr:=ops->i;
            op:=instr->>0;
            IF op='!' THEN
                stack[depth]:=NOT stack[depth];
            ELSIF op IN ('&','|') THEN
                depth:=depth-1;
                stack[depth]:=CASE WHEN op='&' THEN stack[depth] AND stack[depth+1]
                                   ELSE stack[depth] OR stack[depth+1] END;
            ELSE
                depth:=depth+1;
                field:=fields->(instr->>1);
                value:=instr->2;
                stack[depth]:=CASE
                    WHEN op IN ('T','F') THEN op='T'
                    WHEN op='Z' THEN field IS NULL
                    WHEN op='P' THEN field IS NOT NULL
                    WHEN op='S' AND jsonb_typeof(field)='string' THEN field=value
                    WHEN op='I' AND jsonb_typeof(field)='string' THEN value ? (field #>> '{}')
                    WHEN op IN ('t','f') AND jsonb_typeof(field)='boolean' THEN field=to_jsonb(op='t')
                    WHEN jsonb_typeof(field)='number' THEN
                        CASE op WHEN '=' THEN field=value WHEN '<' THEN field<value
                            WHEN '>' THEN field>value WHEN 'L' THEN field<=value WHEN 'G' THEN field>=value END
                END;
            END IF;
            IF depth NOT BETWEEN 1 AND 64 THEN RAISE EXCEPTION 'invalid predicate stack'; END IF;
        END LOOP;
        -- Preserve UNKNOWN through NOT, AND and OR. Only TRUE selects.
        IF depth<>1 THEN RAISE EXCEPTION 'invalid predicate result'; END IF;
        RETURN stack[1] IS TRUE;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.selection_window(q bigint,after_seq bigint)
    RETURNS TABLE(id bigint,subject bytea,metadata bytea) STABLE STRICT LANGUAGE sql
    SET search_path=pg_catalog,pg_temp AS $f$
        SELECT c.seq,amqp.message_subject(m.properties,m.routing_key),
            CASE WHEN octet_length(m.properties)<=8192 THEN m.properties END
        FROM amqp.filter_sequences(q,after_seq) WITH ORDINALITY c(seq,ord)
        CROSS JOIN LATERAL (
            SELECT properties,routing_key,expires_at FROM amqp.messages WHERE queue_id=q AND seq=c.seq LIMIT 1
        ) m WHERE m.expires_at IS NULL OR m.expires_at>statement_timestamp()
        ORDER BY c.ord
    $f$;

CREATE OR REPLACE FUNCTION amqp.update_head_expiry()
 RETURNS trigger
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'pg_temp'
AS $function$
    DECLARE returned bigint; single_mode boolean; instant timestamptz;
            subject bytea; metadata bytea; winner record;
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
            SELECT m.seq,amqp.message_subject(m.properties,m.routing_key),
                   CASE WHEN octet_length(m.properties)<=8192 THEN m.properties END
                INTO STRICT NEW.handoff_seq,subject,metadata FROM amqp.messages m
                WHERE m.queue_id=NEW.queue_id ORDER BY m.seq DESC LIMIT 1;
            SELECT s.owner_id,s.token,s.ready_until,s.subject_filter,s.topic_program
                INTO winner FROM amqp.subscriptions s
                WHERE s.queue_id=NEW.queue_id AND s.expires>instant
                    AND (single_mode OR (s.ready_until>instant
                        AND (NEW.lease_until<=instant OR NEW.lease_owner=s.owner_id)
                        AND (s.subject_filter IS NULL OR
                            amqp.message_matches(s.subject_filter,s.topic_program,subject,metadata) IS TRUE)))
                ORDER BY CASE WHEN NOT single_mode THEN s.priority END DESC,
                    s.last_turn,s.owner_id,s.token LIMIT 1;
            IF FOUND AND winner.ready_until>instant
               AND (NEW.lease_until<=instant OR NEW.lease_owner=winner.owner_id)
               AND (winner.subject_filter IS NULL OR
                   amqp.message_matches(winner.subject_filter,winner.topic_program,subject,metadata) IS TRUE) THEN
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
            SELECT id,octet_length(subject)>8192 OR (program ? 'ops' AND metadata IS NULL) INTO selected,too_large
                FROM amqp.selection_window(p_queue,state.cursor_seq) WITH ORDINALITY
                WHERE amqp.message_matches(wanted,program,subject,metadata) IS NOT FALSE ORDER BY ordinality LIMIT 1;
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
                WITH candidates AS MATERIALIZED (SELECT subject,metadata FROM amqp.selection_window(q,after_seq))
                SELECT s.owner_id,s.token,s.priority,s.ready_until,s.subject_filter,s.topic_program INTO winner FROM amqp.subscriptions s
                    WHERE s.queue_id=q AND s.expires>instant AND s.ready_until>instant
                        AND (pinned IS NULL OR s.owner_id=pinned)
                        AND (s.subject_filter IS NULL OR backlog>256 OR recover
                            OR EXISTS (SELECT 1 FROM candidates c WHERE
                                amqp.message_matches(s.subject_filter,s.topic_program,c.subject,c.metadata) IS NOT FALSE))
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

    UPDATE amqp.schema_version SET version=55;
END
$property_filters$;
