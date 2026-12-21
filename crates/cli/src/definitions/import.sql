    item record;
    obj jsonb;
    def jsonb;
    h text;
    host bigint;
    uid bigint;
    rule jsonb;
    exchange_name text;
    existing record;
    connections bigint;
    channels bigint;
    queues bigint;
    operation text;
    code bigint;
BEGIN
    -- serde_json normalizes duplicate object members. Check the original
    -- input independently before the first persistent mutation.
    IF NOT (SELECT convert_from(decode(data,'hex'),'UTF8') IS JSON OBJECT WITH UNIQUE KEYS
            FROM pg_temp.defs WHERE section='raw') THEN
        RAISE EXCEPTION 'duplicate member in definitions';
    END IF;
    LOCK TABLE amqp.vhosts IN SHARE ROW EXCLUSIVE MODE;
    FOR item IN SELECT section,data FROM pg_temp.defs WHERE section<>'raw' ORDER BY seq LIMIT 32768 LOOP
        obj:=convert_from(decode(item.data,'hex'),'UTF8')::jsonb;
        h:=obj->>'vhost';
        IF item.section='vhosts' THEN
            IF NOT EXISTS(SELECT FROM amqp.vhosts WHERE name=h) THEN
                IF (SELECT count(*) FROM amqp.vhosts)>=max_hosts THEN RAISE EXCEPTION 'vhost limit'; END IF;
                PERFORM amqp.create_vhost(h);
            END IF;
        END IF;
        IF item.section IN ('vhosts','parameters') THEN
            -- Missing or unlimited settings never remove an existing cap.
            connections:=nullif((obj->'limits'->>'max-connections')::bigint,-1);
            channels:=nullif((obj->'limits'->>'max-channels')::bigint,-1);
            queues:=nullif((obj->'limits'->>'max-queues')::bigint,-1);
            UPDATE amqp.vhosts SET max_connections=coalesce(connections,max_connections),
                max_channels=coalesce(channels,max_channels),
                max_queues=coalesce(queues,max_queues)
            WHERE name=h AND (connections IS NULL OR max_connections IS NULL OR max_connections=connections)
                AND (channels IS NULL OR max_channels IS NULL OR max_channels=channels)
                AND (queues IS NULL OR max_queues IS NULL OR max_queues=queues);
            IF NOT FOUND THEN RAISE EXCEPTION 'unknown vhost or limit conflict'; END IF;
            CONTINUE;
        END IF;
        SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=h FOR UPDATE;
        PERFORM set_config('amqp.vhost_id',host::text,true);
        IF item.section IN ('permissions','topic_permissions') THEN
            SELECT id INTO STRICT uid FROM amqp.users WHERE username=obj->>'user' FOR UPDATE;
            SELECT * INTO existing FROM amqp.vhost_access WHERE account=uid AND vhost=host FOR UPDATE;
            IF item.section='permissions' THEN
                IF NOT FOUND THEN
                    INSERT INTO amqp.vhost_access(account,vhost,permissions,configure_pattern,write_pattern,read_pattern)
                    VALUES(uid,host,decode(obj->>'program','hex'),obj->>'configure',obj->>'write',obj->>'read');
                ELSIF existing.permissions<>decode(obj->>'program','hex')
                    OR existing.configure_pattern<>obj->>'configure'
                    OR existing.write_pattern<>obj->>'write' OR existing.read_pattern<>obj->>'read' THEN
                    RAISE EXCEPTION 'permission conflict';
                END IF;
            ELSE
                IF NOT FOUND THEN RAISE EXCEPTION 'missing vhost grant'; END IF;
                exchange_name:=obj->>'exchange';
                rule:=jsonb_build_array(obj->>'write',obj->>'read',obj->>'program');
                IF NOT (existing.topic_rules ? exchange_name) THEN
                    UPDATE amqp.vhost_access SET topic_rules=topic_rules || jsonb_build_object(exchange_name,rule)
                    WHERE account=uid AND vhost=host;
                ELSIF existing.topic_rules->exchange_name<>rule THEN
                    RAISE EXCEPTION 'topic permission conflict';
                END IF;
            END IF;
        ELSIF item.section IN ('policies','operator_policies') THEN
            def:=obj->'definition';
            SELECT * INTO existing FROM pg_temp.definition_policies p
            WHERE p.vhost=host AND p.name=obj->>'name' AND p.scope=obj->>'scope'
                AND p.is_operator=(obj->>'operator')::boolean;
            IF FOUND THEN
                IF existing.definition<>def OR existing.pattern<>obj->>'pattern'
                    OR existing.priority<>(obj->>'priority')::bigint THEN
                    RAISE EXCEPTION 'policy conflict';
                END IF;
            ELSIF obj->>'scope'='streams' THEN
                PERFORM amqp.change_stream_policy(h,(obj->>'operator')::boolean,obj->>'name',
                    obj->>'pattern',decode(obj->>'program','hex'),(obj->>'priority')::bigint,
                    (def->>'max-length-bytes')::bigint,left(def->>'max-age',-1)::bigint*1000);
            ELSIF obj->>'scope'='exchanges' THEN
                PERFORM amqp.change_exchange_policy(h,(obj->>'operator')::boolean,obj->>'name',
                    obj->>'pattern',decode(obj->>'program','hex'),(obj->>'priority')::bigint,def->>'alternate-exchange');
            ELSE
                PERFORM amqp.change_queue_policy(h,(obj->>'operator')::boolean,obj->>'name',
                    obj->>'pattern',decode(obj->>'program','hex'),(obj->>'priority')::bigint,
                    (def->>'max-length')::bigint,(def->>'overflow')='reject-publish',
                    (def->>'expires')::bigint,(def->>'consumer-timeout')::bigint,
                    (def->>'max-length-bytes')::bigint,(def->>'delivery-limit')::bigint,
                    def->>'dead-letter-exchange',def->>'dead-letter-routing-key');
            END IF;
        ELSIF item.section='queues' AND (obj->>'stream')::boolean THEN
            PERFORM amqp.open_stream(obj->>'name',byte_cap,lease_cap,queue_cap,(obj->>'bytes')::bigint,
                (obj->>'age')::bigint,decode(obj->>'metadata','hex'));
        ELSIF item.section='queues' THEN
            PERFORM amqp.open_queue(obj->>'name',(obj->>'durable')::boolean,(obj->>'auto')::boolean,
                byte_cap,lease_cap,0,0,false,false,queue_cap,(obj->>'max')::bigint,(obj->>'bytes')::bigint,
                (obj->>'overflow')::bigint,(obj->>'ttl')::bigint,(obj->>'expires')::bigint,(obj->>'single')::boolean,
                (obj->>'priority')::bigint,(obj->>'limit')::bigint,convert_from(decode(obj->>'dlx','hex'),'UTF8'),
                decode(obj->>'key','hex'),(obj->>'timeout')::bigint,(obj->>'quorum')::boolean,decode(obj->>'metadata','hex'));
        ELSE
            operation:=obj->>'op';
            IF operation='bind' THEN
                PERFORM amqp.queue_access(obj->>'destination',0,0,'bind');
            END IF;
            code:=amqp.topology(operation,obj->>'source',obj->>'type',obj->>'destination',
                decode(obj->>'key','hex'),(obj->>'flags')::bigint,exchange_cap,binding_cap,
                decode(obj->>'args','hex'),decode(obj->>'metadata','hex'));
            IF code IS DISTINCT FROM 0 THEN RAISE EXCEPTION 'topology conflict'; END IF;
        END IF;
    END LOOP;
END
$import$;
COMMIT;
