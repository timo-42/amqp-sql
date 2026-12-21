DO $transactions$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=22 THEN RETURN; END IF;
    -- The publisher exists only inside this implicit transaction. There is
    -- no replay after uncertain commit, only resolution by transaction id.
    CREATE FUNCTION amqp.tx_publish(targets bigint[], versions bigint[], exchange_name bytea,
        routing_key bytea, props bytea, payload bytea, ttl bigint, priority bigint, names text[])
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE sender bigint; accepted boolean;
    BEGIN
        INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts WHERE name='/' RETURNING id INTO STRICT sender;
        IF exchange_name=''::bytea THEN
            accepted:=amqp.publish(sender,1,targets,exchange_name,routing_key,props,payload,ttl,-1,priority);
            PERFORM amqp.offer_replies(names,props,payload,ttl,-1);
        ELSE
            accepted:=amqp.publish_graph(sender,1,targets,versions,exchange_name,routing_key,props,payload,ttl,-1,priority);
        END IF;
        IF accepted IS DISTINCT FROM true THEN RAISE EXCEPTION 'transaction publish rejected'; END IF;
        DELETE FROM amqp.publishers WHERE id=sender;
        RETURN 0;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=22;
END
$transactions$;
