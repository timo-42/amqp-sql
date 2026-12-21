DO $route_plan$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=65 THEN RETURN; END IF;
    -- One fresh snapshot per graph vertex. Reuse the plan across names,
    -- key arrays and downstream IDs, never a set of binding destinations.
    CREATE OR REPLACE FUNCTION amqp.route_snapshot(text,bytea[],bigint,bigint)
    RETURNS TABLE(exchange_id bigint,rev bigint,exchange_kind text,is_internal boolean,
                  alternate_id bigint,edges bytea)
    LANGUAGE plpgsql VOLATILE STRICT ROWS 1
    SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $fn$
    BEGIN
        IF $3 NOT BETWEEN 0 AND 4294967295 OR $4<0 THEN
            RAISE EXCEPTION 'invalid routing limits';
        END IF;
        RETURN QUERY
        SELECT coalesce(e.id,0::bigint),coalesce(e.revision,0::bigint),
         coalesce(e.kind,''),coalesce(e.internal,false),coalesce(a.id,0::bigint),coalesce(
         CASE WHEN e.kind='x-local-random' THEN (
            SELECT CASE WHEN count(*) OVER ()>$3::bigint THEN int8send(-1::bigint)
                        WHEN bool_or(q IS NULL OR invalid) OVER () THEN int8send(0::bigint)||int2send(0::smallint)
                        ELSE int8send(q)||int2send(0::smallint) END
            FROM (SELECT target_queue AS q,routing_key<>''::bytea OR arguments<>''::bytea AS invalid
                  FROM amqp.bindings WHERE source=e.id AND vhost=e.vhost LIMIT ($3::bigint+1)) local_queues
            ORDER BY random() LIMIT 1
         ) WHEN e.kind='x-modulus-hash' THEN (
            SELECT CASE WHEN count(*)>$3::bigint THEN int8send(-1::bigint)
                        WHEN bool_or(coalesce(x.name,q.name) IS NULL) THEN int8send(0::bigint)||int2send(0::smallint)
                        ELSE string_agg(int8send(coalesce(q.id,-x.id))||int2send(0::smallint),
                            ''::bytea ORDER BY q.id IS NOT NULL,convert_to(coalesce(x.name,q.name),'UTF8')) END
            FROM (SELECT target_queue,target_exchange FROM amqp.bindings
                  WHERE source=e.id AND vhost=e.vhost LIMIT ($3::bigint+1)) b
            LEFT JOIN amqp.queues q ON q.id=b.target_queue AND q.vhost=e.vhost
            LEFT JOIN amqp.exchanges x ON x.id=b.target_exchange AND x.vhost=e.vhost
         ) ELSE (
            SELECT CASE WHEN bool_or(b.unsupported)
                   THEN int8send(0::bigint)||int2send(0::smallint)
                   ELSE string_agg(int8send(b.destination)||int2send(octet_length(b.predicate)::smallint)||b.predicate,
                              ''::bytea ORDER BY b.destination) END
            FROM (
                -- Keep the exact key condition visible to the binding_source index.
                SELECT coalesce(target_queue,-target_exchange) AS destination,
                       routing_key AS predicate, arguments<>''::bytea AS unsupported
                  FROM amqp.bindings
                 WHERE e.kind='direct' AND source=e.id AND routing_key=ANY($2)
                UNION ALL
                SELECT coalesce(target_queue,-target_exchange),
                       CASE WHEN e.kind='headers' THEN arguments ELSE routing_key END,
                       e.kind<>'headers' AND arguments<>''::bytea
                  FROM amqp.bindings
                 WHERE e.kind<>'direct' AND source=e.id
                LIMIT ($3+1)
            ) b) END,''::bytea)
         FROM amqp.vhosts v LEFT JOIN amqp.exchanges e ON e.vhost=v.id
         AND (($4::bigint=0 AND e.name=$1::text) OR e.id=$4::bigint)
         LEFT JOIN amqp.exchanges a ON a.vhost=e.vhost AND coalesce(e.policy_alternate,e.arguments)<>''::bytea
         AND a.name=convert_from(coalesce(e.policy_alternate,e.arguments),'UTF8') WHERE v.id=amqp.active_vhost();
    END
    $fn$;
    -- A claim returns zero or one pointer, even for an expiry sweep.
    ALTER FUNCTION amqp.claim_letter(bigint) ROWS 1;
    UPDATE amqp.schema_version SET version=65;
END
$route_plan$;
