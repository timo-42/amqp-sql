-- Read every section in a single snapshot. Exclude built-in exchanges,
-- private queues and the bindings that disappear with them.
public_queues AS (
    SELECT q.* FROM amqp.queues q WHERE exclusive_owner IS NULL AND q.name NOT LIKE 'amq.gen-%'
      AND NOT EXISTS (SELECT FROM amqp.dynamic_nodes n WHERE n.queue_id=q.id)
),
hosts AS (
    SELECT name,jsonb_strip_nulls(jsonb_build_object(
        'max-queues',max_queues,'max-connections',max_connections,'max-channels',max_channels)) AS limits FROM amqp.vhosts
),
items(section, item) AS (
    SELECT 'vhosts',jsonb_build_object('name',name,'limits',limits) FROM hosts
    UNION ALL
    SELECT 'parameters',jsonb_build_object('vhost',name,'component','vhost-limits',
        'name','limits','value',limits) FROM hosts WHERE limits<>'{}'::jsonb
    UNION ALL
    SELECT 'permissions',jsonb_build_object('vhost',v.name,'user',u.username,
        'configure',g.configure_pattern,'write',g.write_pattern,'read',g.read_pattern,
        'program',encode(g.permissions,'hex'))
    FROM amqp.vhost_access g JOIN amqp.vhosts v ON v.id=g.vhost JOIN amqp.users u ON u.id=g.account
    UNION ALL
    SELECT 'topic_permissions',jsonb_build_object('vhost',v.name,'user',u.username,
        'exchange',t.key,'write',t.value->>0,'read',t.value->>1,'program',t.value->>2)
    FROM amqp.vhost_access g JOIN amqp.vhosts v ON v.id=g.vhost JOIN amqp.users u ON u.id=g.account
    CROSS JOIN LATERAL jsonb_each(g.topic_rules) t
    UNION ALL
    SELECT CASE WHEN p.is_operator THEN 'operator_policies' ELSE 'policies' END,
        jsonb_build_object('vhost',v.name,'name',p.name,'pattern',p.pattern,'priority',p.priority,
                           'apply-to',p.scope,'definition',p.definition)
    FROM policies p JOIN amqp.vhosts v ON v.id=p.vhost
    UNION ALL
    SELECT 'exchanges',jsonb_build_object('vhost',v.name,'name',e.name,'type',e.kind,'durable',e.durable,
        'auto_delete',e.auto_delete,'internal',e.internal,'meta',encode(e.metadata,'hex'),
        'alternate',convert_from(e.arguments,'UTF8'))
    FROM amqp.exchanges e JOIN amqp.vhosts v ON v.id=e.vhost WHERE e.name<>'' AND e.name NOT LIKE 'amq.%'
    UNION ALL
    SELECT 'queues',jsonb_build_object('vhost',v.name,'name',q.name,'durable',q.durable,
        'auto_delete',q.auto_delete,'type',CASE WHEN d.stream_next IS NOT NULL THEN 'stream' WHEN d.quorum THEN 'quorum' ELSE 'classic' END,
        'meta',encode(q.metadata,'hex'),'settings',encode(q.arguments,'hex'),'timeout',coalesce(q.consumer_timeout,0),
        'dlx',s.exchange_name,'dead_key',convert_from(s.routing_key,'UTF8'))
    FROM public_queues q JOIN amqp.vhosts v ON v.id=q.vhost JOIN amqp.dispatch d ON d.queue_id=q.id
    LEFT JOIN amqp.dead_sources s ON s.queue_id=q.id
    UNION ALL
    SELECT 'bindings',jsonb_build_object('vhost',v.name,'source',src.name,
        'destination_type',CASE WHEN q.id IS NULL THEN 'exchange' ELSE 'queue' END,
        'destination',coalesce(q.name,e.name),'routing_key',convert_from(b.routing_key,'UTF8'),
        'meta',encode(b.arguments,'hex'))
    FROM amqp.bindings b JOIN amqp.vhosts v ON v.id=b.vhost JOIN amqp.exchanges src ON src.id=b.source
    LEFT JOIN public_queues q ON q.id=b.target_queue LEFT JOIN amqp.exchanges e ON e.id=b.target_exchange
    WHERE q.id IS NOT NULL OR e.id IS NOT NULL
),
lines AS MATERIALIZED (
    SELECT jsonb_build_array(section,item)::text AS line FROM items LIMIT 32769
),
budget AS (
    SELECT count(*)<=32768 AND sum(octet_length(line)+1)<=16777216 AS fits FROM lines
)
SELECT line FROM lines,budget WHERE fits
UNION ALL SELECT 'null' FROM budget WHERE fits IS NOT TRUE
ORDER BY 1;
COMMIT;
