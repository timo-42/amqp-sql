WITH picked AS (SELECT * FROM amqp.claim_letter($1::bigint))
 SELECT coalesce(l.seq,0::bigint),coalesce(q.name,''),coalesce(l.reason,''),
 coalesce(floor(extract(epoch from l.died))::bigint,0::bigint),
 coalesce(m.exchange_name,''::bytea),coalesce(m.routing_key,''::bytea),
 coalesce(l.target,s.exchange_name,''),
 (CASE WHEN l.target IS NULL THEN s.routing_key ELSE l.target_key END) IS NOT NULL,
 coalesce(CASE WHEN l.target IS NULL THEN s.routing_key ELSE l.target_key END,''::bytea),
 m.death_path IS NOT NULL,coalesce(l.modified_properties,m.properties,''::bytea)
 FROM (VALUES(1)) dummy(n) LEFT JOIN picked l ON true
 LEFT JOIN amqp.queues q ON q.id=l.queue_id LEFT JOIN amqp.dead_sources s ON s.queue_id=l.queue_id
 LEFT JOIN LATERAL (
    SELECT death_path,properties,exchange_name,routing_key
    FROM amqp.messages WHERE seq=l.seq LIMIT 1
 ) m ON true
