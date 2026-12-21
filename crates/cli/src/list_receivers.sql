visible AS (SELECT * FROM page ORDER BY container,link_name LIMIT 32)
SELECT jsonb_build_object(
    'next',CASE WHEN (SELECT count(*) FROM page)>32 THEN
        (SELECT jsonb_build_array(encode(container,'hex'),encode(link_name,'hex'))
         FROM visible ORDER BY container DESC,link_name DESC LIMIT 1) END,
    'receivers',coalesce(jsonb_agg(jsonb_build_object(
        'container_hex',encode(d.container,'hex'),'link_hex',encode(d.link_name,'hex'),
        'queue',q.name,'account',u.username,'durability',get_byte(d.config,0),
        'owner',d.owner_id::text,'token',d.token::text,
        'checkpoint',d.checkpoint::text,'pending',cardinality(d.pending),
        'parked',CASE WHEN NOT w.invalid THEN w.parked END,
        'parked_bytes',CASE WHEN NOT w.invalid THEN w.bytes END,
        'state',CASE WHEN w.invalid THEN 'inconsistent'
                     WHEN s.expires>statement_timestamp() THEN 'registered'
                     WHEN s.owner_id IS NOT NULL OR w.busy THEN 'recovering'
                     ELSE 'offline' END
    ) ORDER BY d.container,d.link_name),'[]'::jsonb))
FROM visible d JOIN amqp.queues q ON q.id=d.queue_id AND q.vhost=d.vhost
LEFT JOIN amqp.users u ON u.id=d.account
LEFT JOIN amqp.subscriptions s ON s.owner_id=d.owner_id AND s.token=d.token
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE epoch=0) parked,
           coalesce(sum(body_bytes) FILTER (WHERE epoch=0),0) bytes,
           bool_or(epoch<>0) busy,
           count(*)>8 OR coalesce(bool_or(queue_id<>d.queue_id OR delivery IS NULL OR
               d.checkpoint IS NOT NULL OR get_byte(d.config,0)<>2 OR (epoch=0 AND provisional)),false) invalid
    FROM (SELECT queue_id,epoch,body_bytes,delivery,provisional FROM amqp.outstanding
          WHERE source_owner=d.owner_id AND source_token=d.token LIMIT 9) claims
) w
HAVING EXISTS(SELECT FROM host);
COMMIT;
