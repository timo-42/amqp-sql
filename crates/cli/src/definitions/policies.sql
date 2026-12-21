SELECT vhost,is_operator,name,priority,pattern,'queues' AS scope,
    jsonb_strip_nulls(jsonb_build_object('delivery-limit',delivery_limit,
    'dead-letter-exchange',dlx,'dead-letter-routing-key',dead_key,'max-length-bytes',max_bytes,
    'expires',expires_ms,'consumer-timeout',consumer_ms,'max-length',max_length,
    'overflow',CASE reject_publish WHEN true THEN 'reject-publish' WHEN false THEN 'drop-head' END)) AS definition
FROM amqp.queue_policies
UNION ALL
SELECT vhost,is_operator,name,priority,pattern,'exchanges',
    jsonb_build_object('alternate-exchange',alternate)
FROM amqp.exchange_policies
UNION ALL
SELECT vhost,is_operator,name,priority,pattern,'streams',
    jsonb_strip_nulls(jsonb_build_object('max-length-bytes',max_bytes,
        'max-age',(max_age_ms/1000)::text||'s'))
FROM amqp.stream_policies
