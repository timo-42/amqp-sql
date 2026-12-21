DO $forward$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=49 THEN RETURN; END IF;

    -- Hand a newly staged rejection to the listener that settled it.
    -- The ordinary outbox lease recovers a crash between the two commits.
    CREATE OR REPLACE FUNCTION amqp.reject_one(broker bigint, recipient bigint,
                                               delivery_tag bigint, maximum bigint)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint,item bigint)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        selected bigint;
    BEGIN
        SELECT o.seq INTO selected FROM amqp.outstanding o
          JOIN amqp.dead_sources s ON s.queue_id=o.queue_id
          JOIN amqp.queues q ON q.id=o.queue_id AND q.vhost=amqp.active_vhost()
          WHERE o.receiver=recipient AND o.tag=delivery_tag AND o.delivery IS NOT NULL;
        SELECT f.settled,f.oldest,f.due_tag INTO STRICT settled,oldest,due_tag
          FROM amqp.finish_deliveries(broker,recipient,delivery_tag,false,false,maximum,true) f;
        IF selected IS NOT NULL THEN
            UPDATE amqp.dead_letters SET due=clock_timestamp()+interval '1 second'
              WHERE seq=selected AND reason='rejected' RETURNING seq INTO item;
        END IF;
        RETURN NEXT;
    END
    $fn$;

    -- An idle worker can also discover expired heads. A fresh snapshot
    -- after sweeping makes the newly staged pointers visible immediately.
    CREATE OR REPLACE FUNCTION amqp.claim_letter(requested bigint)
    RETURNS SETOF amqp.dead_letters LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        selected bigint;
        instant timestamptz;
    BEGIN
        IF requested=0 THEN
            FOR attempt IN 1..2 LOOP
                instant:=clock_timestamp();
                SELECT d.seq INTO selected FROM amqp.dead_letters d
                 WHERE d.due<=instant
                   AND d.queue_id IN (SELECT id FROM amqp.queues WHERE vhost=amqp.active_vhost())
                 ORDER BY d.due,d.seq LIMIT 1 FOR UPDATE SKIP LOCKED;
                EXIT WHEN FOUND OR attempt=2;
                EXIT WHEN amqp.sweep_expired()=0;
            END LOOP;
        ELSIF requested>0 THEN
            SELECT d.seq INTO selected FROM amqp.dead_letters d
              JOIN amqp.queues q ON q.id=d.queue_id
              WHERE d.seq=requested AND q.vhost=amqp.active_vhost() AND d.reason='rejected'
              FOR UPDATE OF d SKIP LOCKED;
        END IF;
        IF selected IS NOT NULL THEN
            RETURN QUERY UPDATE amqp.dead_letters SET due=clock_timestamp()+interval '1 second'
              WHERE seq=selected RETURNING *;
        END IF;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=49;
END
$forward$;
