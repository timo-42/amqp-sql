DO $forward_batch$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=52 THEN RETURN; END IF;
    -- Set the default separately so pre-upgrade work stays unassigned.
    ALTER TABLE amqp.dead_letters ADD COLUMN IF NOT EXISTS staged xid8;
    ALTER TABLE amqp.dead_letters ALTER COLUMN staged SET DEFAULT pg_current_xact_id();
    CREATE INDEX IF NOT EXISTS dead_staged ON amqp.dead_letters(staged,seq);

    -- One nontransactional Basic settlement per implicit transaction. Include
    -- evictions of older messages that were not in the settled tag range.
    CREATE OR REPLACE FUNCTION amqp.finish_and_reserve(broker bigint, recipient bigint,
        delivery_tag bigint, many boolean, retry boolean, maximum bigint, failed boolean, budget bigint)
    RETURNS TABLE(settled bigint,oldest bigint,due_tag bigint,items bytea)
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        IF budget IS NULL OR budget NOT BETWEEN 1 AND 32 THEN
            RAISE EXCEPTION 'invalid forwarding budget';
        END IF;
        SELECT f.settled,f.oldest,f.due_tag INTO STRICT settled,oldest,due_tag
          FROM amqp.finish_deliveries(broker,recipient,delivery_tag,many,retry,maximum,failed) f;
        WITH selected AS (
            SELECT d.seq FROM amqp.dead_letters d
             WHERE d.staged=pg_current_xact_id() ORDER BY d.seq LIMIT budget
        ), reserved AS (
            UPDATE amqp.dead_letters d SET due=clock_timestamp()+interval '1 second'
              FROM selected s WHERE d.seq=s.seq RETURNING d.seq
        )
        SELECT coalesce(string_agg(int8send(seq),''::bytea ORDER BY seq),''::bytea)
          INTO items FROM reserved;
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
              WHERE d.seq=requested AND q.vhost=amqp.active_vhost()
              FOR UPDATE OF d SKIP LOCKED;
        END IF;
        IF selected IS NOT NULL THEN
            RETURN QUERY UPDATE amqp.dead_letters SET due=clock_timestamp()+interval '1 second'
              WHERE seq=selected RETURNING *;
        END IF;
    END
    $fn$;

    UPDATE amqp.schema_version SET version=52;
END
$forward_batch$;
