-- Retain queue configurations and extend their namespace to named exchanges.
DO $targets$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=69 THEN RETURN; END IF;
    ALTER TABLE amqp.durable_targets
        ALTER COLUMN queue_id DROP NOT NULL,
        ADD COLUMN IF NOT EXISTS exchange_id bigint,
        DROP CONSTRAINT IF EXISTS target_exchange_fk,
        DROP CONSTRAINT IF EXISTS durable_targets_config_check,
        DROP CONSTRAINT IF EXISTS target_kind;
    ALTER TABLE amqp.durable_targets ADD CONSTRAINT target_exchange_fk
        FOREIGN KEY(vhost,exchange_id) REFERENCES amqp.exchanges(vhost,id) ON DELETE CASCADE,
        ADD CONSTRAINT target_kind CHECK(
        (queue_id IS NOT NULL AND exchange_id IS NULL AND octet_length(config)=3)
        OR (queue_id IS NULL AND exchange_id IS NOT NULL AND
            CASE WHEN octet_length(config) BETWEEN 4 AND 259 THEN
              get_byte(config,3)=1 OR (get_byte(config,3)=0 AND octet_length(config)=4)
            ELSE false END));
    CREATE INDEX IF NOT EXISTS targets_exchange ON amqp.durable_targets(exchange_id);

    CREATE OR REPLACE FUNCTION amqp.attach_target(n text,own bigint,peer bigint,ch bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); q bigint; e bigint; saved amqp.durable_targets;
    BEGIN
        PERFORM 1 FROM amqp.vhosts WHERE id=host FOR NO KEY UPDATE;
        IF octet_length(settings)=3 THEN
            SELECT id INTO q FROM amqp.queues WHERE vhost=host AND name=n AND durable AND NOT auto_delete
                AND exclusive_owner IS NULL FOR KEY SHARE;
            IF NOT FOUND THEN
                IF EXISTS(SELECT FROM amqp.queues WHERE vhost=host AND name=n) THEN RETURN -406; END IF;
                RETURN 0;
            END IF;
        ELSE
            SELECT id INTO e FROM amqp.exchanges WHERE vhost=host AND name=n AND durable AND NOT auto_delete
                AND NOT internal FOR KEY SHARE;
            IF NOT FOUND THEN
                IF EXISTS(SELECT FROM amqp.exchanges WHERE vhost=host AND name=n) THEN RETURN -406; END IF;
                RETURN 0;
            END IF;
        END IF;
        SELECT * INTO saved FROM amqp.durable_targets WHERE vhost=host AND container=cid AND link_name=lname FOR UPDATE;
        IF FOUND THEN
            IF saved.account IS DISTINCT FROM nullif(uid,0) THEN RETURN -403; END IF;
            IF saved.queue_id IS DISTINCT FROM q OR saved.exchange_id IS DISTINCT FROM e OR saved.config<>settings THEN RETURN -406; END IF;
            IF saved.expires>clock_timestamp() THEN RETURN -405; END IF;
        ELSIF maximum<=0 OR (SELECT count(*) FROM (SELECT FROM amqp.durable_targets
              WHERE vhost=host LIMIT maximum) bounded)>=maximum THEN RETURN -506;
        END IF;
        INSERT INTO amqp.durable_targets VALUES(host,cid,lname,nullif(uid,0),q,settings,
            own,peer,ch,clock_timestamp()+interval '60 seconds',pg_current_xact_id(),e)
            ON CONFLICT(vhost,container,link_name) DO UPDATE SET owner_id=own,client=peer,
            channel=ch,expires=excluded.expires,generation=excluded.generation;
        RETURN coalesce(q,e);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.check_target(own bigint,peer bigint,ch bigint,q bigint,expected xid8 DEFAULT NULL)
    RETURNS xid8 LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE actual xid8;
    BEGIN
        SELECT generation INTO actual FROM amqp.durable_targets WHERE vhost=amqp.active_vhost() AND coalesce(queue_id,-exchange_id)=q
            AND owner_id=own AND client=peer AND channel=ch AND expires>clock_timestamp() FOR SHARE;
        IF NOT FOUND OR (expected IS NOT NULL AND actual<>expected) THEN
            RAISE EXCEPTION 'lost target lease' USING ERRCODE='AQ405';
        END IF;
        RETURN actual;
    END
    $f$;

    UPDATE amqp.schema_version SET version=69;
END
$targets$;
