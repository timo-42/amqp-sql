-- Configuration durability for queue publishers. A live lease belongs to
-- a broker incarnation, connection generation and link slot, never a handle.
DO $targets$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=68 THEN RETURN; END IF;
    CREATE TABLE IF NOT EXISTS amqp.durable_targets (
        vhost bigint NOT NULL, container bytea NOT NULL CHECK(octet_length(container) BETWEEN 1 AND 255),
        link_name bytea NOT NULL CHECK(octet_length(link_name) BETWEEN 1 AND 255),
        account bigint REFERENCES amqp.users ON DELETE CASCADE,
        queue_id bigint NOT NULL, config bytea NOT NULL CHECK(octet_length(config)=3),
        owner_id bigint, client bigint, channel bigint, expires timestamptz,
        generation xid8 NOT NULL,
        PRIMARY KEY(vhost,container,link_name),
        UNIQUE(owner_id,client,channel),
        CHECK(num_nonnulls(owner_id,client,channel,expires) IN (0,4)),
        FOREIGN KEY(vhost,queue_id) REFERENCES amqp.queues(vhost,id) ON DELETE CASCADE
    );
    CREATE INDEX IF NOT EXISTS targets_queue ON amqp.durable_targets(queue_id);
    CREATE INDEX IF NOT EXISTS targets_account ON amqp.durable_targets(account);

    CREATE OR REPLACE FUNCTION amqp.attach_target(n text,own bigint,peer bigint,ch bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE host bigint:=amqp.active_vhost(); q bigint; saved amqp.durable_targets;
    BEGIN
        PERFORM 1 FROM amqp.vhosts WHERE id=host FOR NO KEY UPDATE;
        SELECT id INTO q FROM amqp.queues WHERE vhost=host AND name=n AND durable AND NOT auto_delete
            AND exclusive_owner IS NULL FOR KEY SHARE;
        IF NOT FOUND THEN
            IF EXISTS(SELECT FROM amqp.queues WHERE vhost=host AND name=n) THEN RETURN -406; END IF;
            RETURN 0;
        END IF;
        SELECT * INTO saved FROM amqp.durable_targets WHERE vhost=host AND container=cid AND link_name=lname FOR UPDATE;
        IF FOUND THEN
            IF saved.account IS DISTINCT FROM nullif(uid,0) THEN RETURN -403; END IF;
            IF saved.queue_id<>q OR saved.config<>settings THEN RETURN -406; END IF;
            IF saved.expires>clock_timestamp() THEN RETURN -405; END IF;
        ELSIF maximum<=0 OR (SELECT count(*) FROM (SELECT FROM amqp.durable_targets
              WHERE vhost=host LIMIT maximum) bounded)>=maximum THEN RETURN -506;
        END IF;
        INSERT INTO amqp.durable_targets VALUES(host,cid,lname,nullif(uid,0),q,settings,
            own,peer,ch,clock_timestamp()+interval '60 seconds',pg_current_xact_id())
            ON CONFLICT(vhost,container,link_name) DO UPDATE SET owner_id=own,client=peer,
            channel=ch,expires=excluded.expires,generation=excluded.generation;
        RETURN q;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.check_target(own bigint,peer bigint,ch bigint,q bigint,expected xid8 DEFAULT NULL)
    RETURNS xid8 LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE actual xid8;
    BEGIN
        SELECT generation INTO actual FROM amqp.durable_targets WHERE vhost=amqp.active_vhost() AND queue_id=q
            AND owner_id=own AND client=peer AND channel=ch AND expires>clock_timestamp() FOR SHARE;
        IF NOT FOUND OR (expected IS NOT NULL AND actual<>expected) THEN
            RAISE EXCEPTION 'lost target lease' USING ERRCODE='AQ405';
        END IF;
        RETURN actual;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.release_target(own bigint,peer bigint,ch bigint,forget boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF forget THEN
            DELETE FROM amqp.durable_targets WHERE vhost=amqp.active_vhost()
                AND owner_id=own AND client=peer AND channel=ch AND expires>clock_timestamp();
            IF NOT FOUND THEN RAISE EXCEPTION 'lost target lease' USING ERRCODE='AQ405'; END IF;
        ELSIF ch=0 THEN
            UPDATE amqp.durable_targets SET owner_id=NULL,client=NULL,channel=NULL,expires=NULL
                WHERE vhost=amqp.active_vhost() AND owner_id=own AND client=peer;
        ELSE
            UPDATE amqp.durable_targets SET owner_id=NULL,client=NULL,channel=NULL,expires=NULL
                WHERE vhost=amqp.active_vhost() AND owner_id=own AND client=peer AND channel=ch;
        END IF;
        RETURN 0;
    END
    $f$;
    UPDATE amqp.schema_version SET version=68;
END
$targets$;
