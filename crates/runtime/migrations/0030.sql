DO $limits$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=30 THEN RETURN; END IF;
    ALTER TABLE amqp.vhosts
        ADD COLUMN IF NOT EXISTS connection_count bigint NOT NULL DEFAULT 0 CHECK(connection_count>=0),
        ADD COLUMN IF NOT EXISTS max_connections bigint CHECK(max_connections BETWEEN 0 AND 4294967295);
    ALTER TABLE amqp.users
        ADD COLUMN IF NOT EXISTS connection_count bigint NOT NULL DEFAULT 0 CHECK(connection_count>=0),
        ADD COLUMN IF NOT EXISTS max_connections bigint CHECK(max_connections BETWEEN 0 AND 4294967295);

    -- IDs never cycle. A deleted account keeps its reservations until the
    -- affected clients disconnect or expire, even if its name is reused.
    CREATE TABLE IF NOT EXISTS amqp.connection_leases (
        owner_id bigint NOT NULL CHECK(owner_id>0),
        client bigint NOT NULL,
        vhost bigint NOT NULL REFERENCES amqp.vhosts,
        account bigint NOT NULL CHECK(account>0),
        revision bigint NOT NULL CHECK(revision>0),
        expires timestamptz NOT NULL,
        PRIMARY KEY(owner_id,client)
    );
    CREATE INDEX IF NOT EXISTS connection_expiry ON amqp.connection_leases(expires);
    CREATE INDEX IF NOT EXISTS host_connection_expiry ON amqp.connection_leases(vhost,expires);
    REVOKE ALL ON amqp.connection_leases FROM PUBLIC;

    CREATE OR REPLACE FUNCTION amqp.admit_connection(broker bigint, token bigint, uid bigint, rev bigint)
    RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint:=amqp.active_vhost();
    BEGIN
        -- Consistent lock order across admission and release. A failed
        -- check leaves no partial reservation, including at a zero limit.
        PERFORM id FROM amqp.vhosts WHERE id=host
            AND (max_connections IS NULL OR connection_count<max_connections) FOR UPDATE;
        IF NOT FOUND THEN RETURN false; END IF;
        PERFORM id FROM amqp.users WHERE id=uid
            AND (max_connections IS NULL OR connection_count<max_connections) FOR UPDATE;
        IF NOT FOUND THEN RETURN false; END IF;
        PERFORM account FROM amqp.vhost_access WHERE account=uid AND vhost=host AND revision=rev FOR SHARE;
        IF NOT FOUND THEN RETURN false; END IF;
        INSERT INTO amqp.connection_leases VALUES
            (broker,token,host,uid,rev,clock_timestamp()+interval '10 seconds');
        UPDATE amqp.vhosts SET connection_count=connection_count+1 WHERE id=host;
        UPDATE amqp.users SET connection_count=connection_count+1 WHERE id=uid;
        RETURN true;
    END
    $fn$;

    CREATE OR REPLACE FUNCTION amqp.review_connections(broker bigint, pairs bigint[])
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE mask bigint; instant timestamptz:=clock_timestamp();
    BEGIN
        IF cardinality(pairs) NOT BETWEEN 2 AND 126 OR cardinality(pairs)%2<>0
            OR array_ndims(pairs)<>1 OR array_lower(pairs,1)<>1 OR pairs IS NULL THEN
            RAISE EXCEPTION 'invalid review batch';
        END IF;
        WITH refreshed AS (
            UPDATE amqp.connection_leases c SET expires=instant+interval '10 seconds'
            FROM generate_series(1,cardinality(pairs),2) AS p(i), amqp.vhost_access g
            WHERE c.owner_id=broker AND c.client=pairs[i] AND c.revision=pairs[i+1]
                AND c.vhost=amqp.active_vhost() AND c.expires>instant
                AND g.account=c.account AND g.vhost=c.vhost AND g.revision=c.revision
            RETURNING p.i
        ) SELECT coalesce(bit_or(1::bigint << ((i-1)/2)),0) INTO mask FROM refreshed;
        RETURN mask;
    END
    $fn$;

    -- Reclaim across hosts so a stopped listener cannot permanently
    -- consume a user's global allowance. Never nest locks across hosts.
    CREATE OR REPLACE FUNCTION amqp.release_connections(broker bigint, token bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record; removed bigint:=0;
    BEGIN
        IF broker IS NULL THEN
            SELECT vhost INTO host FROM amqp.connection_leases WHERE expires<=statement_timestamp()
                ORDER BY expires LIMIT 1;
        ELSE
            SELECT vhost INTO host FROM amqp.connection_leases WHERE owner_id=broker AND client=token
                AND vhost=amqp.active_vhost();
        END IF;
        IF host IS NULL THEN RETURN 0; END IF;
        PERFORM id FROM amqp.vhosts WHERE id=host FOR UPDATE;
        IF broker IS NOT NULL THEN
            DELETE FROM amqp.connection_leases WHERE owner_id=broker AND client=token AND vhost=host
                RETURNING account INTO item;
            IF NOT FOUND THEN RETURN 0; END IF;
            UPDATE amqp.users SET connection_count=connection_count-1 WHERE id=item.account;
            UPDATE amqp.vhosts SET connection_count=connection_count-1 WHERE id=host;
            RETURN 1;
        END IF;
        FOR item IN
            WITH candidates AS (
                SELECT owner_id,client FROM amqp.connection_leases
                WHERE vhost=host AND expires<=statement_timestamp()
                ORDER BY expires LIMIT 64 FOR UPDATE
            ), gone AS (
                DELETE FROM amqp.connection_leases l USING candidates c
                WHERE l.owner_id=c.owner_id AND l.client=c.client RETURNING l.account
            ) SELECT account,count(*) AS n FROM gone GROUP BY account ORDER BY account
        LOOP
            UPDATE amqp.users SET connection_count=connection_count-item.n WHERE id=item.account;
            removed:=removed+item.n;
        END LOOP;
        UPDATE amqp.vhosts SET connection_count=connection_count-removed WHERE id=host;
        RETURN removed;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=30;
END
$limits$;
