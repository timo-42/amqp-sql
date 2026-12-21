-- Account listeners share a channel/session budget by vhost. Keep
-- per-connection lease counts authoritative for close and crash recovery.
DO $host_channels$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=66 THEN RETURN; END IF;
    ALTER TABLE amqp.vhosts
        ADD COLUMN IF NOT EXISTS channel_count bigint NOT NULL DEFAULT 0 CHECK(channel_count>=0),
        ADD COLUMN IF NOT EXISTS max_channels bigint CHECK(max_channels BETWEEN 0 AND 4294967295);

    -- Include expired leases until their ordinary cleanup subtracts them.
    LOCK TABLE amqp.connection_leases IN SHARE ROW EXCLUSIVE MODE;
    UPDATE amqp.vhosts h SET channel_count=coalesce((
        SELECT sum(l.channels)::bigint FROM amqp.connection_leases l WHERE l.vhost=h.id
    ),0);

    -- Lock in the same order as connection release (host, lease, user).
    -- A failed admission cannot change either total.
    CREATE OR REPLACE FUNCTION amqp.change_channels(broker bigint, token bigint, opening boolean)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE lease amqp.connection_leases; host bigint:=amqp.active_vhost(); full_host boolean;
    BEGIN
        SELECT channel_count>=max_channels INTO STRICT full_host
            FROM amqp.vhosts WHERE id=host FOR NO KEY UPDATE;
        SELECT * INTO STRICT lease FROM amqp.connection_leases
            WHERE owner_id=broker AND client=token AND vhost=host
                AND expires>clock_timestamp() FOR UPDATE;
        IF opening THEN
            IF full_host THEN RETURN 0; END IF;
            UPDATE amqp.users SET channel_count=channel_count+1
                WHERE id=lease.account AND (max_channels IS NULL OR channel_count<max_channels);
            IF NOT FOUND THEN RETURN 0; END IF;
            PERFORM account FROM amqp.vhost_access WHERE account=lease.account
                AND vhost=lease.vhost AND revision=lease.revision FOR SHARE;
            IF NOT FOUND THEN RAISE EXCEPTION 'stale grant'; END IF;
        ELSIF NOT opening THEN
            UPDATE amqp.users SET channel_count=channel_count-1 WHERE id=lease.account;
        ELSE
            RAISE EXCEPTION 'missing channel operation';
        END IF;
        UPDATE amqp.connection_leases SET channels=channels+CASE WHEN opening THEN 1 ELSE -1 END
            WHERE owner_id=broker AND client=token AND expires>clock_timestamp();
        IF NOT FOUND THEN RAISE EXCEPTION 'expired connection'; END IF;
        UPDATE amqp.vhosts SET channel_count=channel_count+CASE WHEN opening THEN 1 ELSE -1 END
            WHERE id=host;
        RETURN 1;
    END
    $fn$;

    -- Reclaim across hosts so a stopped listener cannot permanently
    -- consume a user's global allowance. Never nest locks across hosts.
    CREATE OR REPLACE FUNCTION amqp.release_connections(broker bigint, token bigint)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE host bigint; item record; removed bigint:=0; released bigint:=0;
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
                RETURNING account,channels INTO item;
            IF NOT FOUND THEN RETURN 0; END IF;
            UPDATE amqp.users SET connection_count=connection_count-1,
                channel_count=channel_count-item.channels WHERE id=item.account;
            UPDATE amqp.vhosts SET connection_count=connection_count-1,
                channel_count=channel_count-item.channels WHERE id=host;
            RETURN 1;
        END IF;
        FOR item IN
            WITH candidates AS (
                SELECT owner_id,client FROM amqp.connection_leases
                WHERE vhost=host AND expires<=statement_timestamp()
                ORDER BY expires LIMIT 64 FOR UPDATE
            ), gone AS (
                DELETE FROM amqp.connection_leases l USING candidates c
                WHERE l.owner_id=c.owner_id AND l.client=c.client RETURNING l.account,l.channels
            ) SELECT account,count(*) AS n,sum(channels)::bigint AS channels FROM gone GROUP BY account ORDER BY account
        LOOP
            UPDATE amqp.users SET connection_count=connection_count-item.n,
                channel_count=channel_count-item.channels WHERE id=item.account;
            removed:=removed+item.n;
            released:=released+item.channels;
        END LOOP;
        UPDATE amqp.vhosts SET connection_count=connection_count-removed,
            channel_count=channel_count-released WHERE id=host;
        RETURN removed;
    END
    $fn$;
    UPDATE amqp.schema_version SET version=66;
END
$host_channels$;
