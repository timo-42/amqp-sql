DO $permissions$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=26 THEN RETURN; END IF;
    ALTER TABLE amqp.vhost_access
        ADD COLUMN configure_pattern text NOT NULL DEFAULT '.*' CHECK(octet_length(configure_pattern)<=255),
        ADD COLUMN write_pattern text NOT NULL DEFAULT '.*' CHECK(octet_length(write_pattern)<=255),
        ADD COLUMN read_pattern text NOT NULL DEFAULT '.*' CHECK(octet_length(read_pattern)<=255),
        ADD COLUMN permissions bytea NOT NULL DEFAULT decode('000101000101000101','hex')
            CHECK (octet_length(permissions) BETWEEN 9 AND 12294);
    CREATE FUNCTION amqp.rotate_permissions() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        UPDATE amqp.vhost_access SET revision=DEFAULT WHERE account=NEW.account AND vhost=NEW.vhost;
        RETURN NEW;
    END
    $fn$;
    CREATE TRIGGER rotate_permissions AFTER UPDATE OF permissions ON amqp.vhost_access
        FOR EACH ROW WHEN (OLD.permissions IS DISTINCT FROM NEW.permissions)
        EXECUTE FUNCTION amqp.rotate_permissions();
    UPDATE amqp.schema_version SET version=26;
END
$permissions$;
