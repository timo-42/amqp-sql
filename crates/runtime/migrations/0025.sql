DO $grant_revisions$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=25 THEN RETURN; END IF;
    ALTER TABLE amqp.vhost_access
        ADD COLUMN revision bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE),
        ADD CONSTRAINT vhost_access_revision UNIQUE (revision),
        ADD CONSTRAINT positive_grant_revision CHECK (revision>0);

    -- Password rotation invalidates active sessions in the same commit.
    CREATE FUNCTION amqp.rotate_grants() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $fn$
    BEGIN
        UPDATE amqp.vhost_access SET revision=DEFAULT WHERE account=NEW.id;
        RETURN NEW;
    END
    $fn$;
    CREATE TRIGGER rotate_grants AFTER UPDATE OF username,salt,verifier ON amqp.users
        FOR EACH ROW EXECUTE FUNCTION amqp.rotate_grants();
    UPDATE amqp.schema_version SET version=25;
END
$grant_revisions$;
