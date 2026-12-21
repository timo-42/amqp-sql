DO $accounts$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=24 THEN RETURN; END IF;
    CREATE TABLE amqp.users (
        id bigint GENERATED ALWAYS AS IDENTITY (MAXVALUE 4294967295 NO CYCLE) PRIMARY KEY,
        username text COLLATE "C" UNIQUE NOT NULL CHECK(octet_length(username) BETWEEN 1 AND 255),
        salt bytea NOT NULL CHECK(octet_length(salt)=16),
        verifier bytea NOT NULL CHECK(octet_length(verifier)=32)
    );
    CREATE TABLE amqp.vhost_access (
        account bigint NOT NULL REFERENCES amqp.users ON DELETE CASCADE,
        vhost bigint NOT NULL REFERENCES amqp.vhosts ON DELETE CASCADE,
        PRIMARY KEY(account,vhost)
    );
    REVOKE ALL ON amqp.users, amqp.vhost_access FROM PUBLIC;
    UPDATE amqp.schema_version SET version=24;
END
$accounts$;
