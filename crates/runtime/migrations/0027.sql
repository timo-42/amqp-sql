DO $topics$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=27 THEN RETURN; END IF;
    CREATE FUNCTION amqp.topic_program(rules jsonb) RETURNS bytea
    LANGUAGE plpgsql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        item record;
        n smallint:=0;
        result bytea:=''::bytea;
        name_bytes bytea;
    BEGIN
        IF jsonb_typeof(rules)<>'object' OR octet_length(rules::text)>65536 THEN
            RAISE EXCEPTION 'invalid topic permissions';
        END IF;
        FOR item IN SELECT key,value FROM jsonb_each(rules) ORDER BY key COLLATE "C" LIMIT 17 LOOP
            n:=n+1;
            name_bytes:=convert_to(item.key,'UTF8');
            IF n>16 OR octet_length(name_bytes) NOT BETWEEN 1 AND 255
               OR jsonb_typeof(item.value)<>'array' OR jsonb_array_length(item.value)<>3
               OR jsonb_typeof(item.value->0)<>'string' OR jsonb_typeof(item.value->1)<>'string'
               OR jsonb_typeof(item.value->2)<>'string'
               OR octet_length(item.value->>0)>255 OR octet_length(item.value->>1)>255 THEN
                RAISE EXCEPTION 'invalid topic rule or too many rules';
            END IF;
            result:=result||int2send(octet_length(name_bytes)::smallint)||name_bytes||decode(item.value->>2,'hex');
            IF octet_length(result)>16382 THEN RAISE EXCEPTION 'topic policy too large'; END IF;
        END LOOP;
        RETURN int2send(n)||result;
    END
    $fn$;
    ALTER TABLE amqp.vhost_access
        ADD COLUMN topic_rules jsonb NOT NULL DEFAULT '{}'::jsonb,
        ADD COLUMN topic_policy bytea GENERATED ALWAYS AS (amqp.topic_program(topic_rules)) STORED;
    DROP TRIGGER rotate_permissions ON amqp.vhost_access;
    CREATE TRIGGER rotate_permissions AFTER UPDATE OF permissions,topic_rules ON amqp.vhost_access
        FOR EACH ROW WHEN (OLD.permissions IS DISTINCT FROM NEW.permissions OR
                           OLD.topic_policy IS DISTINCT FROM NEW.topic_policy)
        EXECUTE FUNCTION amqp.rotate_permissions();
    UPDATE amqp.schema_version SET version=27;
END
$topics$;
