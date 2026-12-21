DO $user_tags$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=28 THEN RETURN; END IF;
    CREATE FUNCTION amqp.valid_user_tags(tags text[]) RETURNS boolean
    LANGUAGE plpgsql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $fn$
    DECLARE
        tag text;
        previous text:='';
        code integer;
    BEGIN
        IF cardinality(tags)=0 THEN RETURN true; END IF;
        IF cardinality(tags)>32 OR array_ndims(tags)<>1 OR array_lower(tags,1)<>1 THEN
            RETURN false;
        END IF;
        FOREACH tag IN ARRAY tags LOOP
            IF tag IS NULL OR octet_length(tag) NOT BETWEEN 1 AND 64 OR tag COLLATE "C"<=previous THEN
                RETURN false;
            END IF;
            FOR i IN 1..char_length(tag) LOOP
                code:=ascii(substr(tag,i,1));
                IF code<32 OR code BETWEEN 127 AND 159 THEN RETURN false; END IF;
            END LOOP;
            previous:=tag;
        END LOOP;
        RETURN true;
    END
    $fn$;
    ALTER TABLE amqp.users ADD COLUMN tags text[] NOT NULL DEFAULT '{}'::text[]
        CHECK (amqp.valid_user_tags(tags));
    UPDATE amqp.schema_version SET version=28;
END
$user_tags$;
