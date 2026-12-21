DO $boolean_selectors$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=54 THEN RETURN; END IF;

    -- An empty inclusion set matches nothing. An empty exclusion set
    -- matches every subject. Keep the existing representation for all
    -- nonconstant predicates and the existing generated column.
    CREATE OR REPLACE FUNCTION amqp.compile_selector(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        items jsonb:='{}'; pos integer:=5; n integer; total integer:=octet_length(pattern);
    BEGIN
        IF total NOT BETWEEN 5 AND 255 OR substring(pattern FROM 1 FOR 4)<>decode('ff4a4d53','hex')
           OR get_byte(pattern,4)>1 THEN RAISE EXCEPTION 'invalid selector'; END IF;
        FOR i IN 1..85 LOOP
            EXIT WHEN pos=total;
            n:=get_byte(pattern,pos);
            pos:=pos+1;
            IF pos+n>total THEN RAISE EXCEPTION 'invalid selector length'; END IF;
            items:=jsonb_set(items,ARRAY[encode(substring(pattern FROM pos+1 FOR n),'hex')],'true');
            pos:=pos+n;
        END LOOP;
        IF pos<>total THEN RAISE EXCEPTION 'too many selector items'; END IF;
        RETURN jsonb_build_object('selector',items,'negative',get_byte(pattern,4)=1);
    END
    $f$;

    UPDATE amqp.schema_version SET version=54;
END
$boolean_selectors$;
