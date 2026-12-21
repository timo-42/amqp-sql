DO $selectors$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=53 THEN RETURN; END IF;

    -- The wire parser emits the tag, negation byte and length-prefixed
    -- literals. Store a set so each candidate needs one membership check.
    CREATE OR REPLACE FUNCTION amqp.compile_selector(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        items jsonb:='{}'; pos integer:=5; n integer; total integer:=octet_length(pattern);
    BEGIN
        IF total NOT BETWEEN 6 AND 255 OR substring(pattern FROM 1 FOR 4)<>decode('ff4a4d53','hex')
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

    -- Keep the generated column and existing topic programs in place.
    CREATE OR REPLACE FUNCTION amqp.compile_subject(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        hashes bit(257):=B'0'::bit(257); stars bit(257):=B'0'::bit(257); mask bit(257);
        literals jsonb:='{}'; word text; n integer:=0; previous_hash boolean:=false; last_hash integer:=-1;
    BEGIN
        IF octet_length(pattern)>255 THEN RAISE EXCEPTION 'topic filter too long'; END IF;
        -- An AMQP topic expression is UTF-8. FF reserves a disjoint
        -- namespace for internally compiled selector operands.
        IF substring(pattern FROM 1 FOR 4)=decode('ff4a4d53','hex') THEN
            RETURN amqp.compile_selector(pattern);
        END IF;
        FOREACH word IN ARRAY string_to_array(encode(pattern,'escape'),'.') LOOP
            IF word COLLATE "C"='#' THEN
                IF previous_hash THEN CONTINUE; END IF;
                last_hash:=n;
                hashes:=set_bit(hashes,n,1);
                previous_hash:=true;
            ELSE
                previous_hash:=false;
                IF word COLLATE "C"='*' THEN
                    stars:=set_bit(stars,n,1);
                ELSE
                    mask:=coalesce((literals->>word)::bit(257),B'0'::bit(257));
                    literals:=jsonb_set(literals,ARRAY[word],to_jsonb(set_bit(mask,n,1)));
                END IF;
            END IF;
            n:=n+1;
        END LOOP;
        RETURN jsonb_build_object('end',n,'many',hashes,'one',stars,'words',literals,'last',last_hash);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.subject_matches(pattern bytea,program jsonb,subject bytea)
    RETURNS boolean IMMUTABLE LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        hashes bit(257); stars bit(257); active bit(257):=B'1'::bit(257); mask bit(257);
        literals jsonb; words text[]; finish integer; last_hash integer;
        total integer; i integer:=1;
    BEGIN
        IF program IS NULL THEN RETURN pattern=subject; END IF;
        -- Oversized Basic metadata cannot fit the outgoing transfer prefix.
        -- Signal an indeterminate match so only this link is detached.
        IF octet_length(subject)>8192 THEN RETURN NULL; END IF;
        IF program ? 'selector' THEN
            IF jsonb_typeof(program->'selector') IS DISTINCT FROM 'object'
               OR jsonb_typeof(program->'negative') IS DISTINCT FROM 'boolean' THEN
                RAISE EXCEPTION 'invalid selector program';
            END IF;
            RETURN ((program->'selector') ? encode(subject,'hex')) <> (program->>'negative')::boolean;
        END IF;
        hashes:=(program->>'many')::bit(257);
        stars:=(program->>'one')::bit(257);
        literals:=program->'words';
        finish:=(program->>'end')::integer;
        last_hash:=(program->>'last')::integer;
        IF hashes IS NULL OR stars IS NULL OR finish IS NULL OR finish NOT BETWEEN 0 AND 256
           OR last_hash IS NULL OR last_hash< -1 OR last_hash>=finish
           OR jsonb_typeof(literals) IS DISTINCT FROM 'object' THEN
            RAISE EXCEPTION 'invalid topic filter';
        END IF;
        -- Adjacent hashes were collapsed. One shift therefore takes all
        -- zero-word transitions, both initially and after each word.
        active:=active | ((active & hashes) >> 1);
        words:=string_to_array(encode(subject,'escape'),'.');
        total:=cardinality(words);
        IF last_hash<0 AND total<>finish THEN RETURN false; END IF;
        FOR step IN 1..total LOOP
            EXIT WHEN i>total;
            -- On first reaching the final hash, only one alignment can
            -- consume the rest: the fixed-length suffix at the very end.
            IF last_hash>=0 AND get_bit(active,last_hash)=1 THEN
                IF last_hash+1=finish THEN RETURN true; END IF;
                IF total-i+1<finish-last_hash-1 THEN RETURN false; END IF;
                i:=total-(finish-last_hash-1)+1;
                active:=set_bit(B'0'::bit(257),last_hash+1,1);
                last_hash:=-1;
            END IF;
            mask:=coalesce((literals->>words[i])::bit(257),B'0'::bit(257));
            i:=i+1;
            active:=(active & hashes) | ((active & (stars | mask)) >> 1);
            IF active=B'0'::bit(257) THEN RETURN false; END IF;
            active:=active | ((active & hashes) >> 1);
        END LOOP;
        RETURN get_bit(active,finish)=1;
    END
    $f$;

    UPDATE amqp.schema_version SET version=53;
END
$selectors$;
