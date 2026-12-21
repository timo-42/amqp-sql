DO $selector_patterns$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=56 THEN RETURN; END IF;

    -- Basic strings may contain NUL or arbitrary binary data. Validate
    -- multibyte scalars without converting them to PostgreSQL text.
    CREATE OR REPLACE FUNCTION amqp.utf8_width(data bytea,pos integer)
    RETURNS integer IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE b integer:=get_byte(data,pos); n integer; c integer;
    BEGIN
        IF b<128 THEN RETURN 1;
        ELSIF b BETWEEN 194 AND 223 THEN n:=2;
        ELSIF b BETWEEN 224 AND 239 THEN n:=3;
        ELSIF b BETWEEN 240 AND 244 THEN n:=4;
        ELSE RETURN NULL; END IF;
        IF pos+n>octet_length(data) THEN RETURN NULL; END IF;
        FOR i IN 1..n-1 LOOP
            c:=get_byte(data,pos+i);
            IF c NOT BETWEEN 128 AND 191 OR (i=1 AND (
                (b=224 AND c<160) OR (b=237 AND c>=160) OR
                (b=240 AND c<144) OR (b=244 AND c>=144)
            )) THEN RETURN NULL; END IF;
        END LOOP;
        RETURN n;
    END
    $f$;

    -- Bit i represents the position before token i. Coalesce consecutive
    -- percent wildcards so skipping one token always closes the epsilon path.
    CREATE OR REPLACE FUNCTION amqp.compile_like(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        pos integer:=0; n integer:=0; b integer; width integer; k text;
        many bit(256):=B'0'::bit(256); single_mask bit(256):=B'0'::bit(256); mask bit(256); literals jsonb:='{}';
    BEGIN
        IF octet_length(pattern)>255 THEN RAISE EXCEPTION 'oversize LIKE pattern'; END IF;
        FOR i IN 1..255 LOOP
            EXIT WHEN pos=octet_length(pattern);
            b:=get_byte(pattern,pos);
            width:=1;
            IF b=255 THEN
                IF n>0 AND get_bit(many,n-1)=1 THEN pos:=pos+1; CONTINUE; END IF;
                many:=set_bit(many,n,1);
            ELSIF b=254 THEN
                single_mask:=set_bit(single_mask,n,1);
            ELSE
                IF b>=128 THEN width:=amqp.utf8_width(pattern,pos); END IF;
                IF width IS NULL THEN RAISE EXCEPTION 'invalid LIKE literal'; END IF;
                k:=encode(substring(pattern FROM pos+1 FOR width),'hex');
                mask:=coalesce((literals->>k)::bit(256),B'0'::bit(256));
                literals:=jsonb_set(literals,ARRAY[k],to_jsonb(set_bit(mask,n,1)));
            END IF;
            pos:=pos+width;
            n:=n+1;
        END LOOP;
        RETURN jsonb_build_object('end',n,'many',many,'one',single_mask,'literals',literals);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.like_matches(program jsonb,data bytea)
    RETURNS boolean IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        many bit(256):=(program->>'many')::bit(256);
        single_mask bit(256):=(program->>'one')::bit(256);
        literals jsonb:=program->'literals'; finish integer:=(program->>'end')::integer;
        active bit(256):=B'1'::bit(256); mask bit(256);
        pos integer:=0; total integer:=octet_length(data); width integer; k text;
    BEGIN
        IF total>8192 THEN RETURN NULL; END IF;
        active:=active | ((active & many)>>1);
        FOR i IN 1..total LOOP
            EXIT WHEN pos=total;
            width:=CASE WHEN get_byte(data,pos)<128 THEN 1 ELSE amqp.utf8_width(data,pos) END;
            IF width IS NULL THEN RETURN NULL; END IF;
            k:=encode(substring(data FROM pos+1 FOR width),'hex');
            mask:=coalesce((literals->>k)::bit(256),B'0'::bit(256));
            active:=(active & many) | ((active & (single_mask | mask))>>1);
            active:=active | ((active & many)>>1);
            pos:=pos+width;
        END LOOP;
        RETURN get_bit(active,finish)=1;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.compile_predicates(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        pos integer:=5; total integer:=octet_length(pattern); depth integer:=0;
        ops jsonb:='[]'; names jsonb:='{}'; op text; k text; v jsonb;
        n integer; stop integer;
    BEGIN
        IF total NOT BETWEEN 6 AND 255 OR substring(pattern FROM 1 FOR 5)<>decode('ff4a4d5302','hex')
            THEN RAISE EXCEPTION 'invalid predicate program'; END IF;
        FOR i IN 1..250 LOOP
            EXIT WHEN pos=total;
            op:=chr(get_byte(pattern,pos));
            pos:=pos+1;
            k:=NULL;
            v:=NULL;
            IF op IN ('&','|','!') THEN
                IF op<>'!' THEN depth:=depth-1; END IF;
                IF depth<1 THEN RAISE EXCEPTION 'predicate stack underflow'; END IF;
            ELSE
                depth:=depth+1;
                IF depth>64 THEN RAISE EXCEPTION 'predicate stack overflow'; END IF;
                IF op NOT IN ('T','F') THEN
                    n:=get_byte(pattern,pos);
                    pos:=pos+1;
                    IF n=0 OR pos+n>total THEN RAISE EXCEPTION 'invalid property name'; END IF;
                    k:=encode(substring(pattern FROM pos+1 FOR n),'hex');
                    names:=jsonb_set(names,ARRAY[k],'true');
                    pos:=pos+n;
                    IF op IN ('S','I','W') THEN
                        n:=get_byte(pattern,pos);
                        pos:=pos+1;
                        stop:=pos+n;
                        IF stop>total THEN RAISE EXCEPTION 'invalid string comparison'; END IF;
                        IF op='W' THEN
                            v:=amqp.compile_like(substring(pattern FROM pos+1 FOR n));
                            pos:=stop;
                        ELSIF op='S' THEN
                            v:=to_jsonb(encode(substring(pattern FROM pos+1 FOR n),'hex'));
                            pos:=stop;
                        ELSE
                            IF n=0 THEN RAISE EXCEPTION 'empty membership list'; END IF;
                            v:='{}';
                            FOR j IN 1..85 LOOP
                                EXIT WHEN pos=stop;
                                n:=get_byte(pattern,pos);
                                pos:=pos+1;
                                IF pos+n>stop THEN RAISE EXCEPTION 'invalid list item'; END IF;
                                v:=jsonb_set(v,ARRAY[encode(substring(pattern FROM pos+1 FOR n),'hex')],'true');
                                pos:=pos+n;
                            END LOOP;
                            IF pos<>stop THEN RAISE EXCEPTION 'too many list items'; END IF;
                        END IF;
                    ELSIF op='B' THEN
                        IF pos+16>total THEN RAISE EXCEPTION 'missing range endpoint'; END IF;
                        v:=jsonb_build_array(
                            ('x'||encode(substring(pattern FROM pos+1 FOR 8),'hex'))::bit(64)::bigint,
                            ('x'||encode(substring(pattern FROM pos+9 FOR 8),'hex'))::bit(64)::bigint);
                        pos:=pos+16;
                    ELSIF op IN ('=','<','>','L','G') THEN
                        IF pos+8>total THEN RAISE EXCEPTION 'missing integer'; END IF;
                        v:=to_jsonb(('x'||encode(substring(pattern FROM pos+1 FOR 8),'hex'))::bit(64)::bigint);
                        pos:=pos+8;
                    ELSIF op NOT IN ('t','f','P','Z') THEN
                        RAISE EXCEPTION 'invalid selector opcode';
                    END IF;
                END IF;
            END IF;
            ops:=ops||jsonb_build_array(jsonb_build_array(op,k,v));
        END LOOP;
        IF depth<>1 OR pos<>total THEN RAISE EXCEPTION 'invalid predicate result'; END IF;
        RETURN jsonb_build_object('ops',ops,'names',names);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.message_matches(pattern bytea,program jsonb,subject bytea,props bytea)
    RETURNS boolean IMMUTABLE LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        ops jsonb; instr jsonb; op text; field jsonb; value jsonb; fields jsonb;
        stack boolean[]; depth integer:=0;
    BEGIN
        IF program IS NULL OR NOT (program ? 'ops') THEN
            RETURN amqp.subject_matches(pattern,program,subject);
        END IF;
        -- SQL NULL here signals a link-local resource limit to dispatch.
        IF props IS NULL OR octet_length(subject)>8192 THEN RETURN NULL; END IF;
        stack:=array_fill(NULL::boolean,ARRAY[64]);
        fields:=amqp.selector_values(props,subject,program->'names');
        ops:=program->'ops';
        IF jsonb_array_length(ops) NOT BETWEEN 1 AND 250 THEN RAISE EXCEPTION 'invalid predicates'; END IF;
        FOR i IN 0..jsonb_array_length(ops)-1 LOOP
            instr:=ops->i;
            op:=instr->>0;
            IF op='!' THEN
                stack[depth]:=NOT stack[depth];
            ELSIF op IN ('&','|') THEN
                depth:=depth-1;
                stack[depth]:=CASE WHEN op='&' THEN stack[depth] AND stack[depth+1]
                                   ELSE stack[depth] OR stack[depth+1] END;
            ELSE
                depth:=depth+1;
                field:=fields->(instr->>1);
                value:=instr->2;
                stack[depth]:=CASE
                    WHEN op IN ('T','F') THEN op='T'
                    WHEN op='Z' THEN field IS NULL
                    WHEN op='P' THEN field IS NOT NULL
                    WHEN op='W' AND jsonb_typeof(field)='string' THEN
                        amqp.like_matches(value,decode(field #>> '{}','hex'))
                    WHEN op='B' AND jsonb_typeof(field)='number' THEN field BETWEEN (value->0) AND (value->1)
                    WHEN op='S' AND jsonb_typeof(field)='string' THEN field=value
                    WHEN op='I' AND jsonb_typeof(field)='string' THEN value ? (field #>> '{}')
                    WHEN op IN ('t','f') AND jsonb_typeof(field)='boolean' THEN field=to_jsonb(op='t')
                    WHEN jsonb_typeof(field)='number' THEN
                        CASE op WHEN '=' THEN field=value WHEN '<' THEN field<value
                            WHEN '>' THEN field>value WHEN 'L' THEN field<=value WHEN 'G' THEN field>=value END
                END;
            END IF;
            IF depth NOT BETWEEN 1 AND 64 THEN RAISE EXCEPTION 'invalid predicate stack'; END IF;
        END LOOP;
        -- Preserve UNKNOWN through NOT, AND and OR. Only TRUE selects.
        IF depth<>1 THEN RAISE EXCEPTION 'invalid predicate result'; END IF;
        RETURN stack[1] IS TRUE;
    END
    $f$;

    UPDATE amqp.schema_version SET version=56;
END
$selector_patterns$;
