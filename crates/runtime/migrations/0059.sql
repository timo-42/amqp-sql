DO $selector_arithmetic$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=59 THEN RETURN; END IF;

    CREATE OR REPLACE FUNCTION amqp.compile_predicates(pattern bytea)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        pos integer:=5; total integer:=octet_length(pattern); depth integer:=0;
        ops jsonb:='[]'; names jsonb:='{}'; op text; k text; v jsonb;
        n integer; stop integer;
        numbers jsonb:='[]'; level integer:=0;
    BEGIN
        IF total NOT BETWEEN 6 AND 255 OR substring(pattern FROM 1 FOR 5)<>decode('ff4a4d5302','hex')
            THEN RAISE EXCEPTION 'invalid predicate program'; END IF;
        FOR i IN 1..250 LOOP
            EXIT WHEN pos=total;
            op:=chr(get_byte(pattern,pos));
            pos:=pos+1;
            k:=NULL;
            v:=NULL;
            -- Each numeric run reduces to a single boolean comparison.
            IF op IN ('D','N','~','+','-','*','/') THEN
                IF op='D' THEN
                    n:=get_byte(pattern,pos);
                    pos:=pos+1;
                    IF n=0 OR pos+n>total THEN RAISE EXCEPTION 'invalid arithmetic property'; END IF;
                    k:=encode(substring(pattern FROM pos+1 FOR n),'hex');
                    names:=jsonb_set(names,ARRAY[k],'true');
                    names:=jsonb_set(names,ARRAY['i'||k],'true');
                    pos:=pos+n;
                    level:=level+1;
                ELSIF op='N' THEN
                    IF pos+8>total THEN RAISE EXCEPTION 'missing numeric literal'; END IF;
                    v:=to_jsonb(('x'||encode(substring(pattern FROM pos+1 FOR 8),'hex'))::bit(64)::bigint);
                    pos:=pos+8;
                    level:=level+1;
                ELSIF op<>'~' THEN
                    level:=level-1;
                END IF;
                IF level NOT BETWEEN 1 AND 64 THEN RAISE EXCEPTION 'invalid arithmetic stack'; END IF;
                numbers:=numbers||jsonb_build_array(jsonb_build_array(op,k,v));
                CONTINUE;
            ELSIF op IN ('q','l','g','m','M','R') THEN
                IF level<>(CASE WHEN op='R' THEN 3 ELSE 2 END) THEN
                    RAISE EXCEPTION 'invalid arithmetic comparison';
                END IF;
                v:=jsonb_build_array(op,numbers);
                op:='A';
                numbers:='[]';
                level:=0;
            ELSIF level<>0 OR op='A' THEN
                RAISE EXCEPTION 'incomplete arithmetic predicate';
            END IF;
            IF op IN ('&','|','!') THEN
                IF op<>'!' THEN depth:=depth-1; END IF;
                IF depth<1 THEN RAISE EXCEPTION 'predicate stack underflow'; END IF;
            ELSE
                depth:=depth+1;
                IF depth>64 THEN RAISE EXCEPTION 'predicate stack overflow'; END IF;
                IF op NOT IN ('T','F','A') THEN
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
        IF depth<>1 OR pos<>total OR level<>0 THEN RAISE EXCEPTION 'invalid predicate result'; END IF;
        RETURN jsonb_build_object('ops',ops,'names',names);
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.selector_values(props bytea,subject bytea,names jsonb)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE flags integer:=get_byte(props,0); pos integer:=2; stop integer;
        n integer; tag integer; k text; v jsonb; fields jsonb:='{}'; num numeric;
        type_key constant text:='4a4d5354797065';
    BEGIN
        IF octet_length(props)>8192 OR octet_length(subject)>8192 THEN
            RAISE EXCEPTION 'selector metadata too large';
        END IF;
        IF names ? type_key THEN
            fields:=jsonb_set(fields,ARRAY[type_key],to_jsonb(encode(subject,'hex')));
        END IF;
        IF (flags & 32)=0 THEN RETURN fields; END IF;
        IF (flags & 128)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF (flags & 64)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF pos+4>octet_length(props) THEN RAISE EXCEPTION 'missing table length'; END IF;
        n:=('x'||encode(substring(props FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
        pos:=pos+4;
        IF n<0 OR n>octet_length(props)-pos THEN RAISE EXCEPTION 'invalid header length'; END IF;
        stop:=pos+n;
        FOR i IN 1..256 LOOP
            EXIT WHEN pos=stop;
            n:=get_byte(props,pos);
            k:=encode(substring(props FROM pos+2 FOR n),'hex');
            pos:=pos+1+n;
            tag:=get_byte(props,pos);
            pos:=pos+1;
            CASE
                WHEN tag IN (83,120,65,70) THEN
                    IF pos+4>stop THEN RAISE EXCEPTION 'missing field length'; END IF;
                    n:=('x'||encode(substring(props FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
                    pos:=pos+4;
                WHEN tag IN (116,98,66) THEN n:=1;
                WHEN tag IN (115,117) THEN n:=2;
                WHEN tag IN (73,105,102) THEN n:=4;
                WHEN tag=68 THEN n:=5;
                WHEN tag IN (108,76,100,84) THEN n:=8;
                WHEN tag=86 THEN n:=0;
                ELSE RAISE EXCEPTION 'invalid field type';
            END CASE;
            IF n<0 OR n>stop-pos THEN RAISE EXCEPTION 'invalid field length'; END IF;
            IF k<>type_key AND names ? k AND tag<>86 THEN
                IF tag=83 THEN
                    v:=to_jsonb(encode(substring(props FROM pos+1 FOR n),'hex'));
                ELSIF tag=116 THEN
                    IF get_byte(props,pos)>1 THEN RAISE EXCEPTION 'invalid boolean'; END IF;
                    v:=to_jsonb(get_byte(props,pos)=1);
                ELSIF tag IN (98,66,115,117,73,105,108,76) THEN
                    num:=CASE WHEN tag IN (98,115,73,76) AND get_byte(props,pos)>=128 THEN -1 ELSE 0 END;
                    FOR j IN 0..n-1 LOOP
                        num:=num*256+get_byte(props,pos+j);
                    END LOOP;
                    v:=to_jsonb(num);
                    -- A non-hex prefix keeps type hints separate from property keys.
                    IF tag IN (98,66,115,117,73) AND names ? ('i'||k) THEN
                        fields:=jsonb_set(fields,ARRAY['i'||k],'true');
                    END IF;
                ELSE
                    -- Present but not comparable to any supported literal.
                    v:='{}';
                END IF;
                fields:=jsonb_set(fields,ARRAY[k],v);
            END IF;
            pos:=pos+n;
        END LOOP;
        IF pos<>stop THEN RAISE EXCEPTION 'invalid header table'; END IF;
        RETURN fields;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.numeric_predicate(program jsonb,fields jsonb)
    RETURNS boolean IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        ops jsonb:=program->1; instr jsonb; op text; value jsonb;
        stack numeric[]:=array_fill(NULL::numeric,ARRAY[64]); depth integer:=0;
        narrow boolean[]:=array_fill(false,ARRAY[64]);
        x numeric; y numeric; lhs jsonb; rhs jsonb;
    BEGIN
        IF jsonb_array_length(ops) NOT BETWEEN 2 AND 249 THEN RAISE EXCEPTION 'invalid numeric program'; END IF;
        -- Bare property equality also works for two strings or two booleans.
        IF program->>0='q' AND jsonb_array_length(ops)=2 AND ops->0->>0='D' AND ops->1->>0='D' THEN
            lhs:=fields->(ops->0->>1);
            rhs:=fields->(ops->1->>1);
            IF jsonb_typeof(lhs) IN ('boolean','string','number') AND jsonb_typeof(lhs)=jsonb_typeof(rhs) THEN
                RETURN lhs=rhs;
            END IF;
            RETURN NULL;
        END IF;
        FOR i IN 0..jsonb_array_length(ops)-1 LOOP
            instr:=ops->i;
            op:=instr->>0;
            IF op IN ('D','N') THEN
                depth:=depth+1;
                IF depth>64 THEN RAISE EXCEPTION 'numeric stack overflow'; END IF;
                value:=CASE WHEN op='D' THEN fields->(instr->>1) ELSE instr->2 END;
                narrow[depth]:=CASE WHEN op='D' THEN fields ? ('i'||(instr->>1))
                                    ELSE value::numeric BETWEEN -2147483648 AND 2147483647 END;
                IF jsonb_typeof(value) IS DISTINCT FROM 'number' THEN
                    stack[depth]:=NULL;
                ELSE
                    stack[depth]:=value::numeric;
                END IF;
            ELSE
                IF op='~' THEN
                    x:=-stack[depth];
                ELSE
                    y:=stack[depth];
                    depth:=depth-1;
                    narrow[depth]:=narrow[depth] AND narrow[depth+1];
                    x:=stack[depth];
                    CASE op
                        WHEN '+' THEN x:=x+y;
                        WHEN '-' THEN x:=x-y;
                        WHEN '*' THEN x:=x*y;
                        WHEN '/' THEN x:=div(x,nullif(y,0));
                        ELSE RAISE EXCEPTION 'invalid numeric operation';
                    END CASE;
                END IF;
                IF depth<1 THEN RAISE EXCEPTION 'numeric stack underflow'; END IF;
                -- Java integer arithmetic. Reduce each intermediate before
                -- using it in another operation, including MIN_VALUE / -1.
                IF narrow[depth] AND x NOT BETWEEN -2147483648 AND 2147483647 THEN
                    x:=mod(x,4294967296);
                    IF x>2147483647 THEN x:=x-4294967296;
                    ELSIF x< -2147483648 THEN x:=x+4294967296;
                    END IF;
                ELSIF x NOT BETWEEN -9223372036854775808 AND 9223372036854775807 THEN
                    x:=mod(x,18446744073709551616);
                    IF x>9223372036854775807 THEN x:=x-18446744073709551616;
                    ELSIF x< -9223372036854775808 THEN x:=x+18446744073709551616;
                    END IF;
                END IF;
                stack[depth]:=x;
            END IF;
        END LOOP;
        op:=program->>0;
        IF depth<>(CASE WHEN op='R' THEN 3 ELSE 2 END) THEN RAISE EXCEPTION 'invalid numeric result'; END IF;
        RETURN CASE op WHEN 'q' THEN stack[1]=stack[2] WHEN 'l' THEN stack[1]<stack[2]
            WHEN 'g' THEN stack[1]>stack[2] WHEN 'm' THEN stack[1]<=stack[2]
            WHEN 'M' THEN stack[1]>=stack[2] WHEN 'R' THEN stack[1] BETWEEN stack[2] AND stack[3] END;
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
                    WHEN op='A' THEN amqp.numeric_predicate(value,fields)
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

    UPDATE amqp.schema_version SET version=59;
END
$selector_arithmetic$;
