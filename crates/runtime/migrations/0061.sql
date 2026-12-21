DO $selector_headers$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=61 THEN RETURN; END IF;

    -- Mirror the Basic ID conversion on an AMQP 1.0 delivery. Work on
    -- bytes until a valid ASCII spelling has been established.
    CREATE OR REPLACE FUNCTION amqp.selector_id(raw bytea)
    RETURNS bytea IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        tail bytea; spelling text; rendered text:=''; b integer;
    BEGIN
        IF octet_length(raw)>255 THEN RAISE EXCEPTION 'oversize selector identifier'; END IF;
        IF substring(raw FROM 1 FOR 5)<>'AMQP_'::bytea THEN RETURN raw; END IF;
        IF substring(raw FROM 1 FOR 12)='AMQP_STRING:'::bytea THEN
            tail:=substring(raw FROM 13);
            IF substring(tail FROM 1 FOR 12) IN ('AMQP_STRING:'::bytea,'AMQP_BINARY:'::bytea)
                OR substring(tail FROM 1 FOR 10)='AMQP_UUID:'::bytea
                OR substring(tail FROM 1 FOR 11)='AMQP_ULONG:'::bytea THEN RETURN tail; END IF;
        ELSIF substring(raw FROM 1 FOR 11)='AMQP_ULONG:'::bytea THEN
            tail:=substring(raw FROM 12);
            spelling:=encode(tail,'escape');
            IF length(spelling) BETWEEN 1 AND 20 AND translate(spelling,'0123456789','')=''
                AND (length(spelling)=1 OR left(spelling,1)<>'0') THEN
                IF spelling::numeric<=18446744073709551615 THEN RETURN tail; END IF;
            END IF;
        ELSIF substring(raw FROM 1 FOR 10)='AMQP_UUID:'::bytea THEN
            spelling:=encode(substring(raw FROM 11),'escape');
            IF length(spelling)=36 AND substr(spelling,9,1)='-' AND substr(spelling,14,1)='-'
                AND substr(spelling,19,1)='-' AND substr(spelling,24,1)='-'
                AND translate(spelling,'0123456789abcdefABCDEF','')='----' THEN
                RETURN convert_to(translate(spelling,'ABCDEF','abcdef'),'UTF8');
            END IF;
        ELSIF substring(raw FROM 1 FOR 12)='AMQP_BINARY:'::bytea THEN
            spelling:=encode(substring(raw FROM 13),'escape');
            IF length(spelling)%2=0 AND translate(spelling,'0123456789abcdefABCDEF','')='' THEN
                tail:=decode(spelling,'hex');
                FOR i IN 0..octet_length(tail)-1 LOOP
                    b:=get_byte(tail,i);
                    rendered:=rendered||CASE WHEN b BETWEEN 32 AND 126 AND b<>92 THEN chr(b)
                        ELSE chr(92)||'x'||lpad(to_hex(b),2,'0') END;
                END LOOP;
                RETURN convert_to(rendered,'UTF8');
            END IF;
        END IF;
        RETURN raw;
    END
    $f$;

    -- pos points past the content type, encoding and field table. Only
    -- the seven remaining Basic fields through timestamp can affect a
    -- standard header selector. Absent IDs stay absent, including when
    -- there is a same-named application property.
    CREATE OR REPLACE FUNCTION amqp.selector_headers(props bytea,pos integer,names jsonb)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE
        flags integer:=(get_byte(props,0)<<8)+get_byte(props,1);
        total integer:=octet_length(props); n integer; seconds bigint;
        priority integer:=4; mode integer:=1; stamp jsonb:='0';
        result jsonb:='{}'; k text;
        priority_key constant text:=encode('JMSPriority'::bytea,'hex');
        mode_key constant text:=encode('JMSDeliveryMode'::bytea,'hex');
        time_key constant text:=encode('JMSTimestamp'::bytea,'hex');
        id_key constant text:=encode('JMSMessageID'::bytea,'hex');
        correlation_key constant text:=encode('JMSCorrelationID'::bytea,'hex');
    BEGIN
        IF pos<2 OR pos>total OR total>8192 THEN RAISE EXCEPTION 'invalid selector offset'; END IF;
        FOR bit_no IN REVERSE 12..6 LOOP
            CONTINUE WHEN (flags & (1<<bit_no))=0;
            IF bit_no=12 THEN
                mode:=get_byte(props,pos);
                IF mode NOT IN (1,2) THEN RAISE EXCEPTION 'invalid delivery mode'; END IF;
                pos:=pos+1;
            ELSIF bit_no=11 THEN
                priority:=get_byte(props,pos);
                pos:=pos+1;
            ELSIF bit_no=6 THEN
                IF pos+8>total THEN RAISE EXCEPTION 'truncated timestamp'; END IF;
                seconds:=('x'||encode(substring(props FROM pos+1 FOR 8),'hex'))::bit(64)::bigint;
                -- An unsigned Basic timestamp may exceed the signed millisecond domain.
                stamp:=CASE WHEN seconds BETWEEN 0 AND 9223372036854775
                    THEN to_jsonb(seconds*1000) ELSE '{}'::jsonb END;
            ELSE
                n:=get_byte(props,pos);
                pos:=pos+1;
                IF pos+n>total THEN RAISE EXCEPTION 'truncated Basic property'; END IF;
                k:=CASE bit_no WHEN 10 THEN correlation_key WHEN 7 THEN id_key END;
                IF k IS NOT NULL AND names ? k THEN
                    result:=jsonb_set(result,ARRAY[k],to_jsonb(encode(
                        amqp.selector_id(substring(props FROM pos+1 FOR n)),'hex')));
                END IF;
                pos:=pos+n;
            END IF;
        END LOOP;
        IF names ? priority_key THEN
            result:=jsonb_set(result,ARRAY[priority_key],to_jsonb(priority));
            IF names ? ('i'||priority_key) THEN result:=jsonb_set(result,ARRAY['i'||priority_key],'true'); END IF;
        END IF;
        IF names ? mode_key THEN
            result:=jsonb_set(result,ARRAY[mode_key],to_jsonb(encode(
                CASE mode WHEN 2 THEN 'PERSISTENT'::bytea ELSE 'NON_PERSISTENT'::bytea END,'hex')));
        END IF;
        IF names ? time_key THEN result:=jsonb_set(result,ARRAY[time_key],stamp); END IF;
        RETURN result;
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
        IF (flags & 128)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF (flags & 64)<>0 THEN pos:=pos+1+get_byte(props,pos); END IF;
        IF pos>octet_length(props) THEN RAISE EXCEPTION 'truncated Basic metadata'; END IF;
        stop:=pos;
        IF (flags & 32)<>0 THEN
            IF pos+4>octet_length(props) THEN RAISE EXCEPTION 'missing table length'; END IF;
            n:=('x'||encode(substring(props FROM pos+1 FOR 4),'hex'))::bit(32)::integer;
            pos:=pos+4;
            IF n<0 OR n>octet_length(props)-pos THEN RAISE EXCEPTION 'invalid header length'; END IF;
            stop:=pos+n;
        END IF;
        IF names ?| ARRAY[encode('JMSPriority'::bytea,'hex'),encode('JMSDeliveryMode'::bytea,'hex'),
                          encode('JMSTimestamp'::bytea,'hex'),encode('JMSMessageID'::bytea,'hex'),
                          encode('JMSCorrelationID'::bytea,'hex')] THEN
            fields:=fields||amqp.selector_headers(props,stop,names);
        END IF;
        IF pos=stop THEN RETURN fields; END IF;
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
            IF names ? k AND tag<>86 AND left(k,6)<>'4a4d53' THEN
                IF tag=83 THEN
                    v:=to_jsonb(encode(substring(props FROM pos+1 FOR n),'hex'));
                ELSIF tag IN (102,100) THEN
                    v:=jsonb_build_object('fp',encode(substring(props FROM pos+1 FOR n),'hex'));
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

    UPDATE amqp.schema_version SET version=61;
END
$selector_headers$;
