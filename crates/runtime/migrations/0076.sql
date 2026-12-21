-- Preserve AMQP creation time in the existing bounded selector table scan.
DO $creation_time$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=76 THEN RETURN; END IF;

    CREATE OR REPLACE FUNCTION amqp.selector_values(props bytea,subject bytea,names jsonb)
    RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    DECLARE flags integer:=get_byte(props,0); pos integer:=2; stop integer;
        n integer; tag integer; k text; v jsonb; fields jsonb:='{}'; num numeric;
        time_key constant text:=encode('JMSTimestamp'::bytea,'hex');
        precision_key constant text:=encode('x-amqp-creation-time'::bytea,'hex');
        ms bigint;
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
            IF (names ? k OR (k=precision_key AND names ? time_key)) AND tag<>86 AND left(k,6)<>'4a4d53' THEN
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
                    -- Forwarding clients can change the integer tag. Only use
                    -- a precision header consistent with Basic seconds.
                    IF k=precision_key AND names ? time_key AND num<=9223372036854775807 THEN
                        ms:=num::bigint;
                        IF (ms<0 AND (get_byte(props,1) & 64)=0)
                           OR (ms>=0 AND (get_byte(props,1) & 64)<>0
                               AND fields->time_key=to_jsonb(ms/1000*1000)) THEN
                            fields:=jsonb_set(fields,ARRAY[time_key],to_jsonb(ms));
                        END IF;
                    END IF;
                    v:=to_jsonb(num);
                    -- A non-hex prefix keeps type hints separate from property keys.
                    IF tag IN (98,66,115,117,73) AND names ? ('i'||k) THEN
                        fields:=jsonb_set(fields,ARRAY['i'||k],'true');
                    END IF;
                ELSE
                    -- Present but not comparable to any supported literal.
                    v:='{}';
                END IF;
                IF names ? k THEN fields:=jsonb_set(fields,ARRAY[k],v); END IF;
            END IF;
            pos:=pos+n;
        END LOOP;
        IF pos<>stop THEN RAISE EXCEPTION 'invalid header table'; END IF;
        RETURN fields;
    END
    $f$;

    UPDATE amqp.schema_version SET version=76;
END
$creation_time$;
