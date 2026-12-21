-- Eight publisher slots, each with a one-byte tag length, up to 32 bytes
-- of tag and a one-byte outcome. No payload or session id is retained.
DO $windows$
BEGIN
    IF (SELECT version FROM amqp.schema_version)>=70 THEN RETURN; END IF;
    ALTER TABLE amqp.durable_targets ADD COLUMN IF NOT EXISTS outcomes bytea NOT NULL DEFAULT ''
        CHECK(octet_length(outcomes)<=272 AND (outcomes='' OR get_byte(config,0)=2));

    CREATE OR REPLACE FUNCTION amqp.recover_target(n text,own bigint,peer bigint,ch bigint,
        cid bytea,lname bytea,uid bigint,settings bytea,maximum bigint)
    RETURNS TABLE(node bigint,saved bytea) LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        node:=amqp.attach_target(n,own,peer,ch,cid,lname,uid,settings,maximum);
        saved:='';
        IF node>0 THEN
            SELECT outcomes INTO STRICT saved FROM amqp.durable_targets
                WHERE vhost=amqp.active_vhost() AND owner_id=own AND client=peer AND channel=ch;
        END IF;
        RETURN NEXT;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.checkpoint_target(own bigint,peer bigint,ch bigint,records bytea)
    RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        UPDATE amqp.durable_targets SET outcomes=records WHERE vhost=amqp.active_vhost()
            AND owner_id=own AND client=peer AND channel=ch AND expires>clock_timestamp()
            AND get_byte(config,0)=2;
        IF NOT FOUND THEN RAISE EXCEPTION 'lost target lease' USING ERRCODE='AQ405'; END IF;
        RETURN 0;
    END
    $f$;

    CREATE OR REPLACE FUNCTION amqp.record_target(own bigint,peer bigint,ch bigint,
        records bytea,routed boolean,accepted boolean)
    RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
    BEGIN
        IF octet_length(records) NOT BETWEEN 2 AND 272 OR get_byte(records,octet_length(records)-1)<>0 THEN
            RAISE EXCEPTION 'invalid pending outcome';
        END IF;
        PERFORM amqp.checkpoint_target(own,peer,ch,
            set_byte(records,octet_length(records)-1,CASE WHEN routed AND accepted THEN 36 ELSE 38 END));
        RETURN accepted;
    END
    $f$;
    UPDATE amqp.schema_version SET version=70;
END
$windows$;
