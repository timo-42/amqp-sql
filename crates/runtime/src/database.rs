//! Nonblocking `PostgreSQL` sessions. Each slot carries one in-flight request.
//! A disconnected client cannot receive a later result through a reused slot.
use crate::{clock::Clock, messages::Messages};
use amqp_sql_core::consumers::Name;
use amqp_sql_core::{Limits, pool::Handle, routing};
use amqp_sql_protocol::{
    amqp10::{FilterKind, Link},
    amqp091::{delivery, headers, publish, queue::Declare, topology},
    postgres::{self as pg, Event, Response},
};
use core::time::Duration;
use rustix::{
    event::epoll::{self, EventData, EventFlags},
    fd::OwnedFd,
    io::Errno,
    net::{self, AddressFamily, RecvFlags, SendFlags, SocketAddrUnix},
};
use std::path::Path;

#[derive(Debug, Clone, Copy)]
pub struct Database<'a> {
    pub socket: &'a Path,
    pub user: &'a str,
    pub database: &'a str,
}

// Slab indices never reach u32::MAX. Reserve those tokens for database I/O.
pub const MASK: u64 = u32::MAX as u64;
const TIMEOUT: u64 = 6_000_000_000;

const CHECK: &str = r"SELECT
 current_setting('server_version_num')::bigint>=160000
 AND NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'
 AND current_setting('fsync')='on' AND current_setting('full_page_writes')='on'
 AND current_setting('data_sync_retry')='off'
 AND (SELECT version FROM amqp.schema_version)=76
 AND current_setting('max_connections')::bigint-current_setting('superuser_reserved_connections')::bigint
     >= (SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend')+$1::bigint,
 set_config('synchronous_commit', CASE current_setting('synchronous_commit')
     WHEN 'remote_apply' THEN 'remote_apply' ELSE 'on' END,false),
 CASE WHEN current_setting('server_version_num')::bigint>=170000
     THEN set_config('transaction_timeout','5s',false) ELSE 'n/a' END, nextval('amqp.instance_id'),
 set_config('amqp.vhost_id',(SELECT id::text FROM amqp.vhosts WHERE name=$2::text),false)::bigint,
 (SELECT broker_id FROM amqp.schema_version)";

// Leasing changes only the next retry time. The final transaction locks
// and consumes the unique pointer, even if a previous response was lost.
const FETCH_LETTER: &str = include_str!("fetch_letter.sql");
const FORWARD_DEFAULT: &str = r"SELECT amqp.forward_letter(
 $1::bigint,NULL,NULL,$2::text[],$3::bytea,$4::bigint,$5::bigint)";
const FORWARD_NAMED: &str = r"SELECT amqp.forward_letter(
 $1::bigint,$2::bigint[],$3::bigint[],NULL,$4::bytea,$5::bigint,$6::bigint)";
// One excess row detects overflow. Never return a partial binding list.
const BINDINGS: &str = r"SELECT ''::text,
 CASE WHEN count(*)>16 OR sum(octet_length(arguments)+2)>1024 THEN int2send(-1::smallint)
 ELSE coalesce(string_agg(int2send(octet_length(arguments)::smallint)||arguments,
 ''::bytea ORDER BY id) FILTER (WHERE octet_length(arguments)<=1022),''::bytea) END
 FROM (SELECT b.id,b.arguments FROM amqp.bindings b
 JOIN amqp.exchanges src ON src.id=b.source AND src.vhost=b.vhost
 WHERE b.vhost=amqp.active_vhost() AND src.name=$1::text AND b.routing_key=$2::bytea
 AND CASE WHEN $3::boolean THEN b.target_queue=(SELECT id FROM amqp.queues
 WHERE vhost=amqp.active_vhost() AND name=(SELECT amqp.queue_access($4::text,$5::bigint,$6::bigint,'lookup')))
 ELSE b.target_exchange=(SELECT id FROM amqp.exchanges WHERE vhost=amqp.active_vhost() AND name=$4::text) END
 LIMIT 17) matches";
const INSPECT: &str = r"SELECT ''::text,o.ready_count,o.consumers,
 (d.quorum::int+2*q.durable::int+4*(q.exclusive_owner IS NOT NULL)::int+8*q.auto_delete::int+16*(d.stream_next IS NOT NULL)::int)::bigint,
 q.arguments, coalesce(q.consumer_timeout,0)::bigint,
 s.exchange_name IS NOT NULL, coalesce(s.exchange_name,''), s.routing_key IS NOT NULL, coalesce(s.routing_key,''::bytea), q.metadata
 FROM amqp.open_queue($1::text,false,false,1,1,$2::bigint,$3::bigint,false,true,1) o
 LEFT JOIN amqp.queues q ON q.id=o.qid LEFT JOIN amqp.dispatch d ON d.queue_id=q.id
 LEFT JOIN amqp.dead_sources s ON s.queue_id=q.id";
const DECLARE_STREAM: &str = r"SELECT pg_current_xact_id()::text,qname,ready_count,qid,consumers
 FROM amqp.open_stream($1::text,$2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::bigint,$7::bytea)";
const DECLARE: &str = r"SELECT pg_current_xact_id()::text,qname,ready_count,qid,consumers FROM amqp.open_queue($1::text,$2::boolean,$3::boolean,$4::bigint,$5::bigint,
                      $6::bigint,$7::bigint,$8::boolean,$9::boolean,$10::bigint,
                      $11::bigint,$12::bigint,$13::bigint,$14::bigint,$15::bigint,$16::boolean,$17::bigint,$18::bigint, CASE WHEN $19::boolean THEN $20::text END,CASE WHEN $21::boolean THEN $22::bytea END,nullif($23::bigint,0),$24::boolean,$25::bytea,$26::boolean)";
const CLEAR: &str = r"SELECT pg_current_xact_id()::text,code,removed
 FROM amqp.clear_queue(amqp.queue_access($1::text,$5::bigint,$6::bigint,'clear'),
                       $2::boolean,$3::boolean,$4::boolean)";
const CHECK_REPLY: &str = r"SELECT ''::text,$1::text,0::bigint,
 CASE WHEN $1::text='amq.rabbitmq.reply-to' OR EXISTS (
    SELECT 1 FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND address=$1::text AND expires>clock_timestamp())
 THEN 1 ELSE 0 END::bigint,1::bigint";
const SUBSCRIBE_REPLY: &str = r"INSERT INTO amqp.reply_slots(owner_id,token,client,channel)
 VALUES($1::bigint,$2::bigint,$3::bigint,$4::bigint)
 RETURNING pg_current_xact_id()::text,address";
const TAKE_REPLY: &str = r"SELECT CASE WHEN props IS NULL THEN '' ELSE pg_current_xact_id()::text END,
 code,$5::bigint,false,CASE WHEN props IS NULL THEN -1 ELSE 0 END::bigint,
 ''::bytea,coalesce(destination,''::bytea),coalesce(props,''::bytea),coalesce(payload,''::bytea),
 -1::bigint,-1::bigint,0::bigint,-1::bigint,30000::bigint,0::bigint,-1::bigint
 FROM amqp.take_reply($1::bigint,$2::bigint,$3::bigint,$4::bigint)";
const RESUME_SOURCE: &str = r"SELECT pg_current_xact_id()::text,
 amqp.apply_credit(status,$2::bigint,$3::bigint,false),recv,offsets,work,timeout_ms
 FROM amqp.resume_source(amqp.queue_access($1::text,$2::bigint,$4::bigint,'consume'),
 $2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::bigint,CASE WHEN $7::boolean THEN $8::bytea END,
 $9::boolean,$10::text,$11::bigint,$12::bytea,$13::bytea,$14::bigint,$15::bytea,$16::bigint,$17::bigint,$18::bigint)";
const DURABLE_SOURCE: &str = r"SELECT pg_current_xact_id()::text,
 amqp.apply_credit(amqp.subscribe_durable(amqp.queue_access($1::text,$2::bigint,$4::bigint,'consume'),
 $2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::bigint,CASE WHEN $7::boolean THEN $8::bytea END,
 $9::boolean,$10::text,$11::bigint,$12::bytea,$13::bytea,$14::bigint,$15::bytea,$16::bigint),
 $2::bigint,$3::bigint,false)";
const SUBSCRIBE: &str = r"WITH node AS MATERIALIZED (
 SELECT CASE WHEN $12::boolean THEN amqp.ensure_queue($1::text,$13::bigint,$14::bigint,$15::bigint) END)
 SELECT pg_current_xact_id()::text,
 amqp.apply_credit(amqp.subscribe_at(amqp.queue_access($1::text,$2::bigint,$4::bigint,'consume'),
                $2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::boolean,$7::bigint,$8::boolean,CASE WHEN $9::boolean THEN $10::bytea END,$11::boolean,$17::text,$18::bigint),$2::bigint,$3::bigint,$16::boolean) FROM node";
const RENEW: &str = r"WITH targets AS (
 UPDATE amqp.durable_targets SET expires=clock_timestamp()+interval '60 seconds'
 WHERE vhost=amqp.active_vhost() AND owner_id=$1::bigint AND client=$2::bigint AND expires>clock_timestamp()
 RETURNING queue_id
), dynamic AS (
 UPDATE amqp.dynamic_nodes SET expires=clock_timestamp()+interval '60 seconds'
 WHERE vhost=amqp.active_vhost() AND owner_id=$1::bigint AND client=$2::bigint AND expires>clock_timestamp()
 RETURNING queue_id
), members AS (
 UPDATE amqp.dynamic_links SET expires=clock_timestamp()+interval '60 seconds'
 WHERE vhost=amqp.active_vhost() AND owner_id=$1::bigint AND client=$2::bigint AND expires>clock_timestamp()
 RETURNING queue_id
), renewed AS (
 UPDATE amqp.queues SET exclusive_until=clock_timestamp()+interval '60 seconds'
 WHERE exclusive_owner=$1::bigint AND exclusive_client=$2::bigint AND exclusive_until>clock_timestamp()
 RETURNING id)
 SELECT count(*)+(SELECT count(*) FROM targets)+(SELECT count(*) FROM dynamic)+(SELECT count(*) FROM members) FROM renewed";
const UNSUBSCRIBE: &str = r"SELECT pg_current_xact_id()::text,
 amqp.unsubscribe($1::bigint,$2::bigint,NULL,NULL,1)";
const STATUS: &str = "SELECT coalesce(pg_xact_status($1::text::xid8),'unknown')";

// A database session owns one ordered publisher stream. Allocate its id on
// the first publish. Reuse the same sequence after a definite rollback only.
macro_rules! transaction_targets {
    ($guard:literal) => { concat!(r"SELECT ARRAY(SELECT q.id FROM amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost
 WHERE v.id=amqp.active_vhost() AND q.name=ANY($1::text[]) AND ($2::bigint=0 OR EXISTS(
 SELECT 1 FROM amqp.queues pinned WHERE pinned.id=$2::bigint AND pinned.name=($1::text[])[1] AND pinned.vhost=v.id)) ORDER BY q.id),
 EXISTS(SELECT 1 FROM unnest($1::text[]) k WHERE starts_with(k,'amq.rabbitmq.reply-to.'))", $guard) };
}
const TX_DEFAULT: &str = transaction_targets!("");
const TX_TARGET: &str =
    transaction_targets!(",amqp.check_target($3::bigint,$4::bigint,$5::bigint,$2::bigint)");
// Only Basic publishes to the default exchange may lose destinations.
// Lock surviving identities in publish order, without resolving names again.
macro_rules! transaction_publish {
    ($guard:literal) => { concat!(r"WITH targets AS MATERIALIZED (
 SELECT CASE WHEN $11::boolean AND $3::bytea=''::bytea THEN ARRAY(
 SELECT queue_id FROM amqp.dispatch WHERE vhost=amqp.active_vhost()
 AND queue_id=ANY($1::bigint[]) ORDER BY queue_id FOR UPDATE)
 ELSE $1::bigint[] END AS ids)
 SELECT pg_current_xact_id()::text,
 amqp.tx_publish(ids,$2::bigint[],$3::bytea,$4::bytea,$5::bytea,$6::bytea,$7::bigint,$8::bigint,$9::text[],$10::bigint),
 CASE WHEN $12::boolean AND cardinality(ids)=0 AND ($3::bytea<>''::bytea OR NOT EXISTS(
 SELECT 1 FROM unnest($9::text[]) k WHERE starts_with(k,'amq.rabbitmq.reply-to.')))
 THEN -3 ELSE -2 END::bigint,0::bigint,0::bigint FROM targets", $guard) };
}
const TX_PUBLISH: &str = transaction_publish!("");
const TX_TARGET_PUBLISH: &str = transaction_publish!(
    " WHERE amqp.check_target($13::bigint,$14::bigint,$15::bigint,$16::bigint,$17::xid8) IS NOT NULL"
);
// A zero prefix is an unfilled reservation. A negative substring length
// aborts the transaction instead of accidentally clearing the saved tags.
const TX_OUTCOMES: &str = transaction_publish!(
    " WHERE CASE WHEN amqp.check_target($13::bigint,$14::bigint,$15::bigint,$16::bigint,$17::xid8) IS NOT NULL
       THEN amqp.checkpoint_target($13::bigint,$14::bigint,$15::bigint,
           substring($18::bytea from 3 for get_byte($18::bytea,0)*256+get_byte($18::bytea,1)-1)) END=0"
);
pub const OUTCOME_PARAM: usize = 2 + 8 * (32 + 2);

// Bound ack-all by the deliveries visible at the method, even if subsequent
// gets or pushes occurred on this channel before commit.
// A rollback settlement has twelve binary parameters, no annotations,
// and less than 192 bytes of framing and parameter data.
pub const fn rollback_capacity(width: usize) -> usize {
    let count = width / (TX_SETTLE.len() + 192);
    if count < pg::MAX_BATCH {
        count
    } else {
        pg::MAX_BATCH
    }
}

const TX_SETTLE: &str = r"WITH boundary AS MATERIALIZED (
 SELECT CASE WHEN $3::bigint<>0 THEN $3::bigint ELSE greatest(
 (SELECT max(tag) FROM amqp.outstanding WHERE receiver=$2::bigint AND delivery IS NOT NULL AND tag<=$8::bigint),
 (SELECT max(tag) FROM amqp.retired WHERE receiver=$2::bigint AND tag<=$8::bigint)) END AS last_tag
), result AS MATERIALIZED (
 SELECT f.* FROM (SELECT last_tag FROM boundary WHERE last_tag IS NOT NULL OFFSET 0) b
 CROSS JOIN LATERAL amqp.finish_modified($1::bigint,$2::bigint,b.last_tag,$4::boolean,$5::boolean,$6::bigint,$7::boolean,CASE WHEN $9::boolean THEN $10::bigint END,$11::bytea,$12::bigint) f)
 SELECT pg_current_xact_id()::text,coalesce(settled,0::bigint),
 CASE WHEN settled IS NULL THEN -2::bigint ELSE coalesce(oldest,-1::bigint) END,
 coalesce(due_tag,0::bigint), CASE WHEN $4::boolean THEN -coalesce(last_tag,0::bigint) ELSE last_tag END
 FROM boundary LEFT JOIN result ON true";

// Keep the ordinary ten-argument statement byte-for-byte unchanged.
macro_rules! queue_publish {
    ($guard:literal) => { queue_publish!("",$guard) };
    ($result:literal,$guard:literal) => { concat!(r"WITH fresh AS (
 INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts WHERE id=amqp.active_vhost() AND $1::bigint=0
 RETURNING id
), sender AS MATERIALIZED (
 SELECT id FROM fresh UNION ALL SELECT $1::bigint WHERE $1::bigint<>0
), target AS MATERIALIZED (
 SELECT q.id FROM amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost
 WHERE v.id=amqp.active_vhost() AND q.name=ANY($6::text[]) AND ($7::bigint=0 OR EXISTS (
   SELECT 1 FROM amqp.queues pinned WHERE pinned.id=$7::bigint AND pinned.vhost=v.id
   AND pinned.name=($6::text[])[1]))
)
", $result, r"SELECT pg_current_xact_id()::text,sender.id,
 CASE WHEN EXISTS(SELECT 1 FROM unnest($6::text[]) k WHERE starts_with(k,'amq.rabbitmq.reply-to.'))
 THEN amqp.offer_replies($6::text[],$4::bytea,$5::bytea,$8::bigint,$9::bigint)
 ELSE EXISTS(SELECT 1 FROM target) END,
 amqp.publish(sender.id,$2::bigint,ARRAY(SELECT id FROM target),''::bytea,
 $3::bytea,$4::bytea,$5::bytea,$8::bigint,$9::bigint,$10::bigint) FROM sender", $guard) };
}
const PUBLISH: &str = queue_publish!("");
const TARGET_PUBLISH: &str = queue_publish!(
    " WHERE amqp.check_target($11::bigint,$12::bigint,$13::bigint,$7::bigint) IS NOT NULL"
);
const RECORD_TARGET_PUBLISH: &str = concat!(
    queue_publish!(
        ", result(xid,id,routed,accepted) AS MATERIALIZED (",
        " WHERE amqp.check_target($11::bigint,$12::bigint,$13::bigint,$7::bigint) IS NOT NULL"
    ),
    ") SELECT xid,id,routed,amqp.record_target($11::bigint,$12::bigint,$13::bigint,$14::bytea,routed,accepted) FROM result"
);

const TOPOLOGY: &str = r"SELECT pg_current_xact_id()::text,
 amqp.topology($1::text,$2::text,$3::text,
 CASE WHEN $1::text IN ('bind','unbind') THEN amqp.queue_access($4::text,$9::bigint,$10::bigint,$1::text)
 ELSE $4::text END,$5::bytea,$6::bigint,$7::bigint,$8::bigint,$11::bytea,$12::bytea)";

fn matches_any_key<'a>(
    kind: routing::Kind,
    predicate: &[u8],
    keys: impl Iterator<Item = &'a [u8]>,
) -> Result<bool, pg::Error> {
    for key in keys {
        if routing::matches(kind, predicate, key).map_err(|_| pg::Error::Invalid)? {
            return Ok(true);
        }
    }
    Ok(false)
}

const LOOKUP: &str =
    "SELECT * FROM amqp.route_snapshot($1::text,$2::bytea[],$3::bigint,$4::bigint)";

const TARGET_LOOKUP: &str =
    "SELECT *,amqp.check_target($5::bigint,$6::bigint,$7::bigint,-($8::bigint))
 FROM amqp.route_snapshot($1::text,$2::bytea[],$3::bigint,$4::bigint)";

macro_rules! named_publish {
    ($guard:literal) => { named_publish!("",$guard) };
    ($result:literal,$guard:literal) => { concat!(r"WITH fresh AS (
 INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts WHERE id=amqp.active_vhost() AND $1::bigint=0
 RETURNING id
), sender AS MATERIALIZED (
 SELECT id FROM fresh UNION ALL SELECT $1::bigint WHERE $1::bigint<>0
)
", $result, r"SELECT pg_current_xact_id()::text,sender.id,cardinality($3::bigint[])>0,
 amqp.publish_graph(sender.id,$2::bigint,$3::bigint[],$4::bigint[],
                    $5::bytea,$6::bytea,$7::bytea,$8::bytea,$9::bigint,$10::bigint,$11::bigint) FROM sender", $guard) };
}
const NAMED: &str = named_publish!("");
const TARGET_NAMED: &str = named_publish!(
    " WHERE amqp.check_target($12::bigint,$13::bigint,$14::bigint,-($15::bigint)) IS NOT NULL"
);
const RECORD_TARGET_NAMED: &str = concat!(
    named_publish!(
        ", result(xid,id,routed,accepted) AS MATERIALIZED (",
        " WHERE amqp.check_target($12::bigint,$13::bigint,$14::bigint,-($15::bigint)) IS NOT NULL"
    ),
    ") SELECT xid,id,routed,amqp.record_target($12::bigint,$13::bigint,$14::bigint,$16::bytea,routed,accepted) FROM result"
);

fn named_query(
    params: &[&[u8]; 11],
    guard: Option<(i64, u16)>,
    client: Handle,
    exchange: Option<i64>,
    records: &[u8],
    out: &mut [u8],
) -> Result<usize, pg::Error> {
    if let Some((owner, scope)) = guard {
        let mut guarded = [b"".as_slice(); 16];
        let (base, guard) = guarded.split_at_mut(params.len());
        base.copy_from_slice(params);
        let owner = owner.to_be_bytes();
        let client = client.token().to_be_bytes();
        let scope = i64::from(scope).to_be_bytes();
        let id = exchange.ok_or(pg::Error::Invalid)?.to_be_bytes();
        guard.copy_from_slice(&[&owner, &client, &scope, &id, records]);
        if records.is_empty() {
            pg::query(
                TARGET_NAMED,
                guarded.get(..15).ok_or(pg::Error::Invalid)?,
                out,
            )
        } else {
            pg::query(RECORD_TARGET_NAMED, &guarded, out)
        }
    } else {
        pg::query(NAMED, params, out)
    }
}

fn scheduling(properties: &[u8]) -> Result<([u8; 8], [u8; 8]), Errno> {
    let (ttl, priority) = if properties.first().is_some_and(|flags| flags & 9 == 0) {
        (None, 0)
    } else {
        publish::scheduling(properties).map_err(|_| Errno::PROTO)?
    };
    Ok((
        ttl.unwrap_or(-1).to_be_bytes(),
        i64::from(priority).to_be_bytes(),
    ))
}

fn target_bytes(limits: &Limits) -> Result<usize, Errno> {
    // One id per matching binding until commit deduplicates paths.
    (limits.max_bindings as usize)
        .checked_mul(12)
        .and_then(|n| n.checked_add(20))
        .ok_or(Errno::OVERFLOW)
}
fn version_bytes(limits: &Limits) -> Result<usize, Errno> {
    (limits.max_exchanges as usize)
        .checked_mul(24)
        .and_then(|n| n.checked_add(20))
        .ok_or(Errno::OVERFLOW)
}
pub fn width(limits: &Limits) -> Result<usize, Errno> {
    let ids = target_bytes(limits)?
        .checked_add(version_bytes(limits)?)
        .ok_or(Errno::OVERFLOW)?;
    let rows = (limits.max_bindings as usize)
        .checked_add(1)
        .and_then(|n| n.checked_mul(10 + headers::MAX_ARGUMENTS))
        .ok_or(Errno::OVERFLOW)?;
    (limits.max_message_size as usize)
        .checked_add(ids)
        .map(|n| {
            n.max(rows).max(
                amqp_sql_core::permissions::MAX_POLICY
                    + amqp_sql_core::permissions::MAX_TOPICS_BYTES,
            )
        })
        .and_then(|n| n.checked_add(4096 + pg::KEY_BYTES))
        .and_then(|n| n.checked_add(ids))
        .ok_or(Errno::OVERFLOW)
}

/// Provisional until `ReadyForQuery` or commit resolution succeeds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Unroutable,
    Accepted,
    Rejected,
}

#[derive(Default)]
pub struct Publisher {
    pub lookup: Option<Handle>,
    generation: u64,
    row_size: Option<usize>,
    scan: pg::Graph,
    indexed: bool,
    next: i64,
    versions: usize,
    targets: usize,
    id: i64,
    seq: i64,
    pub route: Option<Route>,
    pub aborted: bool,
}

impl Publisher {
    fn snapshot<'a>(&mut self, body: &'a [u8], guarded: bool) -> Result<[&'a [u8]; 6], Errno> {
        // Only the first lookup returns a generation. Preserve it across the graph.
        let (fields, generation) =
            pg::target_snapshot(body, guarded && self.next == 0).map_err(invalid)?;
        if let Some(generation) = generation {
            self.generation = generation;
        }
        self.row_size = None;
        Ok(fields)
    }

    fn default_targets(
        &mut self,
        body: &[u8],
        out: &mut [u8],
        pinned: Option<i64>,
    ) -> Result<(), Errno> {
        if self.targets != 0 {
            return Err(Errno::PROTO);
        }
        let (targets, direct, generation) =
            pg::transaction_targets(body, pinned).map_err(invalid)?;
        self.generation = generation.unwrap_or(0);
        out.get_mut(..targets.len())
            .ok_or(Errno::PROTO)?
            .copy_from_slice(targets);
        self.targets = targets.len();
        self.route = Some(if targets.len() > 20 || direct {
            Route::Accepted
        } else {
            Route::Unroutable
        });
        Ok(())
    }
}

// An idle probe only writes for readiness changes or lease renewal. Expired
// outstanding deliveries must still reach pull() for fenced recovery.
// A replay is a read of one still-owned claim. No new credit reservation,
// dispatch cursor advance or change to the original settlement deadline.
// Retention may have advanced past a stream offset. Never substitute its successor.
const REPLAY: &str = r"WITH source AS MATERIALIZED (
 SELECT d.queue_id,d.lease_owner,d.lease_epoch,d.lease_until,d.stream_next
 FROM amqp.subscriptions s JOIN amqp.dispatch d ON s.queue_id=d.queue_id
 WHERE s.owner_id=$1::bigint AND s.token=$2::bigint AND s.expires>statement_timestamp()
 AND d.vhost=amqp.active_vhost()
), item AS MATERIALIZED (
 SELECT m.exchange_name,m.routing_key,coalesce(o.modified_properties,m.properties) AS properties,m.body,
 CASE WHEN m.expires_at IS NULL THEN -1 ELSE greatest(0,least(4294967295,
 ceil(extract(epoch FROM m.expires_at-statement_timestamp())*1000)))::bigint END AS ttl,
 coalesce(m.absolute_ms,-1) AS absolute_ms,o.returns::bigint AS prior,CASE WHEN o.source_owner IS NULL THEN -1 ELSE o.delivery END AS pos
 FROM source s JOIN amqp.outstanding o ON o.queue_id=s.queue_id AND o.epoch=s.lease_epoch
 JOIN amqp.messages m ON m.queue_id=o.queue_id AND m.seq=o.seq
 WHERE (($5::bigint=-1 AND o.source_owner IS NULL) OR ($5::bigint=o.delivery AND o.source_owner=$1::bigint AND o.source_token=$2::bigint)) AND s.stream_next IS NULL AND s.lease_owner=$1::bigint
 AND s.lease_until>statement_timestamp() AND o.receiver=$3::bigint AND o.tag=$4::bigint
 AND o.delivery IS NOT NULL AND o.expires>statement_timestamp()
 UNION ALL
 SELECT m.exchange_name,m.routing_key,m.properties,m.body,-1::bigint,-1::bigint,0::bigint,m.stream_offset
 FROM (SELECT queue_id FROM source WHERE stream_next IS NOT NULL AND $5::bigint>=0
 AND EXISTS (SELECT FROM amqp.retired r WHERE r.owner_id=$1::bigint AND r.receiver=$3::bigint
 AND r.tag=$4::bigint AND r.expires>statement_timestamp()) OFFSET 0) s
 CROSS JOIN LATERAL amqp.stream_record(s.queue_id,$5::bigint) m
 WHERE m.stream_offset=$5::bigint
)
SELECT pg_current_xact_id()::text,0::bigint,$3::bigint,prior>0,0::bigint,
 exchange_name,routing_key,properties,body,ttl,absolute_ms,prior,-1::bigint,0::bigint,0::bigint,pos
 FROM item WHERE octet_length(properties)::bigint+octet_length(body)<=$6::bigint
 UNION ALL SELECT ''::text,404::bigint,$3::bigint,false,-1::bigint,''::bytea,''::bytea,''::bytea,''::bytea,
 -1::bigint,-1::bigint,0::bigint,-1::bigint,0::bigint,0::bigint,-1::bigint
 WHERE NOT EXISTS (SELECT FROM item WHERE octet_length(properties)::bigint+octet_length(body)<=$6::bigint)";

const GET: &str = r"WITH registration AS MATERIALIZED (
 SELECT CASE WHEN $9::boolean THEN amqp.subscription_queue($2::bigint,$10::bigint,NOT $11::boolean) ELSE -1::bigint END AS id
), activity AS MATERIALIZED (
 SELECT CASE WHEN $16::boolean THEN coalesce((
   SELECT CASE WHEN NOT q.single_active OR (
      SELECT (s.owner_id,s.token)=($2::bigint,$10::bigint)
      FROM amqp.subscriptions s WHERE s.queue_id=q.id AND s.expires>statement_timestamp()
      ORDER BY s.last_turn LIMIT 1
   ) THEN 2 ELSE 1 END
   FROM amqp.queues q JOIN amqp.dispatch d ON d.queue_id=q.id
   WHERE q.id=r.id AND d.quorum),0) ELSE 0 END::bigint AS status
 FROM registration r
), candidate AS MATERIALIZED (
 SELECT q.name, CASE WHEN d.stream_next IS NOT NULL AND r.id=q.id THEN q.id END AS stream_id FROM registration r,amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost
 JOIN amqp.dispatch d ON d.queue_id=q.id
 WHERE v.id=amqp.active_vhost() AND q.name=$1::text AND NOT $11::boolean
 AND (r.id=-1 OR (r.id=q.id
   AND (d.stream_next IS NULL OR EXISTS (SELECT FROM amqp.subscriptions s
      WHERE s.owner_id=$2::bigint AND s.token=$10::bigint AND s.stream_pos<d.stream_next))
   AND (d.lease_owner=$2::bigint OR d.lease_until<=statement_timestamp())
   AND ((d.ready>0 AND ($5::boolean OR d.leased<d.max_leased)
     AND CASE WHEN d.stream_next IS NOT NULL THEN true
         WHEN d.handoff_until>statement_timestamp() THEN d.handoff_owner=$2::bigint AND d.handoff_token=$10::bigint
         WHEN d.ready<=256 AND ($14::smallint IN (1,4,5) OR EXISTS (
           SELECT 1 FROM amqp.link_exclusions WHERE owner_id=$2::bigint AND token=$10::bigint)) THEN EXISTS (
       SELECT 1 FROM amqp.subscriptions s WHERE s.owner_id=$2::bigint AND s.token=$10::bigint
         AND EXISTS (SELECT 1 FROM amqp.selection_window(q.id,d.cursor_seq) w
            WHERE NOT EXISTS (SELECT 1 FROM amqp.link_exclusions e
                WHERE e.owner_id=s.owner_id AND e.token=s.token AND e.seq=w.id)
            AND (s.subject_filter IS NULL OR amqp.message_matches(s.subject_filter,s.topic_program,w.subject,w.metadata) IS NOT FALSE)))
       ELSE true END)
     OR (d.leased>0 AND (d.lease_until<=statement_timestamp() OR EXISTS (
       SELECT 1 FROM amqp.outstanding o WHERE o.queue_id=q.id AND o.delivery IS NOT NULL
       AND o.expires<=statement_timestamp()))))))
 FOR KEY SHARE OF q
)
SELECT pg_current_xact_id()::text,
 CASE WHEN $15::boolean AND left_count>=0 THEN amqp.apply_credit(code,$2::bigint,$10::bigint,false) ELSE code END,
 receiver,coalesce(again,false),
 coalesce(left_count,-1::bigint),coalesce(exchange_name,''::bytea),coalesce(routing_key,''::bytea),
 coalesce(properties,''::bytea),coalesce(body,''::bytea),coalesce(ttl_left,-1::bigint),coalesce(absolute_ms,-1::bigint),
 coalesce(prior,0::bigint),coalesce(failed_count,-1::bigint),coalesce(timeout_ms,0::bigint),
 (SELECT status FROM activity),CASE WHEN $14::smallint=2 AND position_id>=0 THEN
 amqp.acquire_stream($2::bigint,$10::bigint,position_id)
 WHEN $14::smallint IN (4,5) AND left_count>=0 THEN
 amqp.record_work($2::bigint,$10::bigint,receiver,$4::bigint,$14::smallint=5) ELSE coalesce(position_id,-1::bigint) END
 FROM candidate c CROSS JOIN LATERAL
 amqp.pull_at(CASE WHEN c.stream_id IS NULL THEN amqp.queue_access(c.name,$2::bigint,$12::bigint,'get') ELSE c.name END,c.stream_id,$2::bigint,$3::bigint,$4::bigint,$5::boolean,$6::bigint,$7::bigint,$8::bigint,
 CASE WHEN $9::boolean THEN $10::bigint END,$13::bigint)
 UNION ALL SELECT ''::text,CASE WHEN id<=0 THEN 404 ELSE 0 END::bigint,$3::bigint,false,-1::bigint,
 ''::bytea,''::bytea,''::bytea,''::bytea,-1::bigint,-1::bigint,0::bigint,-1::bigint,0::bigint,
 (SELECT status FROM activity),-1::bigint FROM registration WHERE NOT EXISTS(SELECT 1 FROM candidate)";
// When Basic releases the last tag, every subscription on this channel
// regains prefetch credit atomically. Link credit still depends on Flow.
const SETTLE: &str = r"WITH released AS MATERIALIZED (
 SELECT CASE WHEN $7::boolean AND $9::bigint=0 THEN
    amqp.release_exclusive($1::bigint,$8::bigint,$11::bigint) + amqp.release_target($1::bigint,$8::bigint,0,false)
 ELSE 0::bigint END + CASE WHEN $7::boolean THEN
    amqp.release_dynamic($1::bigint,$8::bigint,$9::bigint,$11::bigint)
 ELSE 0::bigint END AS result,
 CASE WHEN $7::boolean AND $9::bigint=0 THEN amqp.release_connections($1::bigint,$8::bigint)
 ELSE 0::bigint END AS connections
), detached AS MATERIALIZED (
 SELECT CASE WHEN $14::boolean THEN amqp.unsubscribe($1::bigint,$15::bigint,NULL,NULL,1)
 WHEN $19::boolean THEN amqp.close_source($1::bigint,$8::bigint,$9::bigint,$10::bigint)
 WHEN $7::boolean THEN amqp.unsubscribe($1::bigint,NULL,$8::bigint,$9::bigint,$10::bigint)
 ELSE 0::bigint END AS code FROM released WHERE result=0 AND connections BETWEEN 0 AND 1
), outcome AS MATERIALIZED (
 SELECT settled,oldest,due_tag
 FROM detached LEFT JOIN LATERAL (
 SELECT f.* FROM (SELECT $2::bigint AS receiver WHERE $2::bigint>0 AND detached.code=0 OFFSET 0) a
 CROSS JOIN LATERAL amqp.finish_modified($1::bigint,a.receiver,$3::bigint,$4::boolean,$5::boolean,$6::bigint,$13::boolean,CASE WHEN $16::boolean THEN $15::bigint END,$17::bytea,$18::bigint) f
 ) x ON true
), resumed AS (
 UPDATE amqp.subscriptions s SET ready_until=clock_timestamp()+interval '2 seconds'
 FROM outcome o WHERE $12::boolean AND o.settled>0 AND o.oldest IS NULL
 AND s.owner_id=$1::bigint AND s.client=$8::bigint AND s.channel=$9::bigint
 AND s.expires>statement_timestamp() AND s.ready_until<=statement_timestamp()
)
 SELECT pg_current_xact_id()::text,coalesce(settled,0::bigint),coalesce(oldest,-1::bigint),coalesce(due_tag,0::bigint) FROM outcome";

fn integer(bytes: &[u8]) -> Result<i64, Errno> {
    Ok(i64::from_be_bytes(
        bytes.try_into().map_err(|_| Errno::PROTO)?,
    ))
}

fn delivery_deadline(issued: u64, timeout: i64) -> Result<u64, Errno> {
    let timeout = u32::try_from(timeout).map_err(|_| Errno::PROTO)?;
    if timeout == 0 {
        return Err(Errno::PROTO);
    }
    issued
        .checked_add(u64::from(timeout) * 1_000_000)
        .ok_or(Errno::OVERFLOW)
}

// GET parameter 14. A stream offset filter selects a position at attach
// time and never requires the work queue predicate scan.
#[derive(Clone, Copy)]
#[repr(i16)]
pub enum Selection {
    Ordinary = 0,
    Filtered = 1,
    AcquireStream = 2,
    // Response only. Continue the same grant after yielding to other readers.
    NextPage = 3,
    WorkWindow = 4,
    AcquireWork = 5,
}

pub struct Pull {
    pub replay: Option<usize>,
    pub selection: Selection,
    pub check_activity: bool,
    pub active: Option<bool>,
    pub prior: u32,
    pub failures: Option<u32>,
    pub offset: Option<i64>,
    pub remaining_ttl: Option<u32>,
    pub absolute_expiry: Option<i64>,
    pub slot: Handle,
    pub deadline: u64,
    pub tag: i64,
    pub auto: bool,
    pub receiver: i64,
    pub header_limit: u32,
    pub sizes: Option<(usize, usize)>,
}

impl Pull {
    pub fn configure_link(&mut self, link: &Link) {
        self.selection = if link.work_window() {
            if link.acquisition().is_some() {
                Selection::AcquireWork
            } else {
                Selection::WorkWindow
            }
        } else if link.acquisition().is_some() && link.stream_recovery() {
            Selection::AcquireStream
        } else if link.subject_filter().is_some() {
            Selection::Filtered
        } else {
            Selection::Ordinary
        };
        self.check_activity = link.needs_activity();
    }

    fn delivery_counts(
        &mut self,
        again: &[u8],
        prior: &[u8],
        failed_count: &[u8],
        offset: &[u8],
    ) -> Result<(), Errno> {
        self.prior = u32::try_from(integer(prior)?).map_err(|_| Errno::PROTO)?;
        if (self.prior > 0) != (again == [1]) {
            return Err(Errno::PROTO);
        }
        self.failures = match integer(failed_count)? {
            -1 => None,
            n => Some(
                u32::try_from(n)
                    .ok()
                    .filter(|n| *n <= self.prior)
                    .ok_or(Errno::PROTO)?,
            ),
        };
        self.offset = match integer(offset)? {
            n if matches!(
                self.selection,
                Selection::WorkWindow | Selection::AcquireWork
            ) =>
            {
                if self.auto || n <= 0 || n == i64::MAX {
                    return Err(Errno::PROTO);
                }
                Some(n)
            }
            -1 => None,
            n if n >= 0 && !self.auto && self.failures.is_none() && self.prior == 0 => Some(n),
            _ => return Err(Errno::PROTO),
        };
        Ok(())
    }

    fn validate_deadline(&mut self, id: i64, timeout: &[u8], offset: &[u8]) -> Result<(), Errno> {
        if !self.auto && id == 0 {
            return Err(Errno::PROTO);
        }
        if self.replay.is_none() {
            self.deadline = delivery_deadline(self.deadline, integer(timeout)?)?;
        } else if integer(timeout)? != 0 || integer(offset)? != self.offset.unwrap_or(-1) {
            return Err(Errno::PROTO);
        }
        Ok(())
    }

    fn validate_receiver(&mut self, receiver: &[u8], activity: &[u8]) -> Result<i64, Errno> {
        self.active = match integer(activity)? {
            0 => None,
            1 if self.check_activity => Some(false),
            2 if self.check_activity => Some(true),
            _ => return Err(Errno::PROTO),
        };
        let id = integer(receiver)?;
        if id < 0 || (self.receiver != 0 && self.receiver != id) {
            return Err(Errno::PROTO);
        }
        self.receiver = id;
        Ok(id)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Deliveries,
    NegativeAck,
    Disposition,
    Exclude(Handle),
    AbortStream(Handle, i64),
    ConsumerTimeout(Handle),
    ChannelTimeout,
    Forget,
    Target { forget: bool },
    Checkpoint,
    LinkTimeout,
    Channel,
    Connection,
}
impl Scope {
    pub fn disposition(undeliverable: bool, registered: Option<Handle>) -> Result<Self, Errno> {
        if undeliverable {
            Ok(Self::Exclude(registered.ok_or(Errno::PROTO)?))
        } else {
            Ok(Self::Disposition)
        }
    }
}
pub struct Settlement {
    pub receiver: i64,
    pub tag: i64,
    pub multiple: bool,
    pub requeue: bool,
    pub failed: bool,
    pub scope: Scope,
}

#[derive(Clone, Copy)]
pub enum Registration {
    Direct,
    Dynamic(i64, u8),
    Subscribe {
        ready: bool,
        create: bool,
        exclusive: bool,
        priority: i64,
        global: bool,
        position: (&'static str, i64),
    },
    Cancel,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Ownership {
    Declare,
    Renew,
}

pub struct Commit {
    pub aborted: bool,
    remaining: usize,
    pub returns: u32,
    pub tags: [i64; pg::MAX_BATCH],
}

pub type Proof = (u32, i64, [u8; 32]);
#[derive(Clone, Copy, Default)]
pub enum Check {
    #[default]
    Initial,
    Password(Proof),
    Certificate,
}
#[derive(Default)]
pub struct Account {
    pub started: u64,
    pub revision: i64,
    pub check: Check,
    pub id: u32,
    pub salt: [u8; 16],
    pub verifier: [u8; 32],
    pub loaded: bool,
}
impl Drop for Account {
    fn drop(&mut self) {
        use zeroize::Zeroize as _;
        self.verifier.zeroize();
        if let Check::Password((_, _, ref mut digest)) = self.check {
            digest.zeroize();
        }
    }
}
impl Account {
    fn load(
        &mut self,
        body: &[u8],
        permissions: &mut amqp_sql_core::permissions::Permissions,
    ) -> Result<(), Errno> {
        if self.loaded {
            return Err(Errno::PROTO);
        }
        let (policy, topics);
        (
            self.id,
            self.salt,
            self.verifier,
            self.revision,
            policy,
            topics,
        ) = pg::account(body).map_err(invalid)?;
        permissions.load_grant(policy, topics).ok_or(Errno::PROTO)?;
        self.loaded = true;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub enum Inspection {
    Queue(u8),
    Bindings,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PushCredit {
    Probe,
    Last,
    Available,
}

impl PushCredit {
    /// Automatic deliveries have no global unacknowledged slot to spend.
    pub fn for_delivery(ready: bool, available: Option<u32>, last: impl FnOnce() -> bool) -> Self {
        if !ready || available == Some(0) {
            Self::Probe
        } else if available.is_some_and(|n| n == 1 || last()) {
            Self::Last
        } else {
            Self::Available
        }
    }
}

pub struct Job {
    pub account: Option<Account>,
    pub quota: Option<bool>,
    pub basic_tx: bool,
    /// Guard a durable publish through append or discharge. The row generation
    /// distinguishes a later attachment reusing the same connection slot.
    target_guard: Option<(i64, u16)>,
    pub outcome_command: Option<usize>,
    pub stage: Option<(Handle, pg::Batch)>,
    pub commit: Option<Commit>,
    /// Background jobs use client as a message slot, never a connection.
    pub letter: Option<i64>,
    pub waiter: Option<(Handle, u64)>,
    pub target: Option<i64>,
    pub ownership: Option<Ownership>,
    pub source_window: Option<(i64, u64, bool)>,
    pub registration: Option<(Handle, Name, Registration)>,
    pub clear: Option<bool>,
    pub consumer_count: u32,
    pub inspection: Option<Inspection>,
    pub credit: PushCredit,
    pub push: Option<(Handle, Name)>,
    pub topology: Option<[u8; 4]>,
    pub pull: Option<Pull>,
    pub settlement: Option<Settlement>,
    pub publish: Option<Publisher>,
    pub client: Handle,
    pub channel: u16,
    pub no_wait: bool,
    name: [u8; 1536],
    len: usize,
    pub ready: u32,
    pub next_due: Option<(u64, i64)>,
    pub error: Option<u16>,
    xid: [u8; 20],
    xid_len: usize,
    resolving: bool,
}
impl Job {
    pub fn is_checkpoint(&self) -> bool {
        self.settlement
            .as_ref()
            .is_some_and(|s| s.scope == Scope::Checkpoint)
    }

    pub fn publisher_link(
        client: Handle,
        link: &Link,
        owner: i64,
        scope: u16,
        stage: Option<(Handle, pg::Batch)>,
    ) -> Result<Self, Errno> {
        let mut job = Self::new(client, link.channel());
        job.target_guard = link.durable_target().then_some((owner, scope));
        job.stage = stage;
        if let Some((_, batch)) = stage {
            job.outcome_command = link.needs_outcome_command().then_some(batch.count());
        } else if link.durable_outcomes() {
            job.remember_outcomes(link)?;
        }
        Ok(job)
    }

    fn remember_outcomes(&mut self, link: &Link) -> Result<(), Errno> {
        self.len = link
            .outcome_snapshot(true, &mut self.name)
            .map_err(|_| Errno::PROTO)?;
        Ok(())
    }

    pub fn reply(&self) -> &[u8] {
        self.name.get(..self.len).unwrap_or_default()
    }
    pub fn new(client: Handle, channel: u16) -> Self {
        Self {
            client,
            channel,
            account: None,
            quota: None,
            basic_tx: false,
            target_guard: None,
            outcome_command: None,
            stage: None,
            commit: None,
            letter: None,
            waiter: None,
            target: None,
            no_wait: false,
            name: [0; 1536],
            len: 0,
            topology: None,
            source_window: None,
            registration: None,
            ownership: None,
            clear: None,
            consumer_count: 0,
            inspection: None,
            credit: PushCredit::Available,
            push: None,
            pull: None,
            settlement: None,
            publish: None,
            ready: 0,
            next_due: None,
            error: None,
            xid: [0; 20],
            xid_len: 0,
            resolving: false,
        }
    }
    fn load_letter(&mut self, body: &[u8], messages: &mut Messages<'_>) -> Result<(), Errno> {
        let [
            seq,
            source,
            reason,
            time,
            exchange,
            key,
            target,
            replace,
            override_key,
            trusted,
            props,
        ] = pg::fields(body).map_err(invalid)?;
        let item = integer(seq)?;
        if item == 0 {
            return Ok(());
        }
        if item < 0 || !matches!(replace, [0 | 1]) || !matches!(trusted, [0 | 1]) {
            return Err(Errno::PROTO);
        }
        let death = amqp_sql_protocol::amqp091::death::Death {
            source,
            reason,
            time: u64::try_from(integer(time)?).map_err(|_| Errno::PROTO)?,
            exchange,
            key,
            target,
            override_key: (replace == [1]).then_some(override_key),
            trusted: trusted == [1],
        };
        if messages.letter(self.client, &death, props).is_none() {
            self.error = Some(506);
        } else {
            self.letter = Some(item);
        }
        Ok(())
    }
    fn transaction(&mut self, xid: &[u8]) -> Result<(), Errno> {
        if xid.is_empty() || !xid.iter().all(u8::is_ascii_digit) {
            return Err(Errno::PROTO);
        }
        self.xid
            .get_mut(..xid.len())
            .ok_or(Errno::PROTO)?
            .copy_from_slice(xid);
        self.xid_len = xid.len();
        Ok(())
    }
    fn delivery(&mut self, body: &[u8], messages: &mut Messages<'_>) -> Result<(), Errno> {
        let [
            xid,
            code,
            receiver,
            again,
            left,
            exchange,
            key,
            props,
            data,
            remaining_ttl,
            absolute_ms,
            prior,
            failed_count,
            timeout_ms,
            activity,
            offset,
        ] = pg::fields(body).map_err(invalid)?;
        let pull = self.pull.as_mut().ok_or(Errno::PROTO)?;
        let id = pull.validate_receiver(receiver, activity)?;
        let code = u16::try_from(integer(code)?).map_err(|_| Errno::PROTO)?;
        if code == 206
            && self.push.is_some()
            && !pull.auto
            && pull.replay.is_none()
            && matches!(
                pull.selection,
                Selection::Ordinary | Selection::Filtered | Selection::AcquireStream
            )
            && again == [0]
            && data.is_empty()
            && props.is_empty()
            && integer(left)? == -1
            && integer(offset)? == -1
            && !xid.is_empty()
        {
            pull.selection = Selection::NextPage;
            return self.transaction(xid);
        }
        if matches!(code, 404 | 506 | 507) {
            self.error = Some(code);
            if xid.is_empty() {
                return Ok(());
            }
        } else if code != 0 || !matches!(again, [0 | 1]) {
            return Err(Errno::PROTO);
        } else if integer(left)? == -1 {
            if self.push.is_some() && xid.is_empty() {
                return Ok(());
            }
            self.len = delivery::empty(self.channel, &mut self.name).map_err(|_| Errno::PROTO)?;
        } else {
            pull.validate_deadline(id, timeout_ms, offset)?;
            let remaining = u32::try_from(integer(left)?).map_err(|_| Errno::PROTO)?;
            self.ready = remaining;
            pull.delivery_counts(again, prior, failed_count, offset)?;
            pull.remaining_ttl = match integer(remaining_ttl)? {
                -1 => None,
                n => Some(u32::try_from(n).map_err(|_| Errno::PROTO)?),
            };
            pull.absolute_expiry = match integer(absolute_ms)? {
                -1 => None,
                n @ 1..=publish::MAX_TTL_MS if pull.remaining_ttl.is_some() => Some(n),
                _ => return Err(Errno::PROTO),
            };
            if pull.remaining_ttl.is_some() {
                publish::validate_properties(props)
            } else {
                publish::validate_legacy_properties(props)
            }
            .map_err(|_| Errno::PROTO)?;
            self.len = if let Some((_, tag)) = self.push {
                delivery::deliver(
                    self.channel,
                    tag.bytes(),
                    pull.tag.unsigned_abs(),
                    again == [1],
                    exchange,
                    key,
                    &mut self.name,
                )
            } else {
                delivery::get_ok(
                    self.channel,
                    pull.tag.unsigned_abs(),
                    again == [1],
                    exchange,
                    key,
                    remaining,
                    &mut self.name,
                )
            }
            .map_err(|_| Errno::PROTO)?;
            messages.store(pull.slot, props, data).ok_or(Errno::PROTO)?;
            pull.sizes = Some((props.len(), data.len()));
        }
        self.transaction(xid)
    }
    fn routes(
        &mut self,
        body: &[u8],
        messages: &Messages<'_>,
        out: &mut [u8],
        versions: &mut [u8],
        headers: &mut headers::Index,
        limit: u32,
    ) -> Result<(), Errno> {
        let p = self.publish.as_mut().ok_or(Errno::PROTO)?;
        let Some((publish, message)) = messages.by_handle(p.lookup.ok_or(Errno::PROTO)?) else {
            self.error = Some(506);
            return Ok(());
        };
        if self.stage.is_some() && publish.exchange().is_empty() {
            let pinned = if self.target_guard.is_some() {
                Some(publish.exchange_id.ok_or(Errno::PROTO)?)
            } else {
                None
            };
            return p.default_targets(body, out, pinned);
        }
        let guarded = self.target_guard.is_some() && self.stage.is_some();
        let [id, revision, kind, internal, alternate, rows] = p.snapshot(body, guarded)?;
        let source = integer(id)?;
        let revision = integer(revision)?;
        // The name can be rebound while a sender still holds its link.
        // The final graph append validates the same id and revision again.
        if p.next == 0 && publish.exchange_id.is_some_and(|id| id != source) {
            self.error = Some(404);
            return Ok(());
        }
        let modulus = kind == b"x-modulus-hash";
        let kind = match kind {
            _ if source == 0 => {
                self.error = Some(if p.next == 0 { 404 } else { 506 });
                return Ok(());
            }
            _ if internal == [1] && p.next == 0 && self.letter.is_none() => {
                self.error = Some(403);
                return Ok(());
            }
            b"direct" => Some(routing::Kind::Direct),
            b"topic" => Some(routing::Kind::Topic),
            b"fanout" | b"x-local-random" | b"x-modulus-hash" => Some(routing::Kind::Fanout),
            b"headers" => {
                if !p.indexed {
                    if headers.prepare(message.properties).is_err() {
                        self.error = Some(406);
                        return Ok(());
                    }
                    p.indexed = true;
                }
                None
            }
            _ => return Err(Errno::PROTO),
        };
        if source < 0 || revision <= 0 || !matches!(internal, [0 | 1]) {
            return Err(Errno::PROTO);
        }
        // Zero cannot be a queue identity. LOOKUP uses it to signal that
        // routing this snapshot would skip an unsupported binding.
        if kind == Some(routing::Kind::Fanout) && rows == (-1i64).to_be_bytes() {
            self.error = Some(506);
            return Ok(());
        }
        if rows == [0; 10] {
            self.error = Some(540);
            return Ok(());
        }
        let keys = messages.keys(p.lookup.ok_or(Errno::PROTO)?)?;
        let rows = if modulus {
            pg::modulus_target(rows, keys.clone(), limit).map_err(invalid)?
        } else {
            rows
        };
        p.scan.alternate(integer(alternate)?).map_err(invalid)?;
        let count = if kind == Some(routing::Kind::Topic) {
            keys.len()
        } else {
            1
        };
        p.scan.key_count(count);
        match p.scan.try_step(
            (source, revision),
            rows,
            limit,
            out,
            versions,
            |predicate| {
                if let Some(kind) = kind {
                    matches_any_key(kind, predicate, keys.clone())
                } else {
                    headers
                        .matches(message.properties, predicate)
                        .map_err(|_| pg::Error::Invalid)
                }
            },
        ) {
            Ok(pg::Progress::Done { queues, versions }) => {
                p.targets = queues;
                p.versions = versions;
                p.next = 0;
            }
            Ok(pg::Progress::Lookup(next)) => p.next = next,
            Ok(pg::Progress::More) => p.row_size = Some(body.len()),
            Err(pg::Error::Capacity) => self.error = Some(506),
            Err(e) => return Err(invalid(e)),
        }
        Ok(())
    }
    fn mark_aborted(&mut self) {
        if let Some(commit) = self.commit.as_mut() {
            commit.aborted = true;
        }
        if let Some(publish) = self.publish.as_mut() {
            publish.aborted = true;
        }
    }
    fn server_error(&mut self, packet: &[u8]) {
        if let Some(code) = sqlstate(packet) {
            self.error = Some(match code {
                b"AQ405" => 405,
                b"AQ404" => 404,
                b"AQ507" => 507,
                b"P0001" => 406,
                _ => 506,
            });
        }
    }
    fn commit_row(&mut self, body: &[u8]) -> Result<(), Errno> {
        let commit = self.commit.as_mut().ok_or(Errno::PROTO)?;
        let [xid, count, deadline, tag, signed] = pg::fields(body).map_err(invalid)?;
        if self.xid_len != 0 && self.xid.get(..self.xid_len) != Some(xid) {
            return Err(Errno::PROTO);
        }
        let index = pg::MAX_BATCH
            .checked_sub(commit.remaining)
            .ok_or(Errno::PROTO)?;
        let signed = integer(signed)?;
        if signed == i64::MIN {
            return Err(Errno::PROTO);
        }
        *commit.tags.get_mut(index).ok_or(Errno::PROTO)? = signed;

        let n = u32::try_from(integer(count)?).map_err(|_| Errno::PROTO)?;
        self.ready = self.ready.checked_add(n).ok_or(Errno::PROTO)?;
        match (integer(deadline)?, integer(tag)?) {
            (-3, 0) if n == 0 && signed == 0 => commit.returns |= 1u32 << index,
            (-2, 0) if n == 0 && signed == 0 => {}
            (-1, 0) if signed != 0 => self.next_due = None,
            (d, t) if signed != 0 && d >= 0 && t > 0 => {
                self.next_due = Some((u64::try_from(d).map_err(|_| Errno::PROTO)?, t));
            }
            _ => return Err(Errno::PROTO),
        }
        commit.remaining -= 1;
        self.transaction(xid)
    }
    fn resolve_row(&mut self, body: &[u8]) -> Result<(), Errno> {
        let [status] = pg::fields(body).map_err(invalid)?;
        if status == b"aborted" {
            self.mark_aborted();
        }
        if status != b"committed" {
            self.error = Some(506);
        }
        Ok(())
    }
    fn target_row(&mut self, body: &[u8]) -> Result<(), Errno> {
        let id = if self.target == Some(-2) {
            let [xid, id, records] = pg::fields(body).map_err(invalid)?;
            self.transaction(xid)?;
            if records.len() > 272 || (integer(id)? <= 0 && !records.is_empty()) {
                return Err(Errno::PROTO);
            }
            self.name
                .get_mut(..records.len())
                .ok_or(Errno::PROTO)?
                .copy_from_slice(records);
            self.len = records.len();
            id
        } else if self.ownership == Some(Ownership::Declare) {
            let [xid, id] = pg::fields(body).map_err(invalid)?;
            self.transaction(xid)?;
            id
        } else {
            let [id] = pg::fields(body).map_err(invalid)?;
            id
        };
        let id = integer(id)?;
        if id < 0
            && !(matches!(self.target, Some(-1 | -2)) && matches!(id, -403 | -405 | -406 | -506))
        {
            return Err(Errno::PROTO);
        }
        self.target = Some(id);
        Ok(())
    }

    fn settlement_row(&mut self, body: &[u8]) -> Result<(), Errno> {
        let settlement = self.settlement.as_ref().ok_or(Errno::PROTO)?;
        let [xid, count, deadline, tag] = if settlement.scope == Scope::NegativeAck {
            let [xid, count, deadline, tag, items] = pg::fields(body).map_err(invalid)?;
            if !settlement.multiple && integer(count)? != 1 {
                return Err(Errno::PROTO);
            }
            pg::letter_ids(items).map_err(invalid)?;
            self.name
                .get_mut(..items.len())
                .ok_or(Errno::PROTO)?
                .copy_from_slice(items);
            self.len = items.len();
            [xid, count, deadline, tag]
        } else {
            pg::fields(body).map_err(invalid)?
        };
        self.next_due = match (integer(deadline)?, integer(tag)?) {
            (-1, 0) => None,
            (n, t) if n >= 0 && t > 0 => Some((u64::try_from(n).map_err(|_| Errno::PROTO)?, t)),
            _ => return Err(Errno::PROTO),
        };
        self.ready = u32::try_from(integer(count)?).map_err(|_| Errno::PROTO)?;
        self.transaction(xid)
    }

    fn registration_row(&mut self, body: &[u8]) -> Result<(), Errno> {
        let [xid, status] = if let Some((receiver, deadline, work)) = self.source_window.as_mut() {
            let [xid, status, id, offsets, kind, timeout] = pg::fields(body).map_err(invalid)?;
            *deadline = delivery_deadline(*deadline, integer(timeout)?)?;
            *work = match kind {
                [0] => false,
                [1] => true,
                _ => return Err(Errno::PROTO),
            };
            *receiver = integer(id)?;
            if offsets.len() > 64
                || !offsets.len().is_multiple_of(8)
                || *receiver < 0
                || (*receiver == 0) != offsets.is_empty()
            {
                return Err(Errno::PROTO);
            }
            self.len = offsets.len();
            self.name
                .get_mut(..self.len)
                .ok_or(Errno::PROTO)?
                .copy_from_slice(offsets);
            [xid, status]
        } else {
            pg::fields(body).map_err(invalid)?
        };
        let code = u16::try_from(integer(status)?).map_err(|_| Errno::PROTO)?;
        match code {
            0 => {}
            403 | 404 | 405 | 406 | 506 | 540 => self.error = Some(code),
            _ => return Err(Errno::PROTO),
        }
        self.transaction(xid)
    }

    fn row(&mut self, body: &[u8], messages: &mut Messages<'_>) -> Result<(), Errno> {
        if self.resolving {
            return self.resolve_row(body);
        }
        if self.commit.is_some() {
            return self.commit_row(body);
        }
        if self.target.is_some() {
            return self.target_row(body);
        }
        if self.ownership == Some(Ownership::Renew) {
            let [count] = pg::fields(body).map_err(invalid)?;
            self.ready = u32::try_from(integer(count)?).map_err(|_| Errno::PROTO)?;
            return Ok(());
        }
        if self.clear.is_some() {
            let [xid, status, removed] = pg::fields(body).map_err(invalid)?;
            self.ready = u32::try_from(integer(removed)?).map_err(|_| Errno::PROTO)?;
            match integer(status)? {
                0 => {}
                code @ (404 | 406 | 506) => {
                    self.error = Some(u16::try_from(code).map_err(|_| Errno::PROTO)?);
                }
                _ => return Err(Errno::PROTO),
            }
            return self.transaction(xid);
        }
        if matches!(self.registration, Some((_, _, Registration::Direct))) {
            let [xid, address] = pg::fields(body).map_err(invalid)?;
            if address.len() != publish::DIRECT_SIZE
                || !address.starts_with(publish::DIRECT_PREFIX)
                || !address
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
            {
                return Err(Errno::PROTO);
            }
            self.name
                .get_mut(..address.len())
                .ok_or(Errno::PROTO)?
                .copy_from_slice(address);
            self.len = address.len();
            return self.transaction(xid);
        }
        if self.topology.is_some() || self.registration.is_some() {
            return self.registration_row(body);
        }
        if self.pull.is_some() {
            return self.delivery(body, messages);
        }
        if self.settlement.is_some() {
            return self.settlement_row(body);
        }
        if let Some(publish) = &mut self.publish {
            let [xid, id, routed, accepted] = pg::fields(body).map_err(invalid)?;
            let id = i64::from_be_bytes(id.try_into().map_err(|_| Errno::PROTO)?);
            if id <= 0
                || (publish.id != 0 && publish.id != id)
                || xid.is_empty()
                || !xid.iter().all(u8::is_ascii_digit)
            {
                return Err(Errno::PROTO);
            }
            publish.id = id;
            publish.route = Some(match (routed, accepted) {
                ([1], [1]) => Route::Accepted,
                ([0], [1]) => Route::Unroutable,
                ([1], [0]) => Route::Rejected,
                _ => return Err(Errno::PROTO),
            });
            return self.transaction(xid);
        }
        match self.inspection {
            Some(Inspection::Bindings) => self.binding_rows(body),
            Some(Inspection::Queue(_)) => self.inspected(body),
            None => self.declared(body),
        }
    }

    fn binding_rows(&mut self, body: &[u8]) -> Result<(), Errno> {
        let [xid, rows] = pg::fields(body).map_err(invalid)?;
        if rows == [255, 255] {
            self.error = Some(413);
        } else {
            self.name
                .get_mut(..rows.len())
                .ok_or(Errno::PROTO)?
                .copy_from_slice(rows);
            self.len = rows.len();
        }
        if !xid.is_empty() {
            return Err(Errno::PROTO);
        }
        Ok(())
    }

    fn inspected(&mut self, body: &[u8]) -> Result<(), Errno> {
        fn optional<'a>(flag: &[u8], value: &'a [u8]) -> Result<Option<&'a [u8]>, Errno> {
            match flag {
                [0] if value.is_empty() => Ok(None),
                [1] => Ok(Some(value)),
                _ => Err(Errno::PROTO),
            }
        }
        let [
            xid,
            ready,
            consumers,
            flags,
            args,
            timeout,
            has_dlx,
            dlx,
            has_key,
            key,
            metadata,
        ] = pg::fields(body).map_err(invalid)?;
        self.ready = u32::try_from(integer(ready)?).map_err(|_| Errno::PROTO)?;
        self.consumer_count = u32::try_from(integer(consumers)?).map_err(|_| Errno::PROTO)?;
        let flags = u8::try_from(integer(flags)?)
            .ok()
            .filter(|v| (*v <= 15 && args.len() != 17) || (*v == 18 && args.len() == 17))
            .ok_or(Errno::PROTO)?;
        self.inspection = Some(Inspection::Queue(flags));
        self.len = amqp_sql_protocol::amqp10::management::stored_arguments(
            args,
            flags & 1 != 0,
            u32::try_from(integer(timeout)?).map_err(|_| Errno::PROTO)?,
            optional(has_dlx, dlx)?,
            optional(has_key, key)?,
            &mut self.name,
        )
        .map_err(|_| Errno::PROTO)?;
        if !metadata.is_empty() {
            self.len = amqp_sql_protocol::amqp10::management::append_metadata(
                &mut self.name,
                self.len,
                metadata,
            )
            .map_err(|_| Errno::PROTO)?;
        }
        if !xid.is_empty() {
            return Err(Errno::PROTO);
        }
        Ok(())
    }
    fn declared(&mut self, body: &[u8]) -> Result<(), Errno> {
        let [xid, name, ready, id, consumers] = pg::fields(body).map_err(invalid)?;
        self.consumer_count = u32::try_from(integer(consumers)?).map_err(|_| Errno::PROTO)?;
        let id = i64::from_be_bytes(id.try_into().map_err(|_| Errno::PROTO)?);
        if id == 0 && xid.is_empty() {
            self.error = Some(404);
            return Ok(());
        }
        if id <= 0
            || name.is_empty()
            || name.contains(&0)
            || core::str::from_utf8(name).is_err()
            || !xid.iter().all(u8::is_ascii_digit)
        {
            return Err(Errno::PROTO);
        }
        self.ready = u32::try_from(i64::from_be_bytes(
            ready.try_into().map_err(|_| Errno::PROTO)?,
        ))
        .map_err(|_| Errno::OVERFLOW)?;
        self.name
            .get_mut(..name.len())
            .ok_or(Errno::PROTO)?
            .copy_from_slice(name);
        self.len = name.len();
        if xid.is_empty() && publish::direct(name) {
            return Ok(());
        }
        self.transaction(xid)
    }
}

fn invalid(_: pg::Error) -> Errno {
    Errno::PROTO
}

#[derive(PartialEq, Eq)]
enum Phase {
    Authenticate,
    Authenticated,
    Check,
    Ready,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Maintenance {
    Segments,
    Sweep,
    Connections,
    RenewDispatch,
    Observe,
    Grants,
}

// Initial response space. A longer Parse reserves its full size.
// Only packets within the guaranteed prefix are eligible for retry.
const REBIND_START: usize = 3072;

fn sqlstate(packet: &[u8]) -> Option<&[u8]> {
    if packet.first() != Some(&b'E') {
        return None;
    }
    packet
        .get(5..)?
        .split_inclusive(|b| *b == 0)
        .find_map(|field| field.strip_prefix(b"C")?.strip_suffix(b"\0"))
}

fn retain_bind(response: Response, packet: &[u8]) -> bool {
    if packet.len() > REBIND_START {
        return false; // The response overwrote parameter bytes.
    }
    match packet.first() {
        Some(b'E') if response == Response::Bind => packet.get(5..).is_some_and(|fields| {
            fields
                .split_inclusive(|b| *b == 0)
                .any(|field| matches!(field, b"C26000\0" | b"C0A000\0"))
        }),
        Some(b'N' | b'S' | b'Z') => true,
        _ => false,
    }
}

// Keep the first idle session available for settlement and control
// whenever there are at least two live PostgreSQL connections.
pub fn unreserved(slots: &[Slot<'_>]) -> Option<usize> {
    let reserve = usize::from(slots.iter().filter(|s| s.online()).nth(1).is_some());
    slots
        .iter()
        .enumerate()
        .filter(|(_, s)| s.idle())
        .nth(reserve)
        .map(|(i, _)| i)
}

pub fn publisher<'a, 'b>(slots: &'a mut [Slot<'b>]) -> Result<&'a mut Slot<'b>, u16> {
    unreserved(slots).and_then(|i| slots.get_mut(i)).ok_or(506)
}

pub struct Slot<'a> {
    vhost: &'a str,
    pub vhost_id: i64,
    pub broker_id: [u8; 16],
    pub permissions: amqp_sql_core::permissions::Permissions,
    pub instance: i64,
    publisher: i64,
    sequence: i64,
    addr: SocketAddrUnix,
    index: u16,
    generation: u16,
    failures: u8,
    remaining: u16,
    phase: Phase,
    startup: [u8; 4096],
    startup_len: usize,
    fd: Option<OwnedFd>,
    token: EventData,
    targets: &'a mut [u8],
    versions: &'a mut [u8],
    headers: headers::Index,
    limits: Limits,
    buffer: &'a mut [u8],
    offset: usize,
    target: usize,
    writing: bool,
    response: Response,
    parsed: Option<&'static str>,
    retained: Option<core::ops::Range<usize>>,
    pub job: Option<Job>,
    pub sample: Option<pg::StorageSample>,
    pub maintenance: Option<(Maintenance, i64)>,
    pub drop_after_reply: bool,
    pub deadline: u64,
    byte_limit: i64,
    unacked: i64,
}

impl<'a> Slot<'a> {
    fn socket(&self) -> Result<&OwnedFd, Errno> {
        self.fd.as_ref().ok_or(Errno::NOTCONN)
    }
    fn interest(&self, poll: &OwnedFd, flags: EventFlags) -> Result<(), Errno> {
        epoll::modify(poll, self.socket()?, self.token, flags)
    }
    fn begin(&mut self, len: usize) {
        self.target = len;
        self.offset = 0;
        self.writing = true;
        self.response = Response::Parse;
        // Every other request replaces the unnamed statement. This also
        // covers startup, reconnection, maintenance and multi-query jobs.
        self.parsed = None;
        self.retained = None;
    }
    // One syscall per turn. Read only the current packet so buffered data
    // never needs a second readiness notification.
    fn transfer(&mut self) -> Result<Option<usize>, Errno> {
        let fd = self.fd.as_ref().ok_or(Errno::NOTCONN)?;
        let data = self
            .buffer
            .get_mut(self.offset..self.target)
            .ok_or(Errno::PROTO)?;
        let n = if self.writing {
            net::send(fd, data, SendFlags::NOSIGNAL)?
        } else {
            net::recv(fd, data, RecvFlags::empty())?.0
        };
        if n == 0 {
            return Err(Errno::CONNRESET);
        }
        self.offset += n;
        if self.offset < self.target {
            return Ok(None);
        }
        if !self.writing && self.target == 5 {
            self.target = pg::packet_size(self.buffer, self.buffer.len()).map_err(invalid)?;
            if self.target > 5 {
                return Ok(None);
            }
        }
        let packet = (!self.writing).then_some(self.target);
        self.writing = false;
        self.target = 5;
        self.offset = 0;
        Ok(packet)
    }

    fn handshake(&mut self, size: usize) -> Result<(), Errno> {
        let packet = self.buffer.get(..size).ok_or(Errno::PROTO)?;
        if self.phase == Phase::Check {
            match self.response.accept(packet).map_err(invalid)? {
                Event::Row(data) => {
                    let [ok, sync, _, id, host, broker] = pg::fields(data).map_err(invalid)?;
                    let broker: [u8; 16] = broker.try_into().map_err(|_| Errno::PROTO)?;
                    let host = integer(host)?;
                    if self.instance != 0
                        || broker == [0; 16]
                        || (self.broker_id != [0; 16] && self.broker_id != broker)
                        || host <= 0
                        || (self.vhost_id != 0 && self.vhost_id != host)
                    {
                        return Err(Errno::ACCESS);
                    }
                    self.vhost_id = host;
                    self.broker_id = broker;
                    self.instance = integer(id)?;
                    if self.instance <= 0 || ok != [1] || !matches!(sync, b"on" | b"remote_apply") {
                        return Err(Errno::ACCESS);
                    }
                }
                Event::Committed => {
                    if self.instance <= 0 {
                        return Err(Errno::ACCESS);
                    }
                    self.phase = Phase::Ready;
                    self.failures = 0;
                    self.remaining = 0;
                }
                Event::Aborted => return Err(Errno::ACCESS),
                Event::More => {}
            }
        } else {
            match packet {
                b"R\0\0\0\x08\0\0\0\0" if self.phase == Phase::Authenticate => {
                    self.phase = Phase::Authenticated;
                }
                [b'K' | b'S' | b'N', ..] => {}
                b"Z\0\0\0\x05I" if self.phase == Phase::Authenticated => {
                    let n = pg::query(
                        CHECK,
                        &[
                            &i64::from(self.remaining).to_be_bytes(),
                            self.vhost.as_bytes(),
                        ],
                        self.buffer,
                    )
                    .map_err(invalid)?;
                    self.begin(n);
                    self.phase = Phase::Check;
                }
                _ => return Err(Errno::ACCESS),
            }
        }
        Ok(())
    }

    fn open(&mut self, now: u64) -> Result<(), Errno> {
        let fd = crate::sockets::stream(AddressFamily::UNIX)?;
        net::connect(&fd, &self.addr)?;
        self.fd = Some(fd);
        self.instance = 0;
        self.publisher = 0;
        self.sequence = 0;
        self.buffer
            .get_mut(..self.startup_len)
            .ok_or(Errno::INVAL)?
            .copy_from_slice(self.startup.get(..self.startup_len).ok_or(Errno::INVAL)?);
        self.begin(self.startup_len);
        self.phase = Phase::Authenticate;
        self.deadline = now.saturating_add(TIMEOUT);
        Ok(())
    }

    pub fn timed_out(&self, now: u64) -> bool {
        self.fd.is_some() && !self.idle() && now >= self.deadline
    }

    // One nonblocking attempt per timer expiry. Backoff caps the rate even
    // during an extended outage. A session is unavailable until CHECK commits.
    pub fn reconnect(&mut self, poll: &OwnedFd, now: u64) {
        if self.fd.is_some() || now < self.deadline {
            return;
        }
        let next = self.generation.wrapping_add(1);
        if self.open(now).is_err() {
            self.backoff(now);
            return;
        }
        self.generation = next;
        self.token =
            EventData::new_u64((u64::from(next) << 48) | (u64::from(self.index) << 32) | MASK);
        if self
            .socket()
            .and_then(|fd| epoll::add(poll, fd, self.token, EventFlags::OUT))
            .is_err()
        {
            self.fd = None;
            self.backoff(now);
        }
    }

    fn backoff(&mut self, now: u64) {
        let jitter = (now ^ (u64::from(self.index) * 13_579_071)) % 100_000_000;
        self.deadline = now.saturating_add((100_000_000u64 << self.failures) + jitter);
        self.failures = (self.failures + 1).min(6);
    }
    pub fn is_connected(&self) -> bool {
        self.fd.is_some()
    }
    pub fn matches_token(&self, token: u64) -> bool {
        self.fd.is_some() && self.token.u64() == token
    }

    pub fn prepare(
        config: Database<'_>,
        vhost: &'a str,
        limits: &Limits,
        index: u16,
        buffer: &'a mut [u8],
    ) -> Result<Self, Errno> {
        let addr = SocketAddrUnix::new(config.socket)?;
        let mut startup = [0; 4096];
        let startup_len = pg::startup(
            config.user.as_bytes(),
            config.database.as_bytes(),
            &mut startup,
        )
        .map_err(invalid)?;
        let (targets, buffer) = buffer
            .split_at_mut_checked(target_bytes(limits)?)
            .ok_or(Errno::OVERFLOW)?;
        let (versions, buffer) = buffer
            .split_at_mut_checked(version_bytes(limits)?)
            .ok_or(Errno::OVERFLOW)?;
        Ok(Self {
            vhost,
            vhost_id: 0,
            broker_id: [0; 16],
            targets,
            versions,
            headers: headers::Index::default(),
            limits: *limits,
            fd: None,
            addr,
            index,
            generation: 0,
            failures: 0,
            remaining: limits.db_connections - index - 1,
            phase: Phase::Authenticate,
            startup,
            startup_len,
            token: EventData::new_u64((u64::from(index) << 32) | MASK),
            buffer,
            instance: 0,
            publisher: 0,
            sequence: 0,
            offset: 0,
            target: 5,
            writing: false,
            response: Response::Parse,
            parsed: None,
            retained: None,
            job: None,
            permissions: amqp_sql_core::permissions::Permissions::FULL,
            sample: None,
            maintenance: None,
            drop_after_reply: false,
            deadline: 0,
            byte_limit: i64::from(limits.max_message_size)
                .checked_mul(i64::from(limits.message_buffers))
                .ok_or(Errno::OVERFLOW)?,
            unacked: i64::from(limits.max_unacked_total),
        })
    }

    /// The listener has not accepted clients yet. A stop request can
    /// abandon startup and drop every socket without a drain.
    pub fn connect(
        &mut self,
        poll: &OwnedFd,
        clock: &Clock,
        stop: impl Fn() -> Result<bool, Errno>,
    ) -> Result<bool, Errno> {
        self.open(clock.nanos())?;
        for _ in 0..8192 {
            if stop()? {
                return Ok(false);
            }
            if clock.nanos() >= self.deadline {
                break;
            }
            match self.transfer() {
                Err(Errno::AGAIN | Errno::INTR) => std::thread::sleep(Duration::from_millis(1)),
                Err(e) => return Err(e),
                Ok(None) => {}
                Ok(Some(n)) => self.handshake(n)?,
            }
            if self.phase == Phase::Ready {
                break;
            }
        }
        if self.phase != Phase::Ready {
            return Err(Errno::TIMEDOUT);
        }
        epoll::add(poll, self.socket()?, self.token, EventFlags::IN)?;
        Ok(true)
    }

    fn launch(&mut self, poll: &OwnedFd, now: u64, len: usize) -> Result<(), Errno> {
        self.interest(poll, EventFlags::OUT)?;
        self.begin(len);
        self.deadline = now.saturating_add(TIMEOUT);
        Ok(())
    }
    pub fn elapsed(&self, now: u64) -> u64 {
        now.saturating_sub(self.deadline.saturating_sub(TIMEOUT))
    }
    pub fn online(&self) -> bool {
        self.fd.is_some() && self.phase == Phase::Ready
    }
    pub fn idle(&self) -> bool {
        self.online() && self.job.is_none() && self.maintenance.is_none()
    }
    pub fn maintain(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        task: Maintenance,
        argument: i64,
    ) -> Result<(), Errno> {
        let statement = match task {
            Maintenance::Grants=>return Err(Errno::INVAL),
            Maintenance::Connections => "SELECT $1::bigint FROM amqp.release_connections(NULL,NULL)",
            Maintenance::Sweep => {
                "SELECT $1::bigint FROM amqp.expire_queue(), amqp.release_dynamic(NULL,NULL,NULL,1), amqp.release_exclusive(NULL,NULL,1), amqp.unsubscribe(NULL,NULL,NULL,NULL,64), amqp.sweep_expired()"
            }
            Maintenance::Observe => "WITH queues AS MATERIALIZED (
                    SELECT queue_id,ready,leased FROM amqp.dispatch
                    WHERE vhost=amqp.active_vhost() LIMIT $1::bigint
                ), sources AS MATERIALIZED (
                    SELECT queue_id,owner_id,token FROM amqp.durable_sources
                    WHERE vhost=amqp.active_vhost() LIMIT $2::bigint
                ), parked AS MATERIALIZED (
                    SELECT CASE WHEN max(held.n)>8 THEN -1 ELSE coalesce(sum(held.n),0)::bigint END AS messages,
                           coalesce(sum(held.bytes),0)::bigint AS bytes
                    FROM sources s CROSS JOIN LATERAL (
                        SELECT count(*) AS n,sum(w.body_bytes) AS bytes FROM (
                            SELECT o.body_bytes FROM amqp.outstanding o
                            WHERE o.source_owner=s.owner_id AND o.source_token=s.token AND o.queue_id=s.queue_id
                              AND o.epoch=0 AND o.delivery IS NOT NULL LIMIT 9
                        ) w
                    ) held
                )
                SELECT count(*), coalesce(sum(q.ready),0)::bigint, coalesce(sum(q.leased),0)::bigint,
                (SELECT greatest(age(datfrozenxid),0)::bigint FROM pg_database WHERE datname=current_database()),
                (SELECT coalesce(sum(n_dead_tup),0)::bigint FROM pg_stat_user_tables WHERE schemaname='amqp'),
                coalesce(sum(s.pending),0)::bigint,
                greatest(0::bigint, floor(extract(epoch FROM statement_timestamp()-min(
                    CASE WHEN s.pending>0 THEN (SELECT l.died FROM amqp.dead_letters l
                        WHERE l.queue_id=q.queue_id ORDER BY l.died LIMIT 1) END)))::bigint),
                (SELECT count(*) FROM sources),(SELECT messages FROM parked),(SELECT bytes FROM parked)
                FROM queues q LEFT JOIN amqp.dead_sources s ON s.queue_id=q.queue_id",
            Maintenance::Segments => "SELECT amqp.maintain_segments($1::bigint)",
            Maintenance::RenewDispatch => "SELECT amqp.renew_dispatch($1::bigint)",
        };
        let n = if task == Maintenance::Observe {
            let sources = i64::from(self.limits.max_consumers) + 1;
            pg::query(
                statement,
                &[&argument.to_be_bytes(), &sources.to_be_bytes()],
                self.buffer,
            )
        } else {
            pg::query(statement, &[&argument.to_be_bytes()], self.buffer)
        }
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.sample = None;
        self.maintenance = Some((task, -1));
        Ok(())
    }
    pub fn check_grants(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        revisions: &[(u64, i64)],
    ) -> Result<(), Errno> {
        let len = pg::grant_query(owner, revisions, self.buffer).map_err(invalid)?;
        self.launch(poll, now, len)?;
        self.maintenance = Some((Maintenance::Grants, -1));
        Ok(())
    }

    pub fn change_channels(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        key: Handle,
        opening: bool,
    ) -> Result<(), Errno> {
        let n = pg::query(
            "SELECT amqp.change_channels($1::bigint,$2::bigint,$3::boolean)",
            &[
                &owner.to_be_bytes(),
                &key.token().to_be_bytes(),
                &[u8::from(opening)],
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        let mut job = Job::new(key, 0);
        job.quota = Some(opening);
        job.ready = 2;
        self.job = Some(job);
        Ok(())
    }

    pub fn lookup_account(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        key: Handle,
        user: &[u8],
        check: Check,
    ) -> Result<(), Errno> {
        // The password worker sees one fixed-shape row even for absent users.
        // Only a certificate or a successful password recheck may reserve a slot.
        let query = "WITH candidate AS MATERIALIZED (
            SELECT a.id,a.salt,a.verifier,g.revision,g.permissions,g.topic_policy
            FROM amqp.users a JOIN amqp.vhost_access g ON g.account=a.id
            WHERE g.vhost=amqp.active_vhost() AND a.username=$1::text
          ), admitted AS MATERIALIZED (
            SELECT * FROM candidate WHERE CASE
              WHEN $2::bigint=-1 THEN true
              WHEN $2::bigint=-2 OR revision=$2::bigint THEN amqp.admit_connection($3::bigint,$4::bigint,id,revision)
              ELSE false END
          )
          SELECT coalesce(u.id,0)::bigint,coalesce(u.salt,decode(repeat('00',16),'hex')),
          coalesce(u.verifier,decode(repeat('00',32),'hex')),coalesce(u.revision,0)::bigint,
          CASE WHEN u.id IS NULL THEN decode('000101000101000101','hex') ELSE u.permissions END,
          CASE WHEN u.id IS NULL THEN decode('0000','hex') ELSE u.topic_policy END
          FROM (VALUES(1)) dummy(n) LEFT JOIN admitted u ON true";
        let revision = match check {
            Check::Initial => -1,
            Check::Password((_, revision, _)) => revision.max(0),
            Check::Certificate => -2,
        };
        let n = pg::query(
            query,
            &[
                user,
                &revision.to_be_bytes(),
                &owner.to_be_bytes(),
                &key.token().to_be_bytes(),
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        let mut job = Job::new(key, 0);
        job.account = Some(Account {
            check,
            started: now,
            ..Account::default()
        });
        self.job = Some(job);
        Ok(())
    }

    pub fn renew(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        client: Handle,
    ) -> Result<(), Errno> {
        let n = pg::query(
            RENEW,
            &[&owner.to_be_bytes(), &client.token().to_be_bytes()],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(Job {
            ownership: Some(Ownership::Renew),
            ..Job::new(client, 0)
        });
        Ok(())
    }
    pub fn registration(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        queue: &[u8],
        source: Option<(&Link, &[u8], u32)>,
    ) -> Result<(), Errno> {
        let (id, _, adding) = job.registration.ok_or(Errno::INVAL)?;
        let mut program = [0; 255];
        let filter = source
            .map(|(link, _, _)| link.predicate(&mut program))
            .transpose()
            .map_err(|_| Errno::PROTO)?
            .flatten();
        let n = if matches!(adding, Registration::Direct) {
            pg::query(
                SUBSCRIBE_REPLY,
                &[
                    &owner.to_be_bytes(),
                    &id.token().to_be_bytes(),
                    &job.client.token().to_be_bytes(),
                    &i64::from(job.channel).to_be_bytes(),
                ],
                self.buffer,
            )
        } else if let Registration::Dynamic(priority,policy)=adding {
            pg::query("SELECT pg_current_xact_id()::text,amqp.apply_credit(amqp.attach_dynamic_source($1::text,$2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::bigint,$7::bigint,$8::bigint,$9::bigint,$10::bigint,CASE WHEN $11::boolean THEN $12::bytea END,$13::boolean),$2::bigint,$3::bigint,false)",
                &[queue,&owner.to_be_bytes(),&id.token().to_be_bytes(),&job.client.token().to_be_bytes(),
                  &i64::from(job.channel).to_be_bytes(),&priority.to_be_bytes(),&self.byte_limit.to_be_bytes(),
                  &self.unacked.to_be_bytes(),&i64::from(self.limits.max_queues).to_be_bytes(),&i64::from(policy).to_be_bytes(),
                  &[u8::from(filter.is_some())],filter.map_or(&[][..], |(_,v)|v),
                  &[u8::from(matches!(filter, Some((FilterKind::Topic, _))))]],self.buffer)
        } else if let Registration::Subscribe {
            ready,
            create,
            exclusive,
            priority,
            global,
            position,
        } = adding
        {
            if let Some((link,cid,uid))=source.filter(|(link,_,_)|link.durable_source()){
                let mut config=[0;336];
                let timeout=i64::from(self.limits.consumer_timeout_ms);
                let params: &[&[u8]]=&[
                    queue,&owner.to_be_bytes(),&id.token().to_be_bytes(),
                    &job.client.token().to_be_bytes(),&i64::from(job.channel).to_be_bytes(),
                    &priority.to_be_bytes(),&[u8::from(filter.is_some())],
                    filter.map_or(&[][..],|(_,v)|v),&[u8::from(matches!(filter, Some((FilterKind::Topic,_))))],
                    position.0.as_bytes(),&position.1.to_be_bytes(),cid,link.link_name(),
                    &i64::from(uid).to_be_bytes(),link.source_config(&mut config).map_err(|_|Errno::PROTO)?,
                    &i64::from(self.limits.max_consumers).to_be_bytes(),
                    &i64::try_from(now).map_err(|_|Errno::OVERFLOW)?.to_be_bytes(),&timeout.to_be_bytes()];
                if link.stream_recovery(){
                    job.source_window=Some((0,now,false));
                    pg::query(RESUME_SOURCE,params,self.buffer)
                }else{
                    pg::query(DURABLE_SOURCE,params.get(..16).ok_or(Errno::PROTO)?,self.buffer)
                }
            }else{
            pg::query(
                SUBSCRIBE,
                &[
                    queue,
                    &owner.to_be_bytes(),
                    &id.token().to_be_bytes(),
                    &job.client.token().to_be_bytes(),
                    &i64::from(job.channel).to_be_bytes(),
                    &[u8::from(exclusive)],
                    &priority.to_be_bytes(),
                    &[u8::from(global)],
                    &[u8::from(filter.is_some())],
                    filter.map_or(&[][..], |(_, v)| v),
                    &[u8::from(matches!(filter, Some((FilterKind::Topic, _))))],
                    &[u8::from(create)],
                    &self.byte_limit.to_be_bytes(),
                    &self.unacked.to_be_bytes(),
                    &i64::from(self.limits.max_queues).to_be_bytes(),
                    &[u8::from(ready)],
                    position.0.as_bytes(),
                    &position.1.to_be_bytes(),
                ],
                self.buffer,
            )}
        } else {
            pg::query(
                UNSUBSCRIBE,
                &[&owner.to_be_bytes(), &id.token().to_be_bytes()],
                self.buffer,
            )
        }
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }
    pub fn clear(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        request: amqp_sql_protocol::amqp091::queue::Clear<'_>,
    ) -> Result<(), Errno> {
        let n = pg::query(
            CLEAR,
            &[
                request.name,
                &[u8::from(request.delete)],
                &[request.flags & 1],
                &[(request.flags >> 1) & 1],
                &owner.to_be_bytes(),
                &job.client.token().to_be_bytes(),
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        job.clear = Some(request.delete);
        job.no_wait = request.no_wait();
        self.job = Some(job);
        Ok(())
    }
    pub fn bindings(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        r: topology::Request<'_>,
    ) -> Result<(), Errno> {
        let queue = matches!(r.reply, [0, 50, 0, 51]);
        let n = pg::query(
            BINDINGS,
            &[
                r.exchange,
                r.key,
                &[u8::from(queue)],
                r.queue,
                &owner.to_be_bytes(),
                &job.client.token().to_be_bytes(),
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        job.inspection = Some(Inspection::Bindings);
        self.job = Some(job);
        Ok(())
    }

    pub fn inspect(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        name: &[u8],
    ) -> Result<(), Errno> {
        let n = pg::query(
            INSPECT,
            &[
                name,
                &owner.to_be_bytes(),
                &job.client.token().to_be_bytes(),
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        job.inspection = Some(Inspection::Queue(0));
        self.job = Some(job);
        Ok(())
    }

    pub fn submit(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        client: Handle,
        channel: u16,
        declaration: Declare<'_>,
    ) -> Result<(), Errno> {
        if publish::direct(declaration.name) {
            let n = pg::query(CHECK_REPLY, &[declaration.name], self.buffer).map_err(invalid)?;
            self.launch(poll, now, n)?;
            self.job = Some(Job {
                no_wait: declaration.no_wait,
                ..Job::new(client, channel)
            });
            return Ok(());
        }
        let mut metadata = [0; amqp_sql_protocol::amqp091::queue::METADATA_BYTES];
        let length = declaration
            .metadata(&mut metadata)
            .map_err(|_| Errno::BADMSG)?;
        let n = if declaration.stream && !declaration.passive {
            pg::query(
                DECLARE_STREAM,
                &[
                    declaration.name,
                    &self.byte_limit.to_be_bytes(),
                    &self.unacked.to_be_bytes(),
                    &i64::from(self.limits.max_queues).to_be_bytes(),
                    &declaration.max_bytes.unwrap_or(-1).to_be_bytes(),
                    &declaration.max_age_ms.unwrap_or(-1).to_be_bytes(),
                    metadata.get(..length).ok_or(Errno::PROTO)?,
                ],
                self.buffer,
            )
        } else {
            pg::query(
                DECLARE,
                &[
                    declaration.name,
                    &[u8::from(declaration.durable)],
                    &[u8::from(declaration.auto_delete)],
                    &self.byte_limit.to_be_bytes(),
                    &self.unacked.to_be_bytes(),
                    &owner.to_be_bytes(),
                    &client.token().to_be_bytes(),
                    &[u8::from(declaration.exclusive)],
                    &[u8::from(declaration.passive)],
                    &i64::from(self.limits.max_queues).to_be_bytes(),
                    &declaration.max_length.unwrap_or(-1).to_be_bytes(),
                    &declaration.max_bytes.unwrap_or(-1).to_be_bytes(),
                    &(if declaration.reject_dlx {
                        2i64
                    } else {
                        declaration.reject_publish.map_or(-1i64, i64::from)
                    })
                    .to_be_bytes(),
                    &declaration.message_ttl.unwrap_or(-1).to_be_bytes(),
                    &declaration.expires.unwrap_or(-1).to_be_bytes(),
                    &[u8::from(declaration.single_active.unwrap_or(false))],
                    &i64::from(declaration.max_priority.unwrap_or(0)).to_be_bytes(),
                    &i64::from(declaration.delivery_limit.unwrap_or(-2)).to_be_bytes(),
                    &[u8::from(declaration.dead_exchange.is_some())],
                    declaration.dead_exchange.unwrap_or_default(),
                    &[u8::from(declaration.dead_key.is_some())],
                    declaration.dead_key.unwrap_or_default(),
                    &i64::from(declaration.consumer_timeout.unwrap_or(0)).to_be_bytes(),
                    &[u8::from(declaration.quorum)],
                    metadata.get(..length).ok_or(Errno::PROTO)?,
                    &[u8::from(!declaration.management)],
                ],
                self.buffer,
            )
        }
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(Job {
            no_wait: declaration.no_wait,
            ownership: (declaration.exclusive && !declaration.passive)
                .then_some(Ownership::Declare),
            ..Job::new(client, channel)
        });
        Ok(())
    }

    pub fn topology(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        request: topology::Request<'_>,
    ) -> Result<(), Errno> {
        let op: &[u8] = match request.reply {
            [0, 40, 0, 11] => b"declare",
            [0, 40, 0, 21] => b"delete",
            [0, 40, 0, 31] => b"link",
            [0, 40, 0, 51] => b"unlink",
            [0, 50, 0, 21] => b"bind",
            [0, 50, 0, 51] => b"unbind",
            _ => return Err(Errno::PROTO),
        };
        let mut sorted = [0; headers::MAX_ARGUMENTS];
        let (arguments, metadata) = if op == b"declare" {
            let n = headers::exchange_metadata(request.metadata, &mut sorted)
                .map_err(|_| Errno::BADMSG)?;
            (request.arguments, sorted.get(..n).ok_or(Errno::PROTO)?)
        } else {
            let length =
                headers::canonical(request.arguments, &mut sorted).map_err(|_| Errno::BADMSG)?;
            (sorted.get(..length).ok_or(Errno::PROTO)?, b"".as_slice())
        };
        let n = pg::query(
            TOPOLOGY,
            &[
                op,
                request.exchange,
                request.kind,
                request.queue,
                request.key,
                &i64::from(request.flags).to_be_bytes(),
                &i64::from(self.limits.max_exchanges).to_be_bytes(),
                &i64::from(self.limits.max_bindings).to_be_bytes(),
                &owner.to_be_bytes(),
                &job.client.token().to_be_bytes(),
                arguments,
                metadata,
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        job.topology = Some(request.reply);
        job.no_wait = request.no_wait;
        self.job = Some(job);
        Ok(())
    }

    pub fn durable_target(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        link: &Link,
        identity: (&[u8], u32),
    ) -> Result<(), Errno> {
        // Only this query may return a negative attachment status.
        job.target = Some(-1);
        let mut config = [0; 259];
        let settings = link
            .target_settings(&mut config)
            .map_err(|_| Errno::PROTO)?;
        job.ownership = Some(Ownership::Declare);
        let sql = if link.durable_outcomes() {
            job.target = Some(-2);
            "SELECT pg_current_xact_id()::text,* FROM amqp.recover_target($1::text,$2::bigint,$3::bigint,$4::bigint,$5::bytea,$6::bytea,$7::bigint,$8::bytea,$9::bigint)"
        } else {
            "SELECT pg_current_xact_id()::text,amqp.attach_target($1::text,$2::bigint,$3::bigint,$4::bigint,$5::bytea,$6::bytea,$7::bigint,$8::bytea,$9::bigint)"
        };
        let n = pg::query(
            sql,
            &[
                link.node(),
                &owner.to_be_bytes(),
                &job.client.token().to_be_bytes(),
                &i64::from(job.channel).to_be_bytes(),
                identity.0,
                link.link_name(),
                &i64::from(identity.1).to_be_bytes(),
                settings,
                &i64::from(self.limits.max_consumers).to_be_bytes(),
            ],
            self.buffer,
        )
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    pub fn dynamic_target(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        link: &amqp_sql_protocol::amqp10::Link,
    ) -> Result<(), Errno> {
        job.target = Some(0);
        job.ownership = Some(Ownership::Declare);
        let n=pg::query("SELECT pg_current_xact_id()::text,amqp.attach_dynamic($1::text,$2::bigint,$3::bigint,$4::bigint,$5::bigint,$6::bigint,$7::bigint,$8::bigint)",
            &[link.node(),&owner.to_be_bytes(),&job.client.token().to_be_bytes(),&i64::from(job.channel).to_be_bytes(),
              &self.byte_limit.to_be_bytes(),&self.unacked.to_be_bytes(),&i64::from(self.limits.max_queues).to_be_bytes(),&i64::from(link.lifetime()).to_be_bytes()],self.buffer).map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    fn direct_publish(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        job: Job,
        params: &[&[u8]; 10],
    ) -> Result<(), Errno> {
        self.repeated_query(poll, now, PUBLISH, params)?;
        self.job = Some(job);
        Ok(())
    }

    fn repeated_query(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        statement: &'static str,
        params: &[&[u8]],
    ) -> Result<(), Errno> {
        // Identity is sufficient for a cache hit. Separate copies of
        // identical SQL can only cause an extra Parse.
        let reuse = self.parsed.is_some_and(|sql| core::ptr::eq(sql, statement));
        let wire = if reuse {
            pg::repeated_query(statement, params, REBIND_START, self.buffer)
        } else {
            pg::query(statement, params, self.buffer).map(|n| 0..n)
        }
        .map_err(invalid)?;
        self.launch(poll, now, wire.end)?;
        if wire.start != 0 {
            self.offset = wire.start;
            self.retained = Some(wire);
            self.response = Response::Bind;
        }
        // The slot cannot be reused until ReadyForQuery. A database error
        // clears the statement and socket loss forces a new handshake.
        self.parsed = Some(statement);
        Ok(())
    }

    fn reprepare(&mut self, poll: &OwnedFd, wire: core::ops::Range<usize>) -> Result<(), Errno> {
        let statement = self.parsed.ok_or(Errno::PROTO)?;
        let prefix = self.buffer.get_mut(..wire.start).ok_or(Errno::PROTO)?;
        let start = pg::prepend_parse(statement, prefix).map_err(invalid)?;
        self.interest(poll, EventFlags::OUT)?;
        // Keep the original deadline and allow no second retry.
        self.begin(wire.end);
        self.offset = start;
        self.parsed = Some(statement);
        Ok(())
    }

    pub fn link(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        (owner, client, scope): (i64, Handle, u16),
        link: &amqp_sql_protocol::amqp10::Link,
        create: bool,
        message: Option<amqp_sql_protocol::amqp091::Message<'_>>,
    ) -> Result<(), Errno> {
        let mut job = Job::new(client, link.channel());
        let n = if let Some(message) = message {
            if link.is_exchange()
                || message.body.len().saturating_add(message.properties.len()) > self.limits.max_message_size as usize
                || link.target_id() <= 0
            {
                return Err(Errno::INVAL);
            }
            let seq=self.sequence.checked_add(1).ok_or(Errno::OVERFLOW)?;
            job.publish=Some(Publisher{id:self.publisher,seq,..Publisher::default()});
            let keys = amqp_sql_protocol::amqp091::distribution::visible_keys(
                link.node(), message.properties
            ).map_err(|_|Errno::PROTO)?;
            let mut array=[0;pg::KEY_BYTES];
            let names=pg::routing_keys(keys,true,&mut array).map_err(invalid)?;
            let (ttl,priority)=scheduling(message.properties)?;
            if link.durable_outcomes(){job.remember_outcomes(link)?;}
            let params: &[&[u8];13] = &[
                &self.publisher.to_be_bytes(),
                &seq.to_be_bytes(),
                link.node(),
                message.properties,
                message.body,
                names,
                &link.target_id().to_be_bytes(),
                &ttl,
                &link.absolute_expiry().unwrap_or(-1).to_be_bytes(), &priority,
                &owner.to_be_bytes(),&client.token().to_be_bytes(),&i64::from(scope).to_be_bytes()
            ];
            if link.durable_target() {
                if job.len>0 {
                    let mut extended=[job.reply();14];
                    extended.get_mut(..13).ok_or(Errno::PROTO)?.copy_from_slice(params);
                    self.repeated_query(poll,now,RECORD_TARGET_PUBLISH,&extended)?;
                }else {
                    self.repeated_query(poll,now,TARGET_PUBLISH,params)?;
                }
                self.job=Some(job);
                return Ok(());
            }
            return self.direct_publish(poll,now,job,params.first_chunk().ok_or(Errno::INVAL)?);
        } else if create {
            job.target=Some(0);
            pg::query("SELECT amqp.ensure_queue($1::text,$2::bigint,$3::bigint,$4::bigint)",
                &[link.node(),&self.byte_limit.to_be_bytes(),&self.unacked.to_be_bytes(),
                &i64::from(self.limits.max_queues).to_be_bytes()],self.buffer)
        } else {
            job.target=Some(0);
            let sql = if link.is_exchange() {
                "SELECT coalesce((SELECT e.id FROM amqp.exchanges e JOIN amqp.vhosts v ON v.id=e.vhost WHERE v.id=amqp.active_vhost() AND e.name=$1::text AND NOT e.internal),0::bigint)"
            } else if link.node().starts_with(publish::DIRECT_PREFIX){
                "SELECT CASE WHEN EXISTS(SELECT 1 FROM amqp.reply_slots WHERE vhost=amqp.active_vhost() AND address=$1::text AND expires>clock_timestamp()) THEN 1 ELSE 0 END::bigint"
            } else {
                "SELECT coalesce((SELECT q.id FROM amqp.queues q JOIN amqp.vhosts v ON v.id=q.vhost WHERE v.id=amqp.active_vhost() AND q.name=$1::text),0::bigint)"
            };
            pg::query(sql,&[link.node()],self.buffer)
        }.map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    pub fn fetch_letter(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        handle: Handle,
        requested: Option<(Handle, u64, &[u8])>,
    ) -> Result<(), Errno> {
        let mut job = Job {
            letter: Some(0),
            ..Job::new(handle, 0)
        };
        let mut item = [0; 8];
        if let Some((key, until, items)) = requested {
            let (first, rest) = items.split_first_chunk::<8>().ok_or(Errno::PROTO)?;
            item = *first;
            job.waiter = Some((key, until));
            job.name
                .get_mut(..rest.len())
                .ok_or(Errno::PROTO)?
                .copy_from_slice(rest);
            job.len = rest.len();
        }
        let n = pg::query(FETCH_LETTER, &[&item], self.buffer).map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    pub fn commit(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        mut job: Job,
        batch: pg::Batch,
        arena: &[u8],
    ) -> Result<(), Errno> {
        let n = if batch.count() == 0 {
            // Declare and empty discharge still require a confirmed transaction.
            pg::query(
                "SELECT pg_current_xact_id()::text,0::bigint,-2::bigint,0::bigint,0::bigint",
                &[],
                self.buffer,
            )
            .map_err(invalid)?
        } else {
            let n = batch.bytes();
            self.buffer
                .get_mut(..n)
                .ok_or(Errno::INVAL)?
                .copy_from_slice(arena.get(..n).ok_or(Errno::INVAL)?);
            n
        };
        self.launch(poll, now, n)?;
        job.commit = Some(Commit {
            aborted: false,
            returns: 0,
            remaining: batch.count().max(1),
            tags: [0; pg::MAX_BATCH],
        });
        self.job = Some(job);
        Ok(())
    }

    pub fn stage_source_commit(
        &mut self,
        owner: i64,
        registration: Handle,
        offset: i64,
        batch: &mut pg::Batch,
        arena: &mut [u8],
    ) -> Result<(), Errno> {
        let n = pg::query(
            "SELECT pg_current_xact_id()::text,amqp.commit_source($1::bigint,$2::bigint,$3::bigint),-2::bigint,0::bigint,0::bigint",
            &[&owner.to_be_bytes(), &registration.token().to_be_bytes(), &offset.to_be_bytes()],
            self.buffer,
        ).map_err(invalid)?;
        batch
            .append(arena, self.buffer.get(..n).ok_or(Errno::PROTO)?)
            .map_err(|error| match error {
                pg::Error::Capacity => Errno::NOSPC,
                pg::Error::Invalid => Errno::PROTO,
            })
    }

    pub fn stage_settlement(
        &mut self,
        owner: i64,
        s: &Settlement,
        annotations: &[u8],
        ceiling: i64,
        batch: &mut pg::Batch,
        arena: &mut [u8],
    ) -> Result<(), Errno> {
        stage_settlement(&self.limits, owner, s, annotations, ceiling, batch, arena)
    }
}

pub fn stage_settlement(
    limits: &Limits,
    owner: i64,
    s: &Settlement,
    annotations: &[u8],
    ceiling: i64,
    batch: &mut pg::Batch,
    arena: &mut [u8],
) -> Result<(), Errno> {
    let mut scratch = [0u8; 8192];
    let unacked = i64::from(limits.max_unacked_total);
    let n = if let Scope::AbortStream(id, offset) = s.scope {
        pg::query(
            "SELECT pg_current_xact_id()::text,amqp.abort_source($1::bigint,$2::bigint,$3::bigint,$4::bigint,$5::bigint),-1::bigint,0::bigint,$4::bigint",
            &[
                &owner.to_be_bytes(),
                &id.token().to_be_bytes(),
                &s.receiver.to_be_bytes(),
                &s.tag.to_be_bytes(),
                &offset.to_be_bytes(),
            ],
            &mut scratch,
        )
    } else {
        pg::query(
            TX_SETTLE,
            &[
                &owner.to_be_bytes(),
                &s.receiver.to_be_bytes(),
                &s.tag.to_be_bytes(),
                &[u8::from(s.multiple)],
                &[u8::from(s.requeue)],
                &unacked.to_be_bytes(),
                &[u8::from(s.failed)],
                &ceiling.to_be_bytes(),
                &[u8::from(matches!(s.scope, Scope::Exclude(_)))],
                &match s.scope {
                    Scope::Exclude(id) => id.token(),
                    _ => 0,
                }
                .to_be_bytes(),
                annotations,
                &i64::from(limits.max_message_size).to_be_bytes(),
            ],
            &mut scratch,
        )
    }
    .map_err(invalid)?;
    let encoded = scratch.get(..n).ok_or(Errno::INVAL)?;
    if matches!(s.scope, Scope::Deliveries) {
        batch
            .append_delivery(arena, encoded, s.tag, s.multiple, ceiling)
            .map_err(|error| match error {
                pg::Error::Invalid => Errno::ALREADY,
                pg::Error::Capacity => Errno::NOSPC,
            })
    } else {
        // AMQP 1.0 uses receiver-local tags and checks enlistment per delivery.
        batch.append(arena, encoded).map_err(|error| match error {
            pg::Error::Capacity => Errno::NOSPC,
            pg::Error::Invalid => Errno::PROTO,
        })
    }
}

impl Slot<'_> {
    pub fn publish(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        job: Job,
        handle: Handle,
        messages: &Messages<'_>,
    ) -> Result<(), Errno> {
        let (publish, message) = messages.by_handle(handle).ok_or(Errno::INVAL)?;
        let key = publish.key();
        let named = !publish.exchange().is_empty();
        let seq = self.sequence.checked_add(1).ok_or(Errno::OVERFLOW)?;
        let mut array = [0; pg::KEY_BYTES];
        let keys = pg::routing_keys(messages.keys(handle)?, !named, &mut array).map_err(invalid)?;
        let job = Job {
            publish: Some(Publisher {
                lookup: (named || job.stage.is_some()).then_some(handle),
                id: self.publisher,
                seq,
                ..Publisher::default()
            }),
            ..job
        };
        let n = if named
            && job.stage.is_some()
            && let Some((owner, scope)) = job.target_guard
        {
            pg::query(
                TARGET_LOOKUP,
                &[
                    publish.exchange(),
                    keys,
                    &i64::from(self.limits.max_bindings).to_be_bytes(),
                    &0i64.to_be_bytes(),
                    &owner.to_be_bytes(),
                    &job.client.token().to_be_bytes(),
                    &i64::from(scope).to_be_bytes(),
                    &publish.exchange_id.ok_or(Errno::PROTO)?.to_be_bytes(),
                ],
                self.buffer,
            )
        } else if named {
            pg::query(
                LOOKUP,
                &[
                    publish.exchange(),
                    keys,
                    &i64::from(self.limits.max_bindings).to_be_bytes(),
                    &0i64.to_be_bytes(),
                ],
                self.buffer,
            )
        } else if let Some((owner, scope)) = job.target_guard {
            pg::query(
                TX_TARGET,
                &[
                    keys,
                    &publish.exchange_id.ok_or(Errno::PROTO)?.to_be_bytes(),
                    &owner.to_be_bytes(),
                    &job.client.token().to_be_bytes(),
                    &i64::from(scope).to_be_bytes(),
                ],
                self.buffer,
            )
        } else if job.stage.is_some() {
            pg::query(
                TX_DEFAULT,
                &[keys, &publish.exchange_id.unwrap_or(0).to_be_bytes()],
                self.buffer,
            )
        } else {
            let (ttl, priority) = scheduling(message.properties)?;
            return self.direct_publish(
                poll,
                now,
                job,
                &[
                    &self.publisher.to_be_bytes(),
                    &seq.to_be_bytes(),
                    key,
                    message.properties,
                    message.body,
                    keys,
                    &0i64.to_be_bytes(),
                    &ttl,
                    &publish.absolute_expiry.unwrap_or(-1).to_be_bytes(),
                    &priority,
                ],
            );
        }
        .map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    fn stage_publish(
        &mut self,
        messages: &mut Messages<'_>,
        handle: Handle,
    ) -> Result<bool, Errno> {
        let job = self.job.as_mut().ok_or(Errno::PROTO)?;
        let (id, batch) = job.stage.as_mut().ok_or(Errno::PROTO)?;
        let p = job.publish.as_mut().ok_or(Errno::PROTO)?;
        let (publish, message) = messages.by_handle(handle).ok_or(Errno::PROTO)?;
        let mut array = [0; pg::KEY_BYTES];
        let keys = pg::routing_keys(messages.keys(handle)?, true, &mut array).map_err(invalid)?;
        let (ttl, priority) = scheduling(message.properties)?;
        let empty = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 20];
        let versions = if p.versions == 0 {
            &empty[..]
        } else {
            self.versions.get(..p.versions).ok_or(Errno::PROTO)?
        };
        let params: [&[u8]; 12] = [
            self.targets.get(..p.targets).ok_or(Errno::PROTO)?,
            versions,
            publish.exchange(),
            publish.key(),
            message.properties,
            message.body,
            &ttl,
            &priority,
            keys,
            &publish.absolute_expiry.unwrap_or(-1).to_be_bytes(),
            &[u8::from(job.basic_tx)],
            &[u8::from(job.basic_tx && publish.mandatory)],
        ];
        let n = if let Some((owner, scope)) = job.target_guard {
            if p.generation == 0 {
                return Err(Errno::PROTO);
            }
            let mut guarded = [b"".as_slice(); 18];
            let (base, guard) = guarded.split_at_mut(params.len());
            base.copy_from_slice(&params);
            let owner = owner.to_be_bytes();
            let client = job.client.token().to_be_bytes();
            let scope = i64::from(scope).to_be_bytes();
            // Negative lease keys distinguish exchanges from queues with the same id.
            let id = publish.exchange_id.ok_or(Errno::PROTO)?;
            let target = if publish.exchange().is_empty() {
                id
            } else {
                id.checked_neg().ok_or(Errno::PROTO)?
            }
            .to_be_bytes();
            let generation = p.generation.to_be_bytes();
            guard.copy_from_slice(&[
                &owner,
                &client,
                &scope,
                &target,
                &generation,
                &[0; OUTCOME_PARAM],
            ]);
            if job.outcome_command.is_none() {
                pg::query(
                    TX_TARGET_PUBLISH,
                    guarded.get(..17).ok_or(Errno::PROTO)?,
                    self.buffer,
                )
            } else {
                pg::query(TX_OUTCOMES, &guarded, self.buffer)
            }
        } else {
            pg::query(TX_PUBLISH, &params, self.buffer)
        }
        .map_err(invalid)?;
        p.route.get_or_insert(if p.targets > 20 {
            Route::Accepted
        } else {
            Route::Unroutable
        });
        if batch
            .append(
                messages.arena(*id)?,
                self.buffer.get(..n).ok_or(Errno::PROTO)?,
            )
            .is_err()
        {
            job.error = Some(506);
        }
        Ok(true)
    }
    fn append_named(
        &mut self,
        poll: &OwnedFd,
        messages: &mut Messages<'_>,
        initial: bool,
    ) -> Result<bool, Errno> {
        let job = self.job.as_mut().ok_or(Errno::PROTO)?;
        let p = job.publish.as_mut().ok_or(Errno::PROTO)?;
        let handle = p.lookup.ok_or(Errno::PROTO)?;
        if job.error.is_some() {
            return Ok(true);
        }
        let Some((publish, message)) = messages.by_handle(handle) else {
            job.error = Some(506);
            return Ok(true);
        };
        let n = if p.next != 0 || (initial && !publish.exchange().is_empty()) {
            let mut array = [0; pg::KEY_BYTES];
            let keys =
                pg::routing_keys(messages.keys(handle)?, false, &mut array).map_err(invalid)?;
            pg::query(
                LOOKUP,
                &[
                    publish.exchange(),
                    keys,
                    &i64::from(self.limits.max_bindings).to_be_bytes(),
                    &p.next.to_be_bytes(),
                ],
                self.buffer,
            )
        } else if job.stage.is_some() {
            return self.stage_publish(messages, handle);
        } else if let Some(item) = job.letter {
            p.lookup = None;
            let (_, priority) = scheduling(message.properties)?;
            let capacity = i64::from(self.limits.max_message_size).to_be_bytes();
            if publish.exchange().is_empty() {
                let mut array = [0; pg::KEY_BYTES];
                let keys =
                    pg::routing_keys(messages.keys(handle)?, true, &mut array).map_err(invalid)?;
                pg::query(
                    FORWARD_DEFAULT,
                    &[
                        &item.to_be_bytes(),
                        keys,
                        message.properties,
                        &priority,
                        &capacity,
                    ],
                    self.buffer,
                )
            } else {
                pg::query(
                    FORWARD_NAMED,
                    &[
                        &item.to_be_bytes(),
                        self.targets.get(..p.targets).ok_or(Errno::PROTO)?,
                        self.versions.get(..p.versions).ok_or(Errno::PROTO)?,
                        message.properties,
                        &priority,
                        &capacity,
                    ],
                    self.buffer,
                )
            }
        } else {
            p.lookup = None;
            let (ttl, priority) = scheduling(message.properties)?;
            let params: [&[u8]; 11] = [
                &p.id.to_be_bytes(),
                &p.seq.to_be_bytes(),
                self.targets.get(..p.targets).ok_or(Errno::PROTO)?,
                self.versions.get(..p.versions).ok_or(Errno::PROTO)?,
                publish.exchange(),
                publish.key(),
                message.properties,
                message.body,
                &ttl,
                &publish.absolute_expiry.unwrap_or(-1).to_be_bytes(),
                &priority,
            ];
            named_query(
                &params,
                job.target_guard,
                job.client,
                publish.exchange_id,
                job.name.get(..job.len).ok_or(Errno::PROTO)?,
                self.buffer,
            )
        }
        .map_err(invalid)?;
        // All database round trips share the original absolute deadline.
        self.interest(poll, EventFlags::OUT)?;
        self.begin(n);
        Ok(false)
    }

    pub fn delivery(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        job: Job,
        queue: &[u8],
        held: &[[u8; 8]],
    ) -> Result<(), Errno> {
        if let Some(s) = job.settlement.as_ref()
            && s.scope == Scope::NegativeAck
        {
            let n=pg::query(
                "WITH outcome AS MATERIALIZED (
                    SELECT * FROM amqp.finish_and_reserve($1::bigint,$2::bigint,$3::bigint,
                        $7::boolean,$8::boolean,$4::bigint,$9::boolean,$10::bigint)
                ), resumed AS (
                    UPDATE amqp.subscriptions s SET ready_until=clock_timestamp()+interval '2 seconds'
                    FROM outcome o WHERE o.settled>0 AND o.oldest IS NULL
                    AND s.owner_id=$1::bigint AND s.client=$5::bigint AND s.channel=$6::bigint
                    AND s.expires>statement_timestamp() AND s.ready_until<=statement_timestamp()
                ) SELECT pg_current_xact_id()::text,settled,coalesce(oldest,-1::bigint),
                    coalesce(due_tag,0::bigint),items FROM outcome",
                &[&owner.to_be_bytes(),&s.receiver.to_be_bytes(),&s.tag.to_be_bytes(),&self.unacked.to_be_bytes(),
                  &job.client.token().to_be_bytes(),&i64::from(job.channel).to_be_bytes(),
                  &[u8::from(s.multiple)],&[u8::from(s.requeue)],&[u8::from(s.failed)],
                  &i64::try_from(pg::MAX_BATCH).map_err(|_|Errno::OVERFLOW)?.to_be_bytes()],self.buffer).map_err(invalid)?;
            self.launch(poll, now, n)?;
            self.job = Some(job);
            return Ok(());
        }
        if held.is_empty() {
            return self.consumer(poll, now, owner, job, queue);
        }
        let receiver = job.settlement.as_ref().ok_or(Errno::INVAL)?.receiver;
        let mut array = [0; 20 + 12 * pg::MAX_BATCH];
        let size = pg::Batch::held_array(held, &mut array).map_err(invalid)?;
        let n=pg::query(
            "SELECT pg_current_xact_id()::text,settled,coalesce(oldest,-1::bigint),coalesce(due_tag,0::bigint)
             FROM amqp.finish_deliveries($1::bigint,$2::bigint,0,true,true,$3::bigint,false,$4::bigint[])",
            &[&owner.to_be_bytes(),&receiver.to_be_bytes(),&self.unacked.to_be_bytes(),array.get(..size).ok_or(Errno::INVAL)?],self.buffer).map_err(invalid)?;
        self.launch(poll, now, n)?;
        self.job = Some(job);
        Ok(())
    }

    pub fn consumer(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        job: Job,
        queue: &[u8],
    ) -> Result<(), Errno> {
        self.consumer_with_annotations(poll, now, owner, job, queue, &[])
    }

    pub fn consumer_with_annotations(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        mut job: Job,
        queue: &[u8],
        annotations: &[u8],
    ) -> Result<(), Errno> {
        if let Some(p) = &mut job.pull {
            let capacity = i64::from(self.limits.max_message_size);
            if p.replay.is_some() {
                let (id, _) = job.push.ok_or(Errno::PROTO)?;
                self.repeated_query(
                    poll,
                    now,
                    REPLAY,
                    &[
                        &owner.to_be_bytes(),
                        &id.token().to_be_bytes(),
                        &p.receiver.to_be_bytes(),
                        &p.tag.to_be_bytes(),
                        &p.offset.unwrap_or(-1).to_be_bytes(),
                        &capacity.to_be_bytes(),
                    ],
                )?;
                self.job = Some(job);
                return Ok(());
            }
            p.deadline = now;
            if queue == publish::DIRECT
                && let Some((id, _)) = job.push
                && p.auto
            {
                self.repeated_query(
                    poll,
                    now,
                    TAKE_REPLY,
                    &[
                        &owner.to_be_bytes(),
                        &id.token().to_be_bytes(),
                        &if job.credit == PushCredit::Probe {
                            0
                        } else {
                            capacity
                        }
                        .to_be_bytes(),
                        &i64::from(p.header_limit).to_be_bytes(),
                        &p.receiver.to_be_bytes(),
                    ],
                )
            } else {
                self.repeated_query(
                    poll,
                    now,
                    GET,
                    &[
                        queue,
                        &owner.to_be_bytes(),
                        &p.receiver.to_be_bytes(),
                        &p.tag.to_be_bytes(),
                        &[u8::from(p.auto)],
                        &capacity.to_be_bytes(),
                        &i64::from(p.header_limit).to_be_bytes(),
                        &i64::try_from(now)
                            .map_err(|_| Errno::OVERFLOW)?
                            .to_be_bytes(),
                        &[u8::from(job.push.is_some())],
                        &job.push.map_or(0, |(id, _)| id.token()).to_be_bytes(),
                        &[u8::from(job.credit == PushCredit::Probe)],
                        &job.client.token().to_be_bytes(),
                        &i64::from(self.limits.consumer_timeout_ms).to_be_bytes(),
                        &(p.selection as i16).to_be_bytes(),
                        &[u8::from(job.credit == PushCredit::Last)],
                        &[u8::from(p.check_activity)],
                    ],
                )
            }
        } else {
            self.submit_settlement(poll, now, owner, &job, annotations)
        }?;
        self.job = Some(job);
        Ok(())
    }

    fn submit_settlement(
        &mut self,
        poll: &OwnedFd,
        now: u64,
        owner: i64,
        job: &Job,
        annotations: &[u8],
    ) -> Result<(), Errno> {
        let s = job.settlement.as_ref().ok_or(Errno::INVAL)?;
        if s.scope == Scope::Checkpoint {
            self.repeated_query(poll,now,
                "SELECT pg_current_xact_id()::text,amqp.checkpoint_target($1::bigint,$2::bigint,$3::bigint,$4::bytea),-1::bigint,0::bigint",
                &[&owner.to_be_bytes(),&job.client.token().to_be_bytes(),&i64::from(job.channel).to_be_bytes(),annotations])
        } else if let Scope::Target { forget } = s.scope {
            self.repeated_query(poll,now,
                    "SELECT pg_current_xact_id()::text,amqp.release_target($1::bigint,$2::bigint,$3::bigint,$4::boolean),-1::bigint,0::bigint",
                    &[&owner.to_be_bytes(),&job.client.token().to_be_bytes(),&i64::from(job.channel).to_be_bytes(),&[u8::from(forget)]])
        } else {
            self.repeated_query(
                poll,
                now,
                SETTLE,
                &[
                    &owner.to_be_bytes(),
                    &s.receiver.to_be_bytes(),
                    &s.tag.to_be_bytes(),
                    &[u8::from(s.multiple)],
                    &[u8::from(s.requeue)],
                    &self.unacked.to_be_bytes(),
                    &[u8::from(matches!(
                        s.scope,
                        Scope::Channel | Scope::ChannelTimeout | Scope::Connection | Scope::Forget
                    ))],
                    &job.client.token().to_be_bytes(),
                    &i64::from(job.channel).to_be_bytes(),
                    &i64::from(self.limits.max_consumers).to_be_bytes(),
                    &i64::from(
                        self.limits
                            .max_queues
                            .max(self.limits.max_links_per_session),
                    )
                    .to_be_bytes(),
                    &[u8::from(s.scope == Scope::Deliveries)],
                    &[u8::from(s.failed)],
                    &[u8::from(matches!(s.scope, Scope::ConsumerTimeout(_)))],
                    &match s.scope {
                        Scope::ConsumerTimeout(id) | Scope::Exclude(id) => id.token(),
                        _ => 0,
                    }
                    .to_be_bytes(),
                    &[u8::from(matches!(s.scope, Scope::Exclude(_)))],
                    annotations,
                    &i64::from(self.limits.max_message_size).to_be_bytes(),
                    &[u8::from(s.scope == Scope::Forget)],
                ],
            )
        }
    }

    pub fn resolve(&mut self, poll: &OwnedFd, now: u64, job: &mut Job) -> bool {
        if job.resolving
            || job.xid_len == 0
            || job.commit.as_ref().is_some_and(|c| c.remaining != 0)
        {
            return false;
        }
        let Some(xid) = job.xid.get(..job.xid_len) else {
            return false;
        };
        let Ok(n) = pg::query(STATUS, &[xid], self.buffer) else {
            return false;
        };
        if self.launch(poll, now, n).is_err() {
            return false;
        }
        job.resolving = true;
        true
    }

    pub fn disconnect(&mut self, poll: &OwnedFd, now: u64) {
        self.drop_after_reply = false;
        self.backoff(now);
        if let Some(fd) = self.fd.take()
            && epoll::delete(poll, &fd).is_err()
        {
            drop(fd);
        }
    }

    fn resume_routes(&mut self, messages: &Messages<'_>) -> Result<bool, Errno> {
        // Leave CommandComplete unread while matching a large snapshot.
        // Level-triggered epoll schedules another bounded slice of work.
        if let Some(job) = self.job.as_mut()
            && let Some(n) = job.publish.as_ref().and_then(|p| p.row_size)
        {
            let body = self
                .buffer
                .get(5..)
                .and_then(|s| s.get(..n))
                .ok_or(Errno::PROTO)?;
            job.routes(
                body,
                messages,
                self.targets,
                self.versions,
                &mut self.headers,
                self.limits.max_bindings,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    fn maintenance_response(&mut self, n: usize) -> Result<bool, Errno> {
        let packet = self.buffer.get(..n).ok_or(Errno::PROTO)?;
        let (task, cursor) = self.maintenance.as_mut().ok_or(Errno::PROTO)?;
        match self.response.accept(packet).map_err(invalid)? {
            Event::Row(body) if *task == Maintenance::Observe => {
                if self.sample.is_some() {
                    return Err(Errno::PROTO);
                }
                self.sample = Some(
                    pg::storage_sample(body, self.limits.max_queues, self.limits.max_consumers)
                        .map_err(invalid)?,
                );
                *cursor = 0;
            }
            Event::Row(body) => {
                let [value] = pg::fields(body).map_err(invalid)?;
                let n = integer(value)?;
                if *task == Maintenance::Grants && (*cursor != -1 || n < 0) {
                    return Err(Errno::PROTO);
                }
                *cursor = n;
            }
            Event::Committed => return Ok(true),
            Event::Aborted => {
                *cursor = -1;
                return Ok(true);
            }
            Event::More => {}
        }
        Ok(false)
    }

    fn zero_prefix(&mut self, n: usize) {
        if let Some(buf) = self.buffer.get_mut(..n) {
            zeroize::Zeroize::zeroize(buf);
        }
    }

    pub fn advance(&mut self, poll: &OwnedFd, messages: &mut Messages<'_>) -> Result<bool, Errno> {
        if self.resume_routes(messages)? {
            return Ok(false);
        }
        let was_writing = self.writing;
        let size = self.transfer()?;
        if was_writing && !self.writing {
            self.interest(poll, EventFlags::IN)?;
        }
        let Some(n) = size else { return Ok(false) };
        if self.phase != Phase::Ready {
            self.handshake(n)?;
            if self.writing {
                self.interest(poll, EventFlags::OUT)?;
            }
            return Ok(false);
        }
        let packet = self.buffer.get(..n).ok_or(Errno::PROTO)?;
        if sqlstate(packet) == Some(b"25006") {
            return Err(Errno::ROFS);
        }
        if self.maintenance.is_some() {
            return self.maintenance_response(n);
        }
        let job = self.job.as_mut().ok_or(Errno::PROTO)?;
        // Preserve only a failed Bind. After BindComplete even an identical
        // SQLSTATE can come from application code or a deferred trigger.
        if self.retained.is_some() && !retain_bind(self.response, packet) {
            self.retained = None;
        }
        job.server_error(packet);
        let lookup = job.publish.as_ref().is_some_and(|p| p.lookup.is_some());
        let event = if !job.resolving
            && let Some(commit) = &job.commit
        {
            self.response.accept_batch(packet, commit.remaining)
        } else {
            self.response.accept(packet)
        };
        match event.map_err(invalid)? {
            Event::Row(body) if lookup => {
                job.routes(
                    body,
                    messages,
                    self.targets,
                    self.versions,
                    &mut self.headers,
                    self.limits.max_bindings,
                )?;
            }
            Event::Committed if lookup => return self.append_named(poll, messages, false),
            Event::Row(body) if job.letter == Some(0) => job.load_letter(body, messages)?,
            Event::Committed if job.letter.is_some() && job.publish.is_none() => {
                if job.letter == Some(0) || job.error.is_some() {
                    return Ok(true);
                }
                job.publish = Some(Publisher {
                    lookup: Some(job.client),
                    ..Publisher::default()
                });
                return self.append_named(poll, messages, true);
            }
            Event::Row(body) if job.quota.is_some() || job.letter.is_some() => {
                if job.quota.is_some() && job.ready != 2 {
                    return Err(Errno::PROTO);
                }
                let [value] = pg::fields(body).map_err(invalid)?;
                job.ready = match integer(value)? {
                    0 => 0,
                    1 => 1,
                    _ => return Err(Errno::PROTO),
                };
            }
            Event::Row(body) => {
                if let Some(account) = job.account.as_mut() {
                    let loaded = account.load(body, &mut self.permissions);
                    self.zero_prefix(n);
                    loaded?;
                } else {
                    job.row(body, messages)?;
                }
            }
            Event::Committed => {
                if job.letter.is_none()
                    && !job.resolving
                    && let Some(publish) = &job.publish
                {
                    self.publisher = publish.id;
                    self.sequence = publish.seq;
                }
                return Ok(true);
            }
            Event::Aborted => return self.handle_aborted(poll),
            Event::More => {}
        }
        Ok(false)
    }

    fn handle_aborted(&mut self, poll: &OwnedFd) -> Result<bool, Errno> {
        let job = self.job.as_mut().ok_or(Errno::PROTO)?;
        if let Some(wire) = self.retained.take() {
            job.error = None;
            self.reprepare(poll, wire)?;
            return Ok(false);
        }
        self.parsed = None;
        if !job.resolving {
            job.mark_aborted();
        }
        job.error = Some(job.error.unwrap_or(506));
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn p13_reprepare_only_on_stale_bind() {
        for error in [b"E\0\0\0\x0cC26000\0\0", b"E\0\0\0\x0cC0A000\0\0"] {
            assert!(retain_bind(Response::Bind, error));
            for state in [
                Response::Parse,
                Response::Rows,
                Response::Complete,
                Response::Failed,
            ] {
                assert!(!retain_bind(state, error));
            }
        }
        assert!(!retain_bind(Response::Bind, b"E\0\0\0\x0cM26000\0\0"));
        assert!(!retain_bind(Response::Bind, b"2\0\0\0\x04"));
        assert!(retain_bind(Response::Bind, b"N\0\0\0\x05\0"));
        assert!(!retain_bind(Response::Bind, &[b'N'; REBIND_START + 1]));
        assert!(PUBLISH.len() + 9 <= REBIND_START);
        assert!(TARGET_PUBLISH.len() + 9 <= REBIND_START);
        assert!(RECORD_TARGET_PUBLISH.len() + 9 <= REBIND_START);
    }

    #[test]
    fn d6_monotonic_deadline_bounds() {
        let issued = 1_000_000_000;
        assert_eq!(delivery_deadline(issued, 1), Ok(issued + 1_000_000));
        assert_eq!(
            delivery_deadline(issued, i64::from(u32::MAX)),
            Ok(issued + u64::from(u32::MAX) * 1_000_000)
        );
        for ms in [-1, 0, i64::from(u32::MAX) + 1] {
            assert_eq!(delivery_deadline(issued, ms), Err(Errno::PROTO));
        }
        assert_eq!(delivery_deadline(u64::MAX, 1), Err(Errno::OVERFLOW));
    }
}

#[cfg(test)]
mod account_tests {
    use super::*;
    #[test]
    fn password_lookup_rejects_duplicate_rows() -> Result<(), Errno> {
        let mut account = Account::default();
        let data = include_bytes!("../../../fuzz/corpus/credentials/row");
        let mut policy = amqp_sql_core::permissions::Permissions::FULL;
        account.load(data, &mut policy)?;
        assert!(account.loaded);
        assert_eq!(account.id, 1);
        assert_eq!(account.load(data, &mut policy), Err(Errno::PROTO));
        Ok(())
    }

    #[test]
    fn sqlstate_matches_only_code_field() {
        // Message field ending in "CAQ404\0" must not be misclassified as SQLSTATE AQ404.
        let spoofed = b"E\0\0\0\x1cMfooCAQ404\0C42000\0\0";
        assert_eq!(sqlstate(spoofed), Some(&b"42000"[..]));
        let mut job = Job::new(Handle::from_token(0), 1);
        job.server_error(spoofed);
        assert_eq!(job.error, Some(506));

        let real = b"E\0\0\0\x14CAQ404\0Mmissing\0\0";
        assert_eq!(sqlstate(real), Some(&b"AQ404"[..]));
        job.server_error(real);
        assert_eq!(job.error, Some(404));

        let ro = b"E\0\0\0\x0cC25006\0\0";
        assert_eq!(sqlstate(ro), Some(&b"25006"[..]));
    }
}
