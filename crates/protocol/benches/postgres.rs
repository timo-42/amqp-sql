//! Queue metadata and database I/O codec budgets.
#![allow(
    clippy::disallowed_macros,
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::{
    amqp091::queue,
    postgres::{self as pg, Response},
};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::ordinary(6)]
#[bench::maximum(255)]
fn declare(size: u8) -> Option<usize> {
    let mut request = [0; 267];
    request[..7].copy_from_slice(&[0, 50, 0, 10, 0, 0, size]);
    let n = usize::from(size);
    request[7..7 + n].fill(b'x');
    request[7 + n] = 4;
    let d = queue::decode(black_box(&request[..12 + n])).ok()?;
    let mut out = [0; 4096];
    let len = pg::query("SELECT $1::text", &[d.name], black_box(&mut out)).ok()?;
    let result = queue::declare_ok(1, d.name, 0, black_box(&mut out)).ok()?;
    Some(len + result)
}

#[library_benchmark]
#[bench::delivery(16, 3072)]
#[bench::settlement(18, 3072)]
#[bench::fallback(18, 4096)]
fn repeated_delivery(count: usize, space: usize) -> Result<usize, pg::Error> {
    let mut out = [0; 4096];
    let value = 42_i64.to_be_bytes();
    let params = [&value[..]; 18];
    let bytes = pg::repeated_query(
        "SELECT $1::bigint",
        black_box(&params[..count]),
        space,
        black_box(&mut out),
    )?;
    Ok(bytes.len())
}

#[library_benchmark]
#[bench::first_small(3, false)]
#[bench::first_large(4096, false)]
#[bench::small(3, true)]
#[bench::large(4096, true)]
fn rebind(size: usize, reuse: bool) -> Result<usize, pg::Error> {
    let mut out = [0; 4352];
    let body = [1; 4096];
    let id = 42_i64.to_be_bytes();
    let params: &[&[u8]] = &[
        &id,
        &id,
        b"jobs",
        b"xx",
        &body[..size],
        b"keys",
        &id,
        &id,
        &id,
        &id,
    ];
    if reuse {
        pg::rebind(black_box(params), black_box(&mut out))
    } else {
        pg::query(
            "SELECT $1::bigint,$2::bigint,$3::bytea,$4::bytea,$5::bytea,$6::bytea,$7::bigint,$8::bigint,$9::bigint,$10::bigint",
            black_box(params),
            black_box(&mut out),
        )
    }
}

#[library_benchmark]
#[bench::commit(false)]
#[bench::abort(true)]
fn sync(abort: bool) -> Result<Response, pg::Error> {
    let mut response = Response::Parse;
    let packets: &[&[u8]] = &[
        b"1\0\0\0\x04",
        b"2\0\0\0\x04",
        b"D\0\0\0\x06\0\0",
        b"C\0\0\0\x0dSELECT 1\0",
    ];
    for packet in packets {
        black_box(response.accept(black_box(packet))?);
    }
    if abort {
        black_box(response.accept(black_box(b"E\0\0\0\x05\0"))?);
    }
    black_box(response.accept(black_box(b"Z\0\0\0\x05I"))?);
    Ok(response)
}
#[library_benchmark]
#[bench::ordinary(8)]
#[bench::maximum(255)]
fn bind(size: u8) -> Option<usize> {
    let mut method = [0; 526];
    method[..10].copy_from_slice(&[0, 50, 0, 20, 0, 0, 1, b'q', 1, b'e']);
    method[10] = size;
    let request =
        amqp_sql_protocol::amqp091::topology::decode(black_box(&method[..16 + usize::from(size)]))
            .ok()?;
    black_box(Some(request.key.len()))
}

#[library_benchmark]
#[bench::one(1)]
#[bench::batch(8)]
#[bench::many(256)]
fn targets(count: usize) -> Option<usize> {
    let mut rows = [0; 2560];
    for (i, row) in rows.chunks_exact_mut(10).enumerate().take(count) {
        row[..8].copy_from_slice(&i64::try_from(i + 1).ok()?.to_be_bytes());
    }
    let mut out = [0; 4096];
    let mut state = pg::Targets::default();
    for _ in 0..32 {
        if let Some(n) = state
            .step(
                black_box(&rows[..count * 10]),
                256,
                black_box(&mut out),
                |_| true,
            )
            .ok()?
        {
            return black_box(Some(n));
        }
    }
    None
}

#[library_benchmark]
#[bench::purge(30, 8)]
#[bench::delete(40, 255)]
fn clear(method: u8, size: u8) -> Option<usize> {
    let mut request = [0; 263];
    request[..7].copy_from_slice(&[0, 50, 0, method, 0, 0, size]);
    let n = usize::from(size);
    request[7..7 + n].fill(b'x');
    let parsed = queue::clear(black_box(&request[..8 + n])).ok()?;
    queue::cleared(1, parsed.delete, black_box(123), black_box(&mut [0; 16])).ok()
}

#[library_benchmark]
fn graph_cycle() -> Option<usize> {
    let mut graph = pg::Graph::default();
    let mut fifo = [0; 20 + 24 * 16];
    let mut out = [0; 20 + 12 * 16];
    let mut row = [0; 20];
    for id in 1i64..=16 {
        row[..8].copy_from_slice(&(-(id % 16 + 1)).to_be_bytes());
        row[8..].copy_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0]);
        if let pg::Progress::Done { queues, .. } = graph
            .step((id, 1), black_box(&row), 32, &mut out, &mut fifo, |_| true)
            .ok()?
        {
            return Some(queues);
        }
    }
    None
}

#[library_benchmark]
fn queue_limits() -> Option<(i64, i64, bool)> {
    let request=b"\x002\x00\n\x00\x00\x01q\x02\x00\x00\x00L\x0cx-max-lengthI\x00\x00\x00\x08\x12x-max-length-bytesL\x00\x00\x00\x00\x00\x10\x00\x00\nx-overflowS\x00\x00\x00\x0ereject-publish";
    let d = queue::decode(black_box(request)).ok()?;
    Some((d.max_length?, d.max_bytes?, d.reject_publish?))
}

#[library_benchmark]
fn queue_expiry() -> Option<i64> {
    let request = b"\0\x32\0\x0a\0\0\x01q\x02\0\0\0\x0f\x09x-expiresI\0\0\0\x01";
    queue::decode(black_box(request)).ok()?.expires
}

#[library_benchmark]
fn single_active() -> Option<bool> {
    let request = b"\0\x32\0\x0a\0\0\x01q\x02\0\0\0\x1b\x18x-single-active-consumert\x01";
    queue::decode(black_box(request)).ok()?.single_active
}

#[library_benchmark]
fn alternate_chain() -> Option<usize> {
    let mut graph = pg::Graph::default();
    let mut fifo = [0; 20 + 24 * 16];
    let mut out = [0; 20];
    for id in 1i64..=16 {
        graph.alternate(black_box(id % 16 + 1)).ok()?;
        if let pg::Progress::Done { versions, .. } = graph
            .step((id, 1), &[], 0, &mut out, &mut fifo, |_| false)
            .ok()?
        {
            return Some(versions);
        }
    }
    None
}

#[library_benchmark]
fn stream_queue() -> Option<i64> {
    queue::decode(black_box(include_bytes!(
        "../../../fuzz/corpus/postgres/stream"
    )))
    .ok()?
    .max_age_ms
}

#[library_benchmark]
fn quorum_queue() -> Option<bool> {
    let request = b"\0\x32\0\x0a\0\0\x01q\x02\0\0\0\x18\x0cx-queue-typeS\0\0\0\x06quorum";
    Some(queue::decode(black_box(request)).ok()?.quorum)
}

#[library_benchmark]
fn ranked_queue() -> Option<(u8, u8)> {
    let request = b"\0\x32\0\x0a\0\0\x01q\x02\0\0\0\x14\x0ex-max-priorityI\0\0\0\x05";
    let level = queue::decode(black_box(request)).ok()?.max_priority?;
    let (_, priority) =
        amqp_sql_protocol::amqp091::publish::scheduling(black_box(b"\x19\0\x02\x09\x041000"))
            .ok()?;
    Some((level, priority))
}

#[library_benchmark]
#[bench::queries(false)]
#[bench::acknowledgements(true)]
fn transaction(settle: bool) -> Option<usize> {
    let mut batch = pg::Batch::default();
    let mut out = [0; 4096];
    let mut query = [0; 128];
    let n = pg::query("SELECT $1::bytea", &[black_box(b"abc")], &mut query).ok()?;
    for index in 0..pg::MAX_BATCH {
        if settle {
            batch
                .append_delivery(
                    black_box(&mut out),
                    query.get(..n)?,
                    i64::try_from(index).ok()? + 1,
                    false,
                    i64::MAX,
                )
                .ok()?;
        } else {
            batch.append(black_box(&mut out), query.get(..n)?).ok()?;
        }
    }
    Some(batch.bytes())
}

#[library_benchmark]
fn recovery_array() -> Option<usize> {
    let held = [1i64.to_be_bytes(); pg::MAX_BATCH];
    let mut out = [0; 20 + 12 * pg::MAX_BATCH];
    pg::Batch::held_array(black_box(&held), black_box(&mut out)).ok()
}

#[library_benchmark]
fn replace_outcomes() -> Result<usize, pg::Error> {
    let mut batch = pg::Batch::default();
    let mut out = [0; 16384];
    let mut query = [0; 512];
    let mut params = [b"".as_slice(); 18];
    params[17] = &[0; 274];
    let n = pg::query("SELECT $18::bytea", &params, &mut query)?;
    for _ in 0..pg::MAX_BATCH {
        batch.append(&mut out, &query[..n])?;
    }
    batch.replace_last::<18>(black_box(&mut out), pg::MAX_BATCH - 1, black_box(&[1; 274]))?;
    Ok(black_box(batch.bytes()))
}

#[library_benchmark]
fn transaction_return() -> Option<usize> {
    let mut batch = pg::Batch::default();
    let mut out = [0; 4096];
    let mut query = [0; 128];
    let n = pg::query("SELECT $1::bytea", &[black_box(b"abc")], &mut query).ok()?;
    for _ in 0..pg::MAX_BATCH {
        batch.append(&mut out, query.get(..n)?).ok()?;
    }
    let [body] = batch
        .parameters::<1>(black_box(&out), pg::MAX_BATCH - 1)
        .ok()?;
    Some(body.len())
}

#[library_benchmark]
fn declaration_name() -> Option<usize> {
    let name = amqp_sql_protocol::amqp091::topology::declared_name(
        black_box(b"events\r\n.eu"),
        &mut [0; 255],
    )
    .ok()?
    .len();
    Some(name)
}

#[library_benchmark]
fn exchange_extensions() -> Option<usize> {
    use amqp_sql_protocol::amqp091::{headers, topology};
    let d = topology::decode(black_box(include_bytes!(
        "../../../fuzz/corpus/postgres/exchange"
    )))
    .ok()?;
    headers::exchange_metadata(d.metadata, black_box(&mut [0; headers::MAX_ARGUMENTS])).ok()
}

#[library_benchmark]
fn queue_metadata() -> Option<usize> {
    metadata_roundtrip(include_bytes!(
        "../../../fuzz/corpus/postgres/queue-metadata"
    ))
}

#[library_benchmark]
fn queue_array() -> Option<usize> {
    metadata_roundtrip(include_bytes!("../../../fuzz/corpus/postgres/queue-array"))
}

fn metadata_roundtrip(input: &[u8]) -> Option<usize> {
    use amqp_sql_protocol::amqp10::management;
    let d = queue::decode(black_box(input)).ok()?;
    let mut fields = [0; queue::METADATA_BYTES];
    let len = d.metadata(&mut fields).ok()?;
    let mut out = [0; 1536];
    let start = management::stored_arguments(&[], false, 0, None, None, &mut out).ok()?;
    management::append_metadata(black_box(&mut out), start, &fields[..len]).ok()
}

#[library_benchmark]
#[bench::ordinary(8, 1)]
#[bench::maximum(255, 17)]
fn modulus(len: usize, count: usize) -> Option<u8> {
    let key = [42; 255];
    let keys = core::iter::repeat_n(black_box(&key[..len]), count);
    let mut rows = [[0u8; 10]; 64];
    for (n, row) in (1u8..).zip(&mut rows) {
        row[7] = n;
    }
    pg::modulus_target(black_box(rows.as_flattened()), keys, 64)
        .ok()?
        .get(7)
        .copied()
}

#[library_benchmark]
#[bench::single(1)]
#[bench::maximum(pg::MAX_BATCH)]
fn reserved_letters(count: usize) -> Result<(), pg::Error> {
    let ids = core::array::from_fn::<_, { pg::MAX_BATCH }, _>(|i| (i + 1).to_be_bytes());
    pg::letter_ids(black_box(ids[..count].as_flattened()))
}

#[library_benchmark]
fn target_snapshot() -> Result<Option<u64>, pg::Error> {
    let data = include_bytes!("../../../fuzz/corpus/postgres/durable-exchange");
    pg::target_snapshot(black_box(data), true).map(|(_, generation)| generation)
}

#[library_benchmark]
fn transaction_targets() -> Result<usize, pg::Error> {
    let data = include_bytes!("../../../fuzz/corpus/postgres/durable-targets");
    pg::transaction_targets(black_box(data), Some(17)).map(|(ids, _, _)| ids.len())
}

#[library_benchmark]
fn observation() -> Result<pg::StorageSample, pg::Error> {
    let row = include_bytes!("../../../fuzz/corpus/postgres/observation");
    pg::storage_sample(black_box(row), 4096, 4096)
}

library_benchmark_group!(
    name = database,
    benchmarks = [
        declare,
        declaration_name,
        modulus,
        reserved_letters,
        exchange_extensions,
        queue_metadata,
        queue_array,
        queue_limits,
        queue_expiry,
        single_active,
        ranked_queue,
        quorum_queue,
        stream_queue,
        observation,
        transaction,
        transaction_return,
        replace_outcomes,
        transaction_targets,
        target_snapshot,
        recovery_array,
        sync,
        rebind,
        repeated_delivery,
        bind,
        targets,
        clear,
        alternate_chain,
        graph_cycle
    ]
);
main!(library_benchmark_groups = database);
