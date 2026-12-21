#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)] // Benchmark harness only.
use amqp_sql_protocol::observe::{MAX_REPLY, MAX_REQUEST, Snapshot, reply, request};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};
#[library_benchmark]
#[bench::health(b"GET /health/live HTTP/1.0\r\n\r\n")]
#[bench::metrics(b"GET /metrics HTTP/1.1\r\nHost: example\r\n\r\n")]
#[bench::oversize(&[b'a';MAX_REQUEST])]
fn respond(input: &[u8]) -> Option<usize> {
    let req = request(black_box(input), 0)?;
    let mut out = [0; MAX_REPLY];
    let stats = Snapshot {
        storage: Some([u64::MAX; 7]),
        durable: Some([u64::MAX; 3]),
        buffer_pressure: true,
        database_pressure: true,
        pressure_events: u64::MAX,
        notify_errors: u64::MAX,
        logs_dropped: u64::MAX,
        blocked: u64::MAX,
        credit_withheld: u64::MAX,
        duration: [u64::MAX; 7],
        ..Snapshot::default()
    };
    let len = reply(req, black_box(&stats), &mut out).ok()?;
    black_box(&out);
    Some(len)
}
library_benchmark_group!(name = http, benchmarks = [respond]);
main!(library_benchmark_groups = http);
