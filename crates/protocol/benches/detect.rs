//! Instruction-count benchmarks for protocol detection (ADR 0015).
//!
//! Run with `cargo bench -p amqp-sql-protocol` on Linux with Valgrind and a
//! matching `gungraun-runner` installed. Counts are deterministic, so CI
//! compares them against `main` exactly.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]

use core::hint::black_box;

use amqp_sql_protocol::{AMQP_0_9_1, AMQP_1_0_SASL, HEADER_LEN, Protocol};
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::amqp_0_9_1(AMQP_0_9_1)]
#[bench::amqp_1_0_sasl(AMQP_1_0_SASL)]
#[bench::http(*b"GET / HT")]
fn detect(header: [u8; HEADER_LEN]) -> bool {
    black_box(Protocol::detect(black_box(&header)).is_ok())
}

#[library_benchmark]
#[bench::http(*b"GET / HT")]
fn preferred_header(header: [u8; HEADER_LEN]) -> [u8; HEADER_LEN] {
    black_box(Protocol::preferred_header(black_box(&header)))
}

library_benchmark_group!(
    name = protocol_header,
    benchmarks = [detect, preferred_header]
);
main!(library_benchmark_groups = protocol_header);
