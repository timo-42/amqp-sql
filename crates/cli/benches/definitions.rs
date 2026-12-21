//! Bound the cost of translating `RabbitMQ` definition field tables.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)] // Benchmark harness only.
#[path = "../src/definitions/table.rs"]
mod table;
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::ordinary(include_bytes!("../../../fuzz/corpus/definitions/headers"))]
#[bench::full(include_bytes!("../../../fuzz/corpus/definitions/maximum"))]
fn convert(data: &[u8]) -> Option<usize> {
    let obj = table::decode(black_box(data))?;
    Some(black_box(table::encode(&obj)?).len())
}
library_benchmark_group!(name = definitions, benchmarks = [convert]);
main!(library_benchmark_groups = definitions);
