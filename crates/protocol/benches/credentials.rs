//! Async account lookup codec budgets.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_protocol::{amqp10, amqp091::connection, postgres};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};
#[library_benchmark]
fn start() -> usize {
    let data = black_box(include_bytes!("../../../fuzz/corpus/credentials/start"));
    connection::credentials(data).map_or(0, |(user, _)| user.len())
}
#[library_benchmark]
fn amqplain() -> usize {
    let data = black_box(include_bytes!("../../../fuzz/corpus/credentials/amqplain"));
    connection::credentials(data).map_or(0, |(user, _)| user.len())
}
#[library_benchmark]
fn init() -> usize {
    let data = black_box(include_bytes!("../../../fuzz/corpus/credentials/init"));
    amqp10::credentials(data).map_or(0, |(user, _)| user.len())
}
#[library_benchmark]
fn lookup() -> u32 {
    let data = black_box(include_bytes!("../../../fuzz/corpus/credentials/row"));
    postgres::account(data).map_or(0, |(id, _, _, _, _, _)| id)
}
#[library_benchmark]
#[bench::single(1)]
#[bench::full(postgres::GRANT_BATCH)]
fn refresh(n: usize) -> Result<usize, postgres::Error> {
    let items = [(1, 2); postgres::GRANT_BATCH];
    let mut out = [0; 2048];
    let n = postgres::grant_query(
        1,
        black_box(items.get(..n).ok_or(postgres::Error::Invalid)?),
        &mut out,
    )?;
    black_box(&out);
    Ok(n)
}
#[library_benchmark]
fn external091() -> bool {
    connection::external(
        black_box(include_bytes!(
            "../../../fuzz/corpus/credentials/external091"
        )),
        b"alice",
    )
}
#[library_benchmark]
fn external10() -> bool {
    amqp10::external(
        black_box(include_bytes!(
            "../../../fuzz/corpus/credentials/external10"
        )),
        b"alice",
    )
}
library_benchmark_group!(
    name = credentials,
    benchmarks = [
        start,
        amqplain,
        init,
        lookup,
        refresh,
        external091,
        external10
    ]
);
main!(library_benchmark_groups = credentials);
