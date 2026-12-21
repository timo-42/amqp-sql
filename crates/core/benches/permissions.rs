#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::permissions::{Permissions, Right};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};
const DATA: &[u8] = include_bytes!("../../../fuzz/corpus/permissions/repeat");

#[library_benchmark]
fn load() -> bool {
    let mut p = Permissions::FULL;
    p.load(black_box(DATA)).is_some() && black_box(&p).allows(Right::Read, b"x")
}
#[library_benchmark]
#[bench::match_long(b'a')]
#[bench::near_miss(b'b')]
fn check(last: u8) -> bool {
    let mut p = Permissions::FULL;
    assert!(p.load(DATA).is_some());
    let mut name = [b'a'; 255];
    if let Some(b) = name.last_mut() {
        *b = last;
    }
    black_box(&p).allows(Right::Configure, black_box(&name))
}
#[library_benchmark]
#[bench::single(1)]
#[bench::distribution(17)]
fn topic(n: usize) -> bool {
    let mut p = Permissions::FULL;
    let rules = include_bytes!("../../../fuzz/corpus/permissions/topics");
    assert!(p.load_grant(DATA, black_box(rules)).is_some());
    let name = [b'a'; 255];
    let keys = [name.as_slice(); 17];
    black_box(&p)
        .topic(Right::Write, b"z", keys.into_iter().take(n))
        .is_ok()
}
library_benchmark_group!(name = permissions, benchmarks = [load, check, topic]);
main!(library_benchmark_groups = permissions);
