//! Typical source, full collision bucket and throttled SASL.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::admission::{Admission, Bucket, Decision, Policy};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::ordinary(1, 1)]
#[bench::collisions(5, 1)]
#[bench::throttled(4, 64)]
fn attempts(sources: u8, count: u32) -> u32 {
    let mut storage = [Bucket::default()];
    let mut gate = Admission::new(Policy::DEFAULT, &mut storage);
    let mut allowed = 0;
    for id in 0..sources {
        if let Some(p) = gate.acquire(black_box([192, 0, 2, id].into()), 0, 0) {
            for _ in 0..count {
                allowed += u32::from(gate.attempt(&p, black_box(0)) == Some(Decision::Allow));
            }
            assert!(gate.release(p));
        }
    }
    allowed
}
#[library_benchmark]
fn refresh() -> bool {
    let mut grant = amqp_sql_core::admission::Grant::new(1, 2, 0);
    for n in 1..=63u64 {
        let now = black_box(n * 1_000_000_000);
        if !grant.refresh(now, now + 1, Some(true)) {
            return false;
        }
    }
    black_box(grant).expired(64_000_000_000)
}
library_benchmark_group!(name = admission, benchmarks = [attempts, refresh]);
main!(library_benchmark_groups = admission);
