//! ADR 0015: measure `Slab` allocate/lookup/release at empty, typical and full capacity.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_pool::{Slab, Slot};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

fn cycle(prefill: u32) -> u32 {
    let mut backing = [const { Slot::EMPTY }; 64];
    let mut slab = Slab::new(&mut backing);
    for i in 0..prefill {
        let _ = slab.insert(black_box(i));
    }
    if let Ok(h) = slab.insert(black_box(999)) {
        let v = slab.get(h).copied().unwrap_or(0);
        let _ = slab.remove(h);
        black_box(v)
    } else {
        black_box(slab.len())
    }
}

#[library_benchmark]
#[bench::empty(0)]
#[bench::typical(32)]
#[bench::full(64)]
fn slab_ops(prefill: u32) -> u32 {
    cycle(prefill)
}

library_benchmark_group!(name = pool, benchmarks = [slab_ops]);
main!(library_benchmark_groups = pool);
