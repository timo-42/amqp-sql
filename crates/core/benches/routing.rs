//! I5 and I6. Exercise common and adversarial topic patterns with a cycle.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::routing::{Binding, Destination, Exchange, Kind, Scratch};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};
const LONG: &[u8] = &[b'.'; 255];
#[library_benchmark]
#[bench::ordinary(b"orders.*.#", b"orders.eu.created")]
#[bench::empty(b"", b"")]
#[bench::maximum(LONG, LONG)]
#[bench::wildcards(b"#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.#.absent", LONG)]
fn publish(pattern: &[u8], key: &[u8]) -> bool {
    let bindings = [
        Binding {
            key: pattern,
            destination: Destination::Queue(0),
        },
        Binding {
            key: b"#",
            destination: Destination::Exchange(0),
        },
    ];
    let graph = [Exchange {
        kind: Kind::Topic,
        bindings: &bindings,
    }];
    let mut scratch = Scratch {
        visited: &mut [false],
        pending: &mut [0],
        selected: &mut [false],
    };
    black_box(scratch.route(black_box(&graph), 0, black_box(key), 1) == Ok(&[true][..]))
}
library_benchmark_group!(name = routing, benchmarks = [publish]);
main!(library_benchmark_groups = routing);
