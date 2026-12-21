#![no_main]
use amqp_sql_core::routing::{Binding, Destination, Exchange, Kind, Scratch};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: (&[u8], &[u8], u8, u8)| {
    let (pattern, key, q, depth) = input;
    let bindings = [
        Binding {
            key: pattern,
            destination: Destination::Queue(q as usize),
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
        selected: &mut [false; 16],
    };
    if scratch.route(&graph, 0, key, depth as usize).is_err() {
        assert!(!scratch.selected.contains(&true));
    }
});
