//! I5, I6. Allocating reference models run only in tests.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_core::routing::{Binding, Destination, Error, Exchange, Kind, Scratch, matches};
use proptest::prelude::*;

fn reference(pattern: &str, key: &str) -> bool {
    let words: Vec<_> = key.split('.').filter(|_| !key.is_empty()).collect();
    let mut positions = vec![0];
    for part in pattern.split('.').filter(|_| !pattern.is_empty()) {
        let mut next = Vec::new();
        for pos in positions {
            if part == "#" {
                next.extend(pos..=words.len());
            } else if pos < words.len() && (part == "*" || part == words[pos]) {
                next.push(pos + 1);
            }
        }
        next.sort_unstable();
        next.dedup();
        positions = next;
    }
    positions.contains(&words.len())
}

proptest! {
    #[test]
    fn i5_matches_reference(pattern in "[ab.*#]{0,40}",key in "[ab.*#]{0,40}"){
        prop_assert_eq!(matches(Kind::Topic,pattern.as_bytes(),key.as_bytes()),Ok(reference(&pattern,&key)));
        prop_assert_eq!(matches(Kind::Direct,pattern.as_bytes(),key.as_bytes()),Ok(pattern==key));
        prop_assert_eq!(matches(Kind::Fanout,pattern.as_bytes(),key.as_bytes()),Ok(true));
    }

    #[test]
    fn i6_graph_matches_transitive_closure(edges in prop::collection::vec((0..8usize,0..16usize),0..96)){
        let mut lists:[Vec<Binding>;8]=core::array::from_fn(|_|Vec::new());
        let mut reachable=[false;16];
        reachable[0]=true;
        for &(from,to) in &edges {
            let destination=if to<8 {Destination::Exchange(to)} else {Destination::Queue(to-8)};
            lists[from].push(Binding{key:b"",destination});
        }
        for _ in 0..8 {
            for &(from,to) in &edges {reachable[to]|=reachable[from];}
        }
        let graph:Vec<_>=lists.iter().map(|bindings|Exchange{kind:Kind::Fanout,bindings}).collect();
        let mut scratch=Scratch{visited:&mut [false;8],pending:&mut [0;8],selected:&mut [true;8]};
        prop_assert_eq!(scratch.route(&graph,0,b"x",7),Ok(&reachable[8..]));
    }
}

#[test]
fn i6_no_partial_delivery_on_error() {
    let bindings = [
        Binding {
            key: b"a.#",
            destination: Destination::Queue(0),
        },
        Binding {
            key: b"a.*",
            destination: Destination::Exchange(1),
        },
    ];
    let graph = [Exchange {
        kind: Kind::Topic,
        bindings: &bindings,
    }; 2];
    let mut scratch = Scratch {
        visited: &mut [false; 2],
        pending: &mut [0; 2],
        selected: &mut [true],
    };
    assert_eq!(scratch.route(&graph, 0, b"a.b", 0), Err(Error::Depth));
    assert_eq!(scratch.selected, [false]);
    assert_eq!(scratch.route(&graph, 0, b"a.b", 1), Ok(&[true][..]));
    assert_eq!(
        scratch.route(&graph, 0, &[0; 256], 1),
        Err(Error::KeyTooLong)
    );
    assert_eq!(scratch.selected, [false]);
    assert_eq!(matches(Kind::Topic, &[b'.'; 255], &[b'.'; 255]), Ok(true));
}
