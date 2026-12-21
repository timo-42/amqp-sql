//! Model-based property test for [`Slab`] (ADR 0015): random sequences of
//! operations are applied to the slab and to a trivially correct model, and
//! both must agree after every step.
//!
//! Tests run before startup and may allocate; the hot-path lint rules do not
//! apply here.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::indexing_slicing
)]

use amqp_sql_pool::{Full, Handle, Slab, Slot};
use proptest::prelude::*;

const CAPACITY: usize = 8;

#[derive(Debug, Clone)]
enum Op {
    Insert(u32),
    /// Remove the handle at this position among all handles ever issued
    /// (live or stale).
    Remove(usize),
    Get(usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        any::<u32>().prop_map(Op::Insert),
        any::<usize>().prop_map(Op::Remove),
        any::<usize>().prop_map(Op::Get),
    ]
}

proptest! {
    #[test]
    fn slab_matches_model(ops in proptest::collection::vec(op(), 0..200)) {
        let mut slots: [Slot<u32>; CAPACITY] = core::array::from_fn(|_| Slot::empty());
        let mut slab = Slab::new(&mut slots);
        // Every handle ever issued, with the value it holds while live.
        let mut issued: Vec<(Handle, Option<u32>)> = Vec::new();

        for op in ops {
            let live = issued.iter().filter(|(_, v)| v.is_some()).count();
            match op {
                Op::Insert(value) => match slab.insert(value) {
                    Ok(handle) => {
                        prop_assert!(live < CAPACITY);
                        prop_assert!(issued.iter().all(|(h, v)| v.is_none() || *h != handle));
                        issued.push((handle, Some(value)));
                    }
                    Err(Full(back)) => {
                        prop_assert_eq!(live, CAPACITY);
                        prop_assert_eq!(back, value);
                    }
                },
                Op::Remove(i) if !issued.is_empty() => {
                    let i = i % issued.len();
                    let (handle, expected) = issued[i];
                    prop_assert_eq!(slab.remove(handle), expected);
                    issued[i].1 = None;
                }
                Op::Get(i) if !issued.is_empty() => {
                    let (handle, expected) = issued[i % issued.len()];
                    prop_assert_eq!(slab.get(handle).copied(), expected);
                }
                Op::Remove(_) | Op::Get(_) => {}
            }
            let live = issued.iter().filter(|(_, v)| v.is_some()).count();
            prop_assert_eq!(slab.len() as usize, live);
            for index in 0..=u32::try_from(CAPACITY)?{
                let expected=issued.iter().find(|(h,v)|h.index()==index && v.is_some())
                    .and_then(|(h,v)|v.map(|n|(*h,n)));
                prop_assert_eq!(slab.occupied_at(index).map(|(h,n)|(h,*n)),expected);
            }
        }
    }
}
