//! Permission table bounds, malformed rows and reference matches.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_core::permissions::{Permissions, Right};
use proptest::prelude::*;
const SEED: &[u8] = include_bytes!("../../../fuzz/corpus/permissions/repeat");

proptest! {
    #[test]
    fn bounded_match(name in prop::collection::vec(prop_oneof![5=>Just(b'a'),1=>any::<u8>()],0..260),cut in 0..SEED.len()){
        let mut p=Permissions::FULL;
        prop_assert!(p.load(SEED).is_some());
        prop_assert!(p.load(&SEED[..cut]).is_none());
        prop_assert_eq!(p.allows(Right::Configure,&name),(1..=255).contains(&name.len())&&name.iter().all(|&b|b==b'a'));
        prop_assert!(!p.allows(Right::Write,&name));
        prop_assert_eq!(p.allows(Right::Read,&name),name.len()<=255);
    }
}
#[test]
fn no_truncated_prefix_grants_access() {
    for bytes in [SEED, amqp_sql_core::permissions::ALL] {
        let mut p = Permissions::FULL;
        assert!(p.load(SEED).is_some());
        for cut in 0..bytes.len() {
            assert!(p.load(&bytes[..cut]).is_none());
            assert!(!p.allows(Right::Write, b"denied"));
        }
    }
}
#[test]
fn rejects_bad_classes_states_and_lengths() {
    for (offset, byte) in [
        (0, 255),
        (2, 3),
        (3, 0),
        (4, 2),
        (260, 2),
        (261, 3),
        (274, 2),
    ] {
        let mut mutated = SEED.to_vec();
        mutated[offset] = byte;
        let mut p = Permissions::FULL;
        assert!(p.load(&mutated).is_none());
    }
}

const TOPICS: &[u8] = include_bytes!("../../../fuzz/corpus/permissions/topics");
proptest! {
    #[test]
    fn topic_policy_checks_all_keys_atomically(
        keys in prop::collection::vec("[ab]{0,20}",1..=17),
        cut in 0..TOPICS.len()
    ){
        let mut p=Permissions::FULL;
        prop_assert!(p.load_grant(SEED,TOPICS).is_some());
        prop_assert!(p.load_grant(amqp_sql_core::permissions::ALL,&TOPICS[..cut]).is_none());
        prop_assert!(!p.allows(Right::Write,b"foo"));
        let expected=keys.iter().all(|s|!s.is_empty()&&s.bytes().all(|b|b==b'a'));
        prop_assert_eq!(p.topic(Right::Write,b"z",keys.iter().map(String::as_bytes)).is_ok(),expected);
        prop_assert!(p.topic(Right::Read,b"z",keys.iter().map(String::as_bytes)).is_err());
        prop_assert!(p.topic(Right::Write,b"other",keys.iter().map(String::as_bytes)).is_ok());
        prop_assert!(p.topic(Right::Read,b"a",keys.iter().map(String::as_bytes)).is_ok());
    }
}

#[test]
fn topic_rules_are_unique_ordered_and_bounded() {
    let mut p = Permissions::FULL;
    for (offset, byte) in [(1, 17), (1, 1), (4, 0), (4, b'z'), (4, 255), (3, 0), (7, 2)] {
        let mut bad = TOPICS.to_vec();
        bad[offset] = byte;
        assert!(p.load_grant(SEED, &bad).is_none());
    }
    assert!(p.load_grant(SEED, TOPICS).is_some());
    let keys = [&b"a"[..]; 18];
    assert!(p.topic(Right::Write, b"z", keys.into_iter()).is_err());
    assert!(p.topic(Right::Read, b"z", core::iter::empty()).is_err());
    assert!(p.load_grant(SEED, &[0, 0]).is_some());
    assert!(!p.has_topics());
    assert!(
        p.topic(Right::Read, b"z", core::iter::once(&b"x"[..]))
            .is_ok()
    );
}
