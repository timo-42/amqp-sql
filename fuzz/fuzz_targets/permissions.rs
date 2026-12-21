#![no_main]
use amqp_sql_core::permissions::{MAX_POLICY, Permissions, Right};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let mut policy = Permissions::FULL;
    let valid = policy.load(input).is_some();
    assert!(!valid || input.len() <= MAX_POLICY);
    let name = &input[..input.len().min(255)];
    for right in [Right::Configure, Right::Read, Right::Write] {
        let allowed = policy.allows(right, name);
        assert!(valid || allowed);
        assert_eq!(allowed, policy.require(right, name).is_ok());
    }
    let seed = include_bytes!("../corpus/permissions/repeat");
    let topics = include_bytes!("../corpus/permissions/topics");
    assert!(policy.load_grant(seed, topics).is_some());
    let keys = [&b"a"[..], name];
    let expected = !name.is_empty() && name.iter().all(|&b| b == b'a');
    assert_eq!(
        policy.topic(Right::Write, b"z", keys.into_iter()).is_ok(),
        expected
    );
    if policy.load_grant(seed, input).is_some() {
        for right in [Right::Read, Right::Write] {
            let _ = policy.topic(right, b"z", keys.into_iter());
            if let Some(first) = input.get(4..5) {
                let _ = policy.topic(right, first, keys.into_iter());
            }
        }
    } else {
        assert_eq!(
            policy.topic(Right::Write, b"z", keys.into_iter()).is_ok(),
            expected
        );
    }
    assert_eq!(
        policy.allows(Right::Configure, name),
        !name.is_empty() && name.iter().all(|&b| b == b'a')
    );
    assert!(!policy.allows(Right::Write, name));
    assert!(policy.allows(Right::Read, name));
});
