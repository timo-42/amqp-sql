#![no_main]
use amqp_sql_protocol::{amqp10, amqp091::connection, postgres};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    if connection::external(input, b"alice") {
        assert!(connection::credentials(input).is_none());
    }
    if amqp10::external(input, b"alice") {
        assert!(amqp10::credentials(input).is_none());
    }
    let mut items = [(1, 1); postgres::GRANT_BATCH + 1];
    let mut len = 0;
    for (chunk, entry) in input.chunks_exact(16).zip(&mut items) {
        *entry = (
            u64::from_be_bytes(chunk[..8].try_into().unwrap()),
            i64::from_be_bytes(chunk[8..].try_into().unwrap()),
        );
        len += 1;
    }
    let mut out = [0; 2048];
    let values = &items[..len];
    let expected = (1..=postgres::GRANT_BATCH).contains(&len) && values.iter().all(|&(_, r)| r > 0);
    assert_eq!(postgres::grant_query(1, values, &mut out).is_ok(), expected);
    for (user, pwd) in [connection::credentials(input), amqp10::credentials(input)]
        .into_iter()
        .flatten()
    {
        for value in [user, pwd] {
            assert!(!value.is_empty() && !value.contains(&0));
            assert!(core::str::from_utf8(value).is_ok());
        }
    }
    if let Ok((id, salt, verifier, revision, policy, topics)) = postgres::account(input) {
        assert_eq!(input.len(), 90 + policy.len() + topics.len());
        assert_eq!(id == 0, revision == 0);
        if id == 0 {
            assert_eq!(salt, [0; 16]);
            assert_eq!(verifier, [0; 32]);
        }
    }
});
