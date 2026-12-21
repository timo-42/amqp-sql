#![no_main]
use amqp_sql_protocol::proxy::{PREFIX, source, target};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if let Some((ip, user)) = amqp_sql_protocol::proxy::mutual(data) {
        assert_eq!(source(data), Some(ip));
        assert!((1..=255).contains(&user.len()));
        assert!(core::str::from_utf8(user).is_ok_and(|s| !s.chars().any(char::is_control)));
    }
    let len = data.get(..PREFIX).and_then(target);
    if source(data).is_some() {
        assert_eq!(len, Some(data.len()));
        assert!(data.len() <= 512);
    }
});
