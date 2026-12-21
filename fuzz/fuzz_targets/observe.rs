#![no_main]
use amqp_sql_protocol::observe::{MAX_REPLY, Snapshot, reply, request};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let whole = request(input, 0);
    let at = input.len() / 2;
    if request(&input[..at], 0).is_none() {
        assert_eq!(request(input, at), whole);
    }
    if let Some(req) = whole {
        let mut out = [0; MAX_REPLY];
        let stats = Snapshot {
            storage: Some([u64::MAX; 7]),
            durable: Some([u64::MAX; 3]),
            buffer_pressure: true,
            database_pressure: true,
            pressure_events: u64::MAX,
            notify_errors: u64::MAX,
            logs_dropped: u64::MAX,
            blocked: u64::MAX,
            credit_withheld: u64::MAX,
            ..Snapshot::default()
        };
        let n = reply(req, &stats, &mut out).expect("fixed capacity");
        assert!(reply(req, &stats, &mut out[..n.saturating_sub(1)]).is_err());
    }
});
