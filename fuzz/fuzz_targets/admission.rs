#![no_main]
use amqp_sql_core::admission::{Admission, Bucket, Decision, Policy};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let mut buckets = [Bucket::default(), Bucket::default()];
    let mut gate = Admission::new(
        Policy {
            concurrent: 12,
            per_ip: 3,
            ..Policy::DEFAULT
        },
        &mut buckets,
    );
    let mut live: [Option<_>; 16] = core::array::from_fn(|_| None);
    let mut now = 0u64;
    let mut grant = amqp_sql_core::admission::Grant::new(1, 1, 0);
    for &op in input.iter().take(2048) {
        let confirmed = match op % 3 {
            0 => None,
            1 => Some(false),
            _ => Some(true),
        };
        let expired = grant.expired(now);
        let valid = grant.refresh(
            now.saturating_sub(u64::from(op) * 1_000_000),
            now,
            confirmed,
        );
        assert_eq!(valid, !expired && confirmed != Some(false));
        let slot = &mut live[usize::from(op % 16)];
        let ip = (op >> 4) ^ (op & 3);
        match (op >> 4) % 5 {
            0 | 1 if slot.is_none() => {
                *slot = gate.acquire([127, 0, 0, ip].into(), u64::from(ip), now)
            }
            2 => {
                if let Some(p) = slot.take() {
                    assert!(gate.release(p));
                }
            }
            3 => now = now.saturating_add(u64::from(op) * 1_000_000),
            _ => {
                if let Some(p) = slot.as_ref() {
                    match gate.attempt(p, now).expect("live permit") {
                        Decision::Allow => {}
                        Decision::WaitUntil(due) => assert!(due > now),
                    }
                }
            }
        }
        assert_eq!(live.iter().flatten().count(), gate.active() as usize);
        assert!(gate.active() <= 12);
    }
});
