#![no_main]
use libfuzzer_sys::fuzz_target;
#[path = "../../crates/runtime/src/listener/notify/schedule.rs"]
mod schedule;

fuzz_target!(|input: &[u8]| {
    let mut fields = input.splitn(3, |&b| b == b'/');
    let usec = fields.next();
    let pid = fields.next();
    let interval = schedule::interval(usec, pid, 42);
    if let Some(value) = interval {
        assert!(value == 0 || (50_000_000..=u64::MAX / 4).contains(&value));
    }
    let period = interval.unwrap_or(50_000_000);
    let mut timer = schedule::Schedule::default();
    timer.start(0, period);
    let mut now = 0u64;
    let mut last = [0; 3];
    for step in fields.next().unwrap_or(input).chunks_exact(4).take(256) {
        now = now.saturating_add(u64::from(step[0]).saturating_mul(period / 4));
        let sample = [u64::from(step[1]), u64::from(step[2]), u64::from(step[3])];
        let due = timer.due;
        let sent = timer.poll(now, period, sample.map(Some));
        assert_eq!(
            sent,
            period != 0 && now >= due && (0..3).all(|i| sample[i] > last[i])
        );
        if sent {
            last = sample;
        }
    }
});
