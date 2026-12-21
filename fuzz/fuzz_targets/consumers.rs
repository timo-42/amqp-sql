#![no_main]
use amqp_sql_core::{
    consumers::{Consumers, Name, PendingGet, Window},
    pool::{Handle, Slot},
};
use amqp_sql_protocol::amqp091::delivery::{self, Subscription};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let mut out = [0; 800];
    if let Ok(op) = delivery::subscription(input) {
        match op {
            Subscription::Consume {
                queue,
                tag,
                priority,
                offset,
                ..
            } => {
                let end = 9 + queue.len() + tag.len();
                if input.len() == end + 4 {
                    assert_eq!(priority, 0);
                    assert!(offset.is_none());
                } else if let Some((_, pos)) = offset {
                    assert!(input[end + 4..].starts_with(b"\x0fx-stream-offset"));
                    assert!(pos >= 0);
                    assert_eq!(priority, 0);
                } else {
                    assert!(input[end + 4..].starts_with(b"\x0ax-priority"));
                }
                let n = delivery::deliver(1, tag, 1, false, queue, queue, &mut out).unwrap();
                assert!(
                    delivery::deliver(1, tag, 1, false, queue, queue, &mut out[..n - 1]).is_err()
                );
                delivery::subscription_ok(1, 21, tag, &mut out).unwrap();
                let n = delivery::cancel(1, tag, &mut out).unwrap();
                assert_eq!(
                    delivery::subscription(&out[7..n - 1]),
                    Ok(Subscription::Cancel { tag, no_wait: true })
                );
            }
            Subscription::Cancel { tag, .. } => {
                delivery::subscription_ok(1, 31, tag, &mut out).unwrap();
            }
            Subscription::Flow { active } => {
                let n = delivery::flow_ok(1, active, &mut out).unwrap();
                assert_eq!(&out[7..n - 1], &[0, 20, 0, 21, u8::from(active)]);
            }
            Subscription::Qos { .. } => {
                delivery::subscription_ok(1, 11, &[], &mut out).unwrap();
            }
        }
    }
    let mut slots = [const { Slot::EMPTY }; 8];
    let mut credits = [const { Slot::EMPTY }; 32];
    let client = Handle::from_token(1);
    let mut order = [client; 8];
    let mut pool = Consumers::new(&mut slots, &mut credits, &mut order);
    let mut window = Window::default();
    for (i, pair) in input.chunks_exact(2).take(512).enumerate() {
        match pair[0] % 7 {
            0 => {
                let _ = pool.subscribe(client, 1, b"q", &pair[1..], pair[0] & 128 != 0, 4);
            }
            1 => pool.cancel(client, 1, &pair[1..]),
            2 => {
                if let Some(key) = pool.rotate() {
                    let tag = (i + 1) as i64;
                    pool.idle(key, i as u64, 300);
                    let now = i as u64 + u64::from(pair[1]);
                    pool.published(b"q", now);
                    let c = pool.get(key).unwrap();
                    assert_eq!(pool.ready(c, now), pair[1] != 0);
                    let allowed = !c.auto && window.allows(c);
                    let last = window.last_credit(c);
                    if pool.record(&mut window, key, tag).is_some() {
                        assert!(allowed);
                        assert_eq!(last, !window.allows(pool.get(key).unwrap()));
                        assert!(!window.paused);
                        assert_eq!(pool.owner(&window, tag), Some(key));
                    }
                }
            }
            3 => {
                window.paused = pair[1] & 128 != 0;
                window.qos(true, u16::from(pair[1] & 127));
            }
            6 => pool
                .settle_except(
                    &mut window,
                    0,
                    true,
                    &[i64::from(pair[1] as i8).to_be_bytes()],
                )
                .unwrap(),
            op => pool
                .settle(&mut window, i64::from(pair[1]), op == 5)
                .unwrap(),
        }
        let mut get = PendingGet::new(Name::new(b"q").unwrap(), pair[0] & 1 == 0);
        let available = u32::from(pair[1] % 3);
        for i in 0..=16 {
            let Some((id, c)) = pool.before_get(client, 1, &mut get, &window, available) else {
                break;
            };
            assert!(i < 16 && window.allows(c) && (c.auto || available > u32::from(!get.auto)));
            get.claimed(id, (pair[0] & 2 == 0).then_some(u32::from(pair[1])));
        }
        assert_eq!(pool.on_queue(b"q") as usize, pool.count());
    }
    pool.close(client, None);
    pool.settle(&mut window, 0, true).unwrap();
    assert!(pool.rotate().is_none());
});
