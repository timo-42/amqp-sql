//! Credit and subscription scheduling budgets.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::large_stack_arrays
)]
use amqp_sql_core::{
    consumers::{Consumers, Name, PendingGet, Window},
    pool::{Handle, Slot},
};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::single(1)]
#[bench::batch(64)]
#[bench::full(256)]
fn credit(n: i64) -> Option<usize> {
    exercise_credit::<false>(n)
}

#[library_benchmark]
fn recover_credit() -> Option<usize> {
    exercise_credit::<true>(256)
}

fn exercise_credit<const RECOVER: bool>(n: i64) -> Option<usize> {
    let mut slots = [const { Slot::EMPTY }; 8];
    let mut credits = [const { Slot::EMPTY }; 256];
    let client = Handle::from_token(1);
    let mut order = [client; 8];
    let mut pool = Consumers::new(&mut slots, &mut credits, &mut order);
    let mut window = Window::default();
    for _ in 0..8 {
        pool.subscribe(client, 1, b"q", b"", false, 32).ok()?;
    }
    for tag in 1..=n {
        let id = pool.rotate()?;
        pool.record(&mut window, id, black_box(tag))?;
    }
    black_box(pool.owner(&window, black_box(n))?);
    if RECOVER {
        pool.settle_except(
            &mut window,
            0,
            true,
            black_box(&[(-32i64).to_be_bytes(), 128i64.to_be_bytes()]),
        )?;
    }
    pool.settle(&mut window, black_box(n), true)?;
    black_box(pool.on_queue(b"q"));
    pool.close(client, None);
    black_box(Some(pool.count()))
}
#[library_benchmark]
fn global_prefetch() -> Option<bool> {
    let mut slots = [const { Slot::EMPTY }; 2];
    let mut credits = [Slot::EMPTY];
    let client = Handle::from_token(1);
    let mut order = [client; 2];
    let mut pool = Consumers::new(&mut slots, &mut credits, &mut order);
    let mut window = Window::default();
    window.qos(true, black_box(1));
    let manual = pool.subscribe(client, 1, b"q", b"m", false, 1).ok()?;
    let auto = pool.subscribe(client, 1, b"q", b"a", true, 1).ok()?;
    pool.record(&mut window, manual, 1)?;
    Some(window.allows(black_box(pool.get(auto)?)))
}
#[library_benchmark]
fn last_credit() -> Option<bool> {
    let mut slots = [Slot::EMPTY];
    let client = Handle::from_token(1);
    let mut order = [client];
    let mut pool = Consumers::new(&mut slots, &mut [], &mut order);
    let key = pool.subscribe(client, 1, b"queue", b"tag", false, 1).ok()?;
    Some(black_box(Window::default()).last_credit(black_box(pool.get(key)?)))
}
#[library_benchmark]
fn publish_hint() -> Option<bool> {
    let mut slots = [Slot::EMPTY];
    let client = Handle::from_token(1);
    let mut order = [client];
    let mut pool = Consumers::new(&mut slots, &mut [], &mut order);
    let key = pool.subscribe(client, 1, b"queue", b"tag", true, 0).ok()?;
    pool.idle(key, 1, 100);
    pool.published(black_box(b"queue"), 2);
    Some(pool.ready(pool.get(key)?, 2))
}
#[library_benchmark]
fn competing_pull() -> Option<Handle> {
    let client = Handle::from_token(1);
    let mut slots = [const { Slot::EMPTY }; 64];
    let mut order = [client; 64];
    let mut pool = Consumers::new(&mut slots, &mut [], &mut order);
    for tag in 0..64 {
        pool.subscribe(client, 1, &[tag], &[tag], true, 0).ok()?;
    }
    let mut pending = PendingGet::new(Name::new(black_box(&[63]))?, true);
    let mut last = None;
    for _ in 0..16 {
        let (id, _) = pool.before_get(client, 1, &mut pending, &Window::default(), 0)?;
        pending.claimed(id, Some(1));
        last = Some(id);
    }
    last
}

library_benchmark_group!(
    name = consumers,
    benchmarks = [
        credit,
        recover_credit,
        global_prefetch,
        last_credit,
        publish_hint,
        competing_pull
    ]
);
main!(library_benchmark_groups = consumers);
