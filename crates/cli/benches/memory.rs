//! Checked startup sizing. No pool is allocated during these benchmarks.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::Limits;
use amqp_sql_runtime::memory_plan;
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

#[library_benchmark]
#[bench::transport(false, 1, 4096)]
#[bench::postgres(true, 1024, 131_072)]
#[bench::overflow(true, u32::MAX, u32::MAX)]
fn plan(postgres: bool, connections: u32, frame: u32) -> Option<usize> {
    let limits = Limits {
        max_connections: connections,
        frame_max: frame,
        ..Limits::DEFAULT
    };
    let (total, report) = memory_plan(black_box(&limits), postgres, postgres, postgres).ok()?;
    black_box(report);
    Some(black_box(total))
}
#[path = "../../runtime/src/cgroup/input.rs"]
mod input;

#[library_benchmark]
#[bench::ordinary(b"0::/system.slice/amqp-sql.service\n", b"4294967296\n")]
#[bench::deep(include_bytes!("../../../fuzz/corpus/cgroup/deep"), b"18446744073709551616\n")]
fn records(
    path: &'static [u8],
    maximum: &[u8],
) -> (Option<input::Hierarchy<'static>>, Option<u64>) {
    (
        input::membership(black_box(path)),
        input::maximum(black_box(maximum)),
    )
}

#[path = "../../runtime/src/listener/notify/schedule.rs"]
mod schedule;

#[library_benchmark]
#[bench::progress(2)]
#[bench::stalled(1)]
fn watchdog(worker: u64) -> bool {
    let interval =
        schedule::interval(Some(black_box(b"400000")), Some(b"44"), 44).unwrap_or_default();
    let mut timer = schedule::Schedule::default();
    timer.start(0, interval);
    black_box(timer.poll(interval, interval, [Some(1); 3]));
    timer.poll(interval * 2, interval, [Some(2), Some(worker), Some(2)])
}
#[path = "../../runtime/src/listener/log/ring.rs"]
mod ring;

#[library_benchmark]
#[bench::normal(false)]
#[bench::pressure(true)]
fn log_notices(full: bool) -> usize {
    use ring::Notice;
    let mut log = ring::Ring::new();
    if full {
        for _ in 0..ring::CAPACITY {
            black_box(log.push(Notice::Shutdown));
        }
    }
    for notice in [
        Notice::Admission,
        Notice::Authentication,
        Notice::Database,
        Notice::DatabasePressure,
        Notice::Messages,
        Notice::Recovered,
        Notice::Shutdown,
    ] {
        black_box(log.push(black_box(notice)));
    }
    let mut bytes = 0;
    for _ in 0..ring::CAPACITY {
        let Some(event) = log.pop() else {
            break;
        };
        bytes += black_box(event.line()).len();
    }
    bytes
}
library_benchmark_group!(
    name = startup,
    benchmarks = [plan, records, watchdog, log_notices]
);
main!(library_benchmark_groups = startup);
