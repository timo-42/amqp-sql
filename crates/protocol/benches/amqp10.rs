//! AMQP 1.0 handshake through Open, typical and maximum pre-open frame.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::indexing_slicing
)]
#[path = "../tests/support/management.rs"]
mod management_pair;
#[path = "../tests/support/payloads.rs"]
mod payloads;
use amqp_sql_protocol::{
    AMQP_1_0, Access,
    amqp10::{Action, Connection, Error, Link, Outcome, Session},
};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

struct Guest;
impl Access for Guest {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32> {
        (user == b"guest" && password == b"guest").then_some(1)
    }
    fn authorize(&self, user: u32, host: &[u8]) -> bool {
        user == 1 && host == b"/"
    }
}

#[library_benchmark]
fn direct_open() -> Result<usize, Error> {
    let mut out = [0; 512];
    let wire = include_bytes!("../../../fuzz/corpus/amqp10/direct-open");
    let (mut c, n) =
        Connection::start_direct(4096, 4, 8, core::num::NonZeroU32::MIN, black_box(&mut out))?;
    let len = c.receive(
        black_box(&wire[8..25]),
        &Guest,
        &mut [],
        black_box(&mut out),
    )?;
    Ok(n + len)
}

#[library_benchmark]
fn small_frame_open() -> Result<usize, Error> {
    let mut out = [0; 512];
    let wire = include_bytes!("../../../fuzz/corpus/amqp10/small-open");
    let (mut c, _) =
        Connection::start_direct(4096, 4, 8, core::num::NonZeroU32::MIN, black_box(&mut out))?;
    c.receive(black_box(&wire[8..]), &Guest, &mut [], black_box(&mut out))
}

#[library_benchmark]
fn anonymous_login() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (mut c, _) = Connection::start_with_anonymous(
        4096,
        4,
        8,
        core::num::NonZeroU32::new(1),
        black_box(&mut out),
    )?;
    c.receive(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/anonymous")),
        &Guest,
        &mut [],
        black_box(&mut out),
    )
}

#[library_benchmark]
fn dynamic_queues() -> Result<usize, Error> {
    link_cycle::<12, 1>(include_bytes!("../../../fuzz/corpus/amqp10/dynamic"))
}

#[library_benchmark]
fn session_move() -> Result<usize, Error> {
    link_cycle::<13, 1>(include_bytes!("../../../fuzz/corpus/amqp10/session-move"))
}

#[library_benchmark]
fn transaction_outcomes() -> Result<usize, Error> {
    let mut data = &include_bytes!("../../../fuzz/corpus/amqp10/transaction-outcomes")[..];
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [None];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    for _ in 0..13 {
        let (frame, rest) = data.split_at(c.input_size(&data[..8])?);
        match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            None => {
                c.receive(frame, &Guest, &mut sessions, &mut out)?;
            }
            Some(Action::Lookup(i)) => {
                links[i].as_mut().ok_or(Error::Sequence)?.recover_target(
                    &sessions,
                    1,
                    &[],
                    512,
                    None,
                    &mut out,
                )?;
            }
            Some(Action::Publish { index, .. }) => {
                let link = links[index].as_mut().ok_or(Error::Sequence)?;
                link.discard(&mut pool);
                if link.needs_outcome_command() {
                    link.reserve_outcomes(0)?;
                }
                link.published(&sessions, Outcome::Accepted, &mut out)?;
                black_box(link.outcome_snapshot(false, black_box(&mut out))?);
                link.checkpointed();
            }
            _ => return Err(Error::Sequence),
        }
        data = rest;
    }
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let len = link.committed_outcomes(black_box(&mut out))?;
    link.resolve_publications(black_box(false));
    Ok(black_box(len))
}

#[library_benchmark]
fn durable_outcomes() -> Result<usize, Error> {
    let mut data = &include_bytes!("../../../fuzz/corpus/amqp10/outcome-recovery")[..];
    let row = include_bytes!("../../../fuzz/corpus/amqp10/outcome-storage");
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [None];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let mut bytes = 0;
    for _ in 0..15 {
        let (frame, rest) = data.split_at(c.input_size(&data[..8])?);
        bytes += match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            None => c.receive(frame, &Guest, &mut sessions, &mut out)?,
            Some(Action::Lookup(i)) => links[i].as_mut().ok_or(Error::Sequence)?.recover_target(
                &sessions,
                1,
                black_box(&row[row.len() - 272..]),
                512,
                None,
                &mut out,
            )?,
            Some(Action::Reply(n)) => n,
            Some(Action::Publish { index, .. }) => links[index]
                .as_ref()
                .ok_or(Error::Sequence)?
                .outcome_snapshot(true, black_box(&mut out))?,
            _ => return Err(Error::Sequence),
        };
        data = rest;
    }
    Ok(black_box(bytes))
}

#[library_benchmark]
fn durable_exchange() -> Result<usize, Error> {
    link_cycle::<12, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/durable-exchange"
    ))
}

#[library_benchmark]
fn durable_target() -> Result<usize, Error> {
    link_cycle::<12, 1>(include_bytes!("../../../fuzz/corpus/amqp10/durable-target"))
}

#[library_benchmark]
fn stream_window() -> Result<usize, Error> {
    stream_run::<false, false>()
}

#[library_benchmark]
fn stream_acquisition() -> Result<usize, Error> {
    stream_run::<true, false>()
}

#[library_benchmark]
fn work_window() -> Result<usize, Error> {
    stream_run::<false, true>()
}

fn stream_run<const ACQUIRE: bool, const WORK: bool>() -> Result<usize, Error> {
    let mut data: &[u8] = if WORK {
        include_bytes!("../../../fuzz/corpus/amqp10/work-window")
    } else {
        include_bytes!("../../../fuzz/corpus/amqp10/stream-window")
    };
    let row = if WORK {
        include_bytes!("../../../fuzz/corpus/amqp10/work-claims")
    } else {
        include_bytes!("../../../fuzz/corpus/amqp10/stream-offsets")
    };
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [None];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let mut bytes = 0;
    for _ in 0..6 {
        let (frame, rest) = data.split_at(c.input_size(&data[..8])?);
        bytes += match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            None => c.receive(frame, &Guest, &mut sessions, &mut out)?,
            Some(Action::Subscribe(i)) => {
                let link = links[i].as_mut().ok_or(Error::Sequence)?;
                link.restore_window(
                    if ACQUIRE {
                        &[]
                    } else {
                        black_box(&row[row.len() - 64..])
                    },
                    WORK,
                )?;
                link.subscribed(None, &mut out)?
            }
            Some(Action::Reply(n)) => n,
            _ => return Err(Error::Sequence),
        };
        data = rest;
    }
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    if ACQUIRE {
        bytes += link.acquire(42, false, &sessions, &mut out)?;
    }
    for offset in 0..8 {
        link.delivery_metadata(None, None, Some(offset + i64::from(WORK)))?;
        let msg = amqp_sql_protocol::amqp091::Message {
            properties: &[0, 0],
            body: b"recovered",
        };
        bytes += link.send(&mut sessions, &msg, false, &mut out)?.0;
    }
    Ok(black_box(bytes))
}

#[library_benchmark]
fn durable_source() -> Result<usize, Error> {
    link_cycle::<6, 1>(include_bytes!("../../../fuzz/corpus/amqp10/durable-source"))
}

#[library_benchmark]
fn source_expiry() -> Result<usize, Error> {
    link_cycle::<9, 1>(include_bytes!("../../../fuzz/corpus/amqp10/source-expiry"))
}

#[library_benchmark]
fn distribution_modes() -> Result<usize, Error> {
    link_cycle::<12, 1>(include_bytes!("../../../fuzz/corpus/amqp10/distribution"))
}

#[library_benchmark]
fn lifetime_policy() -> Result<usize, Error> {
    link_cycle::<12, 1>(include_bytes!("../../../fuzz/corpus/amqp10/lifetimes"))
}

#[library_benchmark]
fn invalid_disposition() -> Result<usize, Error> {
    link_cycle::<6, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/invalid-disposition"
    ))
}

#[library_benchmark]
fn duplicate_tag() -> Result<usize, Error> {
    link_cycle::<8, 1>(include_bytes!("../../../fuzz/corpus/amqp10/duplicate-tag"))
}

#[library_benchmark]
fn dynamic_recovery() -> Result<usize, Error> {
    link_cycle::<13, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/dynamic-recovery"
    ))
}

#[library_benchmark]
fn replay_fragments() -> Result<usize, Error> {
    link_cycle::<33, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/replay-fragments"
    ))
}

#[library_benchmark]
fn unsettled_publisher() -> Result<usize, Error> {
    link_cycle::<25, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/unsettled-publisher"
    ))
}

#[library_benchmark]
fn publisher_recovery() -> Result<usize, Error> {
    link_cycle::<11, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/publisher-recovery"
    ))
}

#[library_benchmark]
fn publisher_second() -> Result<usize, Error> {
    link_cycle::<14, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/publisher-second"
    ))
}

#[library_benchmark]
fn anonymous_relay() -> Result<usize, Error> {
    link_cycle::<8, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/anonymous-relay"
    ))
}

#[library_benchmark]
fn publisher_burst() -> Result<usize, Error> {
    link_cycle::<13, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/publisher-burst"
    ))
}

#[library_benchmark]
fn presettled_burst() -> Result<usize, Error> {
    link_cycle::<13, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/presettled-burst"
    ))
}

#[library_benchmark]
fn directional_handles() -> Result<usize, Error> {
    link_cycle::<11, 2>(include_bytes!(
        "../../../fuzz/corpus/amqp10/directional-handles"
    ))
}

#[library_benchmark]
fn declined_credit() -> Result<usize, Error> {
    link_cycle::<7, 1>(include_bytes!(
        "../../../fuzz/corpus/amqp10/declined-credit"
    ))
}

#[library_benchmark]
fn handle_in_use() -> Result<usize, Error> {
    link_cycle::<6, 1>(include_bytes!("../../../fuzz/corpus/amqp10/handle-in-use"))
}

#[library_benchmark]
fn link_name_conflict() -> Result<usize, Error> {
    link_cycle::<6, 2>(include_bytes!(
        "../../../fuzz/corpus/amqp10/link-name-conflict"
    ))
}

#[library_benchmark]
fn publisher_pressure() -> Result<usize, Error> {
    cycle::<13, 1, true>(include_bytes!(
        "../../../fuzz/corpus/amqp10/publisher-burst"
    ))
}

fn link_cycle<const FRAMES: u64, const SLOTS: usize>(data: &[u8]) -> Result<usize, Error> {
    cycle::<FRAMES, SLOTS, false>(data)
}

fn cycle<const FRAMES: u64, const SLOTS: usize, const PRESSURE: bool>(
    mut data: &[u8],
) -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; SLOTS];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;

    let mut bytes = 0;
    for generation in 1..=FRAMES {
        let n = c.input_size(&data[..8])?;
        let (frame, rest) = data.split_at(n);
        bytes += match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            Some(Action::Subscribe(i)) => {
                let link = links[i].as_mut().ok_or(Error::Sequence)?;
                if link.durable_source() {
                    black_box(link.source_config(&mut [0; 336])?);
                } else {
                    link.assign_dynamic(1, generation)?;
                }
                link.subscribed(None, &mut out)?
            }
            Some(Action::Lookup(i)) => {
                let link = links[i].as_mut().ok_or(Error::Sequence)?;
                if link.durable_target() {
                    black_box(link.target_settings(&mut [0; 259])?);
                } else if link.dynamic() {
                    link.assign_dynamic(1, generation)?;
                }
                link.attached(&sessions, Some(1), &mut out)?
            }
            Some(Action::Publish { index, .. }) => {
                let link = links[index].as_mut().ok_or(Error::Sequence)?;
                if link.relay() && !link.node().is_empty() {
                    link.resolve_relay(1)?;
                }
                link.discard(&mut pool);
                if link.relay() && link.node().is_empty() {
                    link.deny_transfer(&sessions, &mut out)?
                } else {
                    link.published(&sessions, Outcome::Accepted, &mut out)?
                }
            }
            Some(
                Action::Reply(n) | Action::Forget { length: n, .. } | Action::End { length: n, .. },
            ) => n,
            None => c.receive(frame, &Guest, &mut sessions, &mut out)?,
            _ => return Err(Error::Sequence),
        };
        if PRESSURE {
            for link in links.iter_mut().flatten() {
                bytes +=
                    link.pressure(&sessions, generation < 12, generation, black_box(&mut out))?;
            }
        }
        data = rest;
    }
    Ok(black_box(bytes))
}

#[library_benchmark]
fn unsettled_range() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!("../../../fuzz/corpus/amqp10/unsettled"))
}

#[library_benchmark]
fn default_outcome() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/default-outcome"
    ))
}

#[library_benchmark]
fn undeliverable_here() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/undeliverable-here"
    ))
}

#[library_benchmark]
fn modified_annotations() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/modified-annotations"
    ))
}

#[library_benchmark]
fn terminal_receiver() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/resume-terminal"
    ))
}

#[library_benchmark]
fn receiver_replay() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/receiver-replay"
    ))
}

#[library_benchmark]
fn receiver_progress() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!(
        "../../../fuzz/corpus/amqp10/receiver-progress"
    ))
}

#[library_benchmark]
fn receiver_interrupted() -> Result<usize, Error> {
    window_case::<false, true>(include_bytes!(
        "../../../fuzz/corpus/amqp10/receiver-interrupted"
    ))
}

#[library_benchmark]
fn suspended_receiver() -> Result<usize, Error> {
    window_case::<false, false>(include_bytes!("../../../fuzz/corpus/amqp10/suspend"))
}

#[library_benchmark]
fn quorum_activity() -> Result<usize, Error> {
    window_case::<true, false>(include_bytes!("../../../fuzz/corpus/amqp10/unsettled"))
}

#[library_benchmark]
fn filtered_acquisition() -> Result<usize, Error> {
    window_case::<false, true>(include_bytes!(
        "../../../fuzz/corpus/amqp10/stream-filter-acquire"
    ))
}

#[library_benchmark]
fn acquisition() -> Result<usize, Error> {
    window_case::<false, true>(include_bytes!("../../../fuzz/corpus/amqp10/acquisition"))
}

#[library_benchmark]
fn early_settlement() -> Result<usize, Error> {
    window_case::<false, true>(include_bytes!("../../../fuzz/corpus/amqp10/early-settle"))
}

#[library_benchmark]
fn window_request() -> Result<usize, Error> {
    window_case::<false, true>(include_bytes!("../../../fuzz/corpus/amqp10/window-request"))
}

fn window_case<const ACTIVITY: bool, const FRAGMENTED: bool>(wire: &[u8]) -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let mut data = wire;
    let mut bytes = 0;
    for _ in 0..16 {
        let n = c.input_size(&data[..8])?;
        let (frame, rest) = data.split_at(n);
        bytes += match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            Some(Action::Subscribe(i)) => links[i]
                .as_mut()
                .ok_or(Error::Sequence)?
                .subscribed(None, &mut out)?,
            Some(Action::Acquire { index, id, echo }) => links[index]
                .as_mut()
                .ok_or(Error::Sequence)?
                .acquire(id, echo, &sessions, &mut out)?,
            Some(Action::Settle {
                transaction: Some(1),
                index,
                ..
            }) => {
                let link = links[index].as_mut().ok_or(Error::Sequence)?;
                link.clear_acquisition();
                let (n, _) = link.rollback_acquisition(0, false, &mut sessions, &mut out)?;
                return Ok(black_box(bytes + n));
            }
            Some(mut action @ Action::Settle { .. }) => {
                for _ in 0..Link::MAX_UNSETTLED {
                    action = Link::committed(&mut links, action, &mut out)?;
                    if matches!(action, Action::Reply(_)) {
                        break;
                    }
                }
                let Action::Reply(n) = action else {
                    return Err(Error::Sequence);
                };
                return Ok(black_box(bytes + n));
            }
            Some(Action::Reply(n)) => n,
            None => c.receive(frame, &Guest, &mut sessions, &mut out)?,
            _ => return Err(Error::Sequence),
        };
        if let Some(link) = links[0].as_mut().filter(|l| l.writable(&sessions)) {
            if link.resume_claim().is_some() {
                for _ in 0..Link::MAX_UNSETTLED {
                    let (slot, ..) = link.resume_claim().ok_or(Error::Sequence)?;
                    bytes += link.resume_committed(&mut sessions, slot, &mut out)?;
                }
                return Ok(black_box(bytes));
            }
            if ACTIVITY {
                for active in [false, false, true] {
                    bytes +=
                        link.activity(&sessions, black_box(Some(active)), black_box(&mut out))?;
                }
                return Ok(black_box(bytes));
            }
            let msg = amqp_sql_protocol::amqp091::Message {
                properties: &[0, 0],
                body: if FRAGMENTED { &[1; 600] } else { b"window" },
            };
            if link.replay_slot().is_some() {
                for _ in 0..if FRAGMENTED { 2 } else { Link::MAX_UNSETTLED } {
                    bytes += link.send(&mut sessions, &msg, false, &mut out)?.0;
                }
                return Ok(black_box(bytes));
            }
            black_box(link.last_credit(&sessions));
            bytes += link.send(&mut sessions, &msg, false, &mut out)?.0;
        }
        if rest.is_empty() {
            return Ok(black_box(bytes));
        }
        data = rest;
    }
    Err(Error::Sequence)
}

#[library_benchmark]
fn coordinator_error() -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let wire = include_bytes!("../../../fuzz/corpus/amqp10/coordinator-error");
    let mut data = &wire[..];
    let mut bytes = 0;
    for _ in 0..7 {
        let n = c.input_size(&data[..8])?;
        let (frame, rest) = data.split_at(n);
        bytes += match c.link(
            black_box(frame),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )? {
            Some(Action::Control { index, .. }) => links[index]
                .as_mut()
                .ok_or(Error::Sequence)?
                .controlled(&sessions, Err(b"amqp:transaction:unknown-id"), &mut out)?,
            Some(Action::Reply(n)) => n,
            None => c.receive(frame, &Guest, &mut sessions, &mut out)?,
            _ => return Err(Error::Sequence),
        };
        data = rest;
    }
    Ok(black_box(bytes))
}

#[library_benchmark]
fn unknown_flow_handle() -> Result<Option<Action>, Error> {
    session_flow(include_bytes!("../../../fuzz/corpus/amqp10/flow-error"))
}

#[library_benchmark]
fn flow_unsent() -> Result<Option<Action>, Error> {
    session_flow(include_bytes!("../../../fuzz/corpus/amqp10/flow-unsent"))
}

#[library_benchmark]
fn flow_advance() -> Result<Option<Action>, Error> {
    session_flow(include_bytes!("../../../fuzz/corpus/amqp10/flow-advance"))
}

fn session_flow(wire: &[u8]) -> Result<Option<Action>, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    for frame in [&wire[..35], &wire[35..43], &wire[43..60], &wire[60..78]] {
        c.receive(black_box(frame), &Guest, &mut sessions, &mut out)?;
    }
    c.link(
        black_box(&wire[78..]),
        &mut sessions,
        &mut [],
        &mut pool,
        black_box(&mut out),
    )
}

#[library_benchmark]
fn reject_session() -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    sessions[2].remote = Some(3);
    let n = Connection::reject_session(black_box(&mut sessions), 2, 123, black_box(&mut out))?;
    black_box((sessions, out));
    Ok(n)
}

#[library_benchmark]
fn oversized_frame() -> Result<usize, Error> {
    let wire = include_bytes!("../../../fuzz/corpus/amqp10/oversized-frame");
    let mut out = [0; 512];
    let (mut c, _) = Connection::start_direct(4096, 4, 8, core::num::NonZeroU32::MIN, &mut out)?;
    c.receive(&wire[8..25], &Guest, &mut [], &mut out)?;
    assert_eq!(c.input_size(black_box(&wire[25..])), Err(Error::Frame));
    c.framing_error(black_box(&mut out))
}

#[library_benchmark]
#[bench::ordinary(32)]
#[bench::invalid_channel(0)]
#[bench::maximum(487)]
fn negotiate(n: u32) -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut open = [b'c'; 512];
    open[..4].copy_from_slice(&(n + 25).to_be_bytes());
    open[4..12].copy_from_slice(b"\x02\0\0\0\0\x53\x10\xd0");
    open[7] = u8::from(n == 0);
    open[12..16].copy_from_slice(&(n + 9).to_be_bytes());
    open[16..21].copy_from_slice(b"\0\0\0\x01\xb1");
    open[21..25].copy_from_slice(&n.to_be_bytes());
    let (mut c, mut bytes) = Connection::start(4096, 4, 8, &mut out)?;
    let init = b"\0\0\0\x23\x02\x01\0\0\0\x53\x41\xc0\x16\x02\xa3\x05PLAIN\xa0\x0c\0guest\0guest";
    for input in [&init[..], &AMQP_1_0, &open[..25 + n as usize]] {
        bytes += c.receive(black_box(input), &Guest, &mut sessions, black_box(&mut out))?;
    }
    Ok(black_box(bytes))
}
#[library_benchmark]
#[bench::plain(false, false, true)]
#[bench::single(false, false, false)]
#[bench::fragmented(true, false, false)]
#[bench::exchange(true, true, false)]
fn publish(fragmented: bool, exchange: bool, plain: bool) -> Result<usize, Error> {
    let mut out = [0; 800];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 8];
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let init = b"\0\0\0\x23\x02\x01\0\0\0\x53\x41\xc0\x16\x02\xa3\x05PLAIN\xa0\x0c\0guest\0guest";
    for input in [
        &init[..],
        &AMQP_1_0,
        b"\x00\x00\x00\x11\x02\x00\x00\x00\x00\x53\x10\xc0\x04\x01\xa1\x01\x78",
        b"\x00\x00\x00\x12\x02\x00\x00\x00\x00\x53\x11\xc0\x05\x04\x40\x43\x43\x43",
    ] {
        c.receive(input, &Guest, &mut sessions, &mut out)?;
    }
    let attach = if plain {
        b"\0\0\0\x2d\x02\0\0\0\0\x53\x12\xc0\x20\x0a\xa1\x01L\x43\x42\x40\x40\x40\0\x53\x29\xc0\x0f\x01\xa1\x0cplain%2Fname\x40\x40\x43"
    } else if exchange {
        b"\0\0\0\x2d\x02\0\0\0\0\x53\x12\xc0\x20\x0a\xa1\x01L\x43\x42\x40\x40\x40\0\x53\x29\xc0\x0f\x01\xa1\x0c/exchanges/x\x40\x40\x43"
    } else {
        b"\0\0\0\x2d\x02\0\0\0\0\x53\x12\xc0\x20\x0a\xa1\x01L\x43\x42\x40\x40\x40\0\x53\x29\xc0\x0f\x01\xa1\x0c/queues/work\x40\x40\x43"
    };
    let Some(Action::Lookup(index)) = c.link(
        black_box(attach),
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?
    else {
        return Err(Error::Sequence);
    };
    let mut bytes = links[index].as_mut().ok_or(Error::Sequence)?.attached(
        &sessions,
        Some(1),
        black_box(&mut out),
    )?;
    let transfer: &[u8] = if fragmented {
        let first=b"\x00\x00\x00\x18\x02\x00\x00\x00\x00\x53\x14\xc0\x09\x06\x43\x43\xa0\x01\x74\x43\x40\x41\x00\x53";
        let echo=b"\x00\x00\x00\x1c\x02\x00\x00\x00\x00\x53\x13\xc0\x0f\x0a\x43\x52\x7f\x52\x01\x52\x7e\x43\x52\x01\x43\x40\x42\x41";
        for frame in [&first[..], &echo[..]] {
            let Some(Action::Reply(n)) = c.link(
                black_box(frame),
                &mut sessions,
                &mut links,
                &mut pool,
                black_box(&mut out),
            )?
            else {
                return Err(Error::Sequence);
            };
            bytes += n;
        }
        b"\x00\x00\x00\x15\x02\x00\x00\x00\x00\x53\x14\xc0\x02\x01\x43\x75\xa0\x03\x61\x62\x63"
    } else {
        b"\x00\x00\x00\x1c\x02\x00\x00\x00\x00\x53\x14\xc0\x07\x04\x43\x43\xa0\x01\x74\x43\x00\x53\x75\xa0\x03\x61\x62\x63"
    };
    let Some(Action::Publish {
        index,
        length,
        properties,
    }) = c.link(
        black_box(transfer),
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?
    else {
        return Err(Error::Sequence);
    };
    let link = links[index].as_mut().ok_or(Error::Sequence)?;
    if exchange {
        use amqp_sql_protocol::amqp10::Payloads;
        let (token, publish) = link.take_exchange(&mut pool, length, &out[..properties])?;
        black_box(publish);
        pool.release(token);
    } else {
        black_box(link.payload(&mut pool, transfer, length)?);
    }
    link.discard(&mut pool);
    Ok(bytes + link.published(&sessions, Outcome::Accepted, black_box(&mut out))?)
}
#[path = "../tests/support/receiver.rs"]
mod receiver;
#[library_benchmark]
#[bench::timeout(32, false, false)]
#[bench::short(16, false, false)]
#[bench::multiple(4096, false, false)]
#[bench::presettled(4096, true, false)]
#[bench::direct(16, true, true)]
#[bench::priority(16, false, true)]
fn receive(length: usize, settled: bool, priority: bool) -> Result<usize, Error> {
    receive_case(length, settled, priority, None)
}

#[library_benchmark]
#[bench::headers(include_bytes!("../../../fuzz/corpus/amqp10/selector-headers"))]
#[bench::floating(include_bytes!("../../../fuzz/corpus/amqp10/selector-floating"))]
#[bench::arithmetic(include_bytes!("../../../fuzz/corpus/amqp10/selector-arithmetic"))]
#[bench::pattern(include_bytes!("../../../fuzz/corpus/amqp10/selector-pattern"))]
#[bench::fields(include_bytes!("../../../fuzz/corpus/amqp10/selector-fields"))]
#[bench::combined(include_bytes!("../../../fuzz/corpus/amqp10/selector-expression"))]
#[bench::nested(include_bytes!("../../../fuzz/corpus/amqp10/selector-constant"))]
fn selector_program(expression: &[u8]) -> Result<usize, Error> {
    let mut out = [0; 255];
    Ok(black_box(amqp_sql_protocol::amqp10::compile_selector(
        black_box(expression),
        &mut out,
    )?)
    .len())
}

#[library_benchmark]
fn stream_selector() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!(
            "../../../fuzz/corpus/amqp10/stream-selector"
        )),
    )
}

#[library_benchmark]
fn stream_receiver() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!("../../../fuzz/corpus/amqp10/stream-offset")),
    )
}

#[library_benchmark]
fn expression_filters() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!(
            "../../../fuzz/corpus/amqp10/expression-filters"
        )),
    )
}

#[library_benchmark]
fn selector_receiver() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!("../../../fuzz/corpus/amqp10/selector")),
    )
}

#[library_benchmark]
fn filtered_receiver() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!("../../../fuzz/corpus/amqp10/exact")),
    )
}

#[library_benchmark]
fn topic_receiver() -> Result<usize, Error> {
    receive_case(
        16,
        false,
        false,
        Some(include_bytes!("../../../fuzz/corpus/amqp10/topic-filter")),
    )
}

fn receive_case(
    length: usize,
    settled: bool,
    priority: bool,
    filtered: Option<&[u8]>,
) -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let mut pool = payloads::Pool::<4096>::new();
    let (mut c, _) = Connection::start(4096, 4, 8, &mut out)?;
    let init = b"\0\0\0\x23\x02\x01\0\0\0\x53\x41\xc0\x16\x02\xa3\x05PLAIN\xa0\x0c\0guest\0guest";
    let open = b"\0\0\0\x11\x02\0\0\0\0\x53\x10\xc0\x04\x01\xa1\x01x";
    let begin = b"\0\0\0\x12\x02\0\0\0\0\x53\x11\xc0\x05\x04\x40\x43\x43\x43";
    for input in [&init[..], &AMQP_1_0, open, begin] {
        c.receive(input, &Guest, &mut sessions, &mut out)?;
    }
    c.link(
        if let Some(source)=filtered { &source[78..78 + c.input_size(&source[78..86])?] } else if settled && priority {receiver::DIRECT}else if settled {
            receiver::SETTLED
        } else if priority {
            b"\x00\x00\x00\x4b\x02\x00\x00\x00\x00\x53\x12\xc0\x3e\x0e\xa1\x01\x52\x43\x41\x40\x40\x00\x53\x28\xc0\x0f\x01\xa1\x0c\x2f\x71\x75\x65\x75\x65\x73\x2f\x77\x6f\x72\x6b\x40\x40\x40\x40\x40\x40\x40\xc1\x19\x02\xa3\x11\x72\x61\x62\x62\x69\x74\x6d\x71\x3a\x70\x72\x69\x6f\x72\x69\x74\x79\x71\x00\x00\x03\xe8"
        } else {
            receiver::SOURCE
        },
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    if link.direct_reply() {
        link.reply_address(black_box(
            b"amq.rabbitmq.reply-to.00000000-0000-0000-0000-000000000001",
        ))?;
    }
    if matches!(
        link.source_filter(),
        Some((amqp_sql_protocol::amqp10::FilterKind::Expressions, _))
    ) {
        black_box(link.predicate(&mut [0; 255])?);
    }
    if let Some((_, pos)) = link.stream_position()? {
        link.delivery_metadata(None, None, Some(pos))?;
    }
    link.subscribed(None, &mut out)?;
    c.link(
        receiver::CREDIT,
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?;
    let data = [1; 4096];
    let message = amqp_sql_protocol::amqp091::Message {
        properties: b"\x80\x80\x0atext/plain\x02id",
        body: &data[..length],
    };
    let mut bytes = 0;
    if settled {
        links[0]
            .as_ref()
            .ok_or(Error::Sequence)?
            .check_message(black_box(&message), false)?;
    }
    for _ in 0..10 {
        let (n, done) = links[0].as_mut().ok_or(Error::Sequence)?.send(
            &mut sessions,
            black_box(&message),
            false,
            black_box(&mut out),
        )?;
        bytes += n;
        if done {
            break;
        }
    }
    if settled {
        return Ok(bytes);
    }
    if length == 32 {
        return links[0]
            .as_mut()
            .ok_or(Error::Sequence)?
            .released(black_box(&mut out));
    }
    let action = c
        .link(
            receiver::ACCEPT,
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )?
        .ok_or(Error::Sequence)?;
    amqp_sql_protocol::amqp10::Link::committed(&mut links, action, &mut out)?;
    Ok(bytes)
}
#[library_benchmark]
fn metadata() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (body,n)=amqp_sql_protocol::amqp10::decode_message(black_box(b"\x00Sp\xc0\x04\x02AP\x07\x00Ss\xc0\x05\x01\xa1\x02id\x00St\xc1\x13\x02\xa1\x0btraceparent\xa1\x03abc\x00Su\xa0\x01x"),black_box(&mut out))?;
    Ok(body + n)
}
#[library_benchmark]
fn absolute_expiry() -> Result<Option<i64>, Error> {
    let mut out = [0; 512];
    let input = b"\0Ss\xc0\x12\x09@@@@@@@@\x83\0\0\x01\x8b\xcf\xe5\x68\x7b\0Su\xa0\0";
    let (_, _, absolute) =
        amqp_sql_protocol::amqp10::decode_with_expiry(black_box(input), black_box(&mut out))?;
    Ok(absolute)
}
#[library_benchmark]
fn distribution() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (_, n) = amqp_sql_protocol::amqp10::decode_message(
        black_box(b"\0Sr\xc1\x0f\x02\xa3\x04x-cc\xc0\x06\x01\xa1\x03foo\0Su\xa0\0"),
        black_box(&mut out),
    )?;
    Ok(n)
}
#[library_benchmark]
fn foreign_discharge() -> Result<amqp_sql_protocol::amqp10::Command, Error> {
    amqp_sql_protocol::amqp10::command(black_box(include_bytes!(
        "../../../fuzz/corpus/amqp10/foreign-discharge"
    )))
}
#[library_benchmark]
fn local_discharge() -> Result<amqp_sql_protocol::amqp10::Command, Error> {
    amqp_sql_protocol::amqp10::command(black_box(
        b"\0SpE\0SsE\0Sw\0S2\xc0\x0c\x02\xa0\x08abcdefghB",
    ))
}
#[library_benchmark]
fn management_drain() -> Result<usize, Error> {
    link_cycle::<8, 2>(include_bytes!(
        "../../../fuzz/corpus/amqp10/management-drain"
    ))
}

#[library_benchmark]
fn management_fragments() -> Result<usize, Error> {
    fragmented_response::<false>()
}

#[library_benchmark]
fn management_max_response() -> Result<usize, Error> {
    fragmented_response::<true>()
}

fn fragmented_response<const MAXIMUM: bool>() -> Result<usize, Error> {
    use amqp_sql_protocol::amqp10::management;
    let mut out = [0; 4224];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 2];
    let mut pool = payloads::Pool::<4096>::new();
    let (_, n) =
        management_pair::request(&Guest, 512, &mut sessions, &mut links, &mut pool, &mut out)?;
    let n = if MAXIMUM { 3800 } else { n };
    let mut frames = [0; 4224];
    let first = management::complete(
        0,
        &out[..n],
        &mut links,
        &mut sessions,
        &mut pool,
        &mut frames,
    )?;
    assert_eq!(first, 512);
    sessions[0].incoming_window = 8;
    let (last, cursor) = management::resume(0, &mut links, &mut sessions, &mut pool, &mut frames)?;
    assert_eq!(cursor, Some(1));
    if MAXIMUM {
        assert_eq!(sessions[0].next_outgoing, 8);
        assert_eq!(first + last, 4041);
    }
    assert!(!pool.occupied);
    Ok(first + last)
}

#[library_benchmark]
fn management_queue() -> Result<usize, Error> {
    use amqp_sql_protocol::amqp10::management;
    let data=b"\0Ss\xc0\x1c\x05\x53\x01\x40\xa1\x0c/queues/work\xa1\x03PUT\xa1\x03$me\0Sw\xc1\x25\x02\xa1\x09arguments\xc1\x17\x02\xa1\x0cx-queue-type\xa1\x06quorum";
    let mut scratch = [0; 512];
    let request = management::decode(black_box(data), &mut scratch)?;
    if !matches!(request.operation,management::Operation::Declare(d) if d.quorum) {
        return Err(Error::Encoding);
    }
    request.response(200, 12, 2, 3, black_box(&mut [0; 512]))
}

#[library_benchmark]
fn management_queue_array() -> Result<usize, Error> {
    use amqp_sql_protocol::amqp10::management;
    let mut scratch = [0; 512];
    let request = management::decode(
        black_box(include_bytes!(
            "../../../fuzz/corpus/management/queue-array"
        )),
        &mut scratch,
    )?;
    if !matches!(request.operation, management::Operation::Declare(_)) {
        return Err(Error::Encoding);
    }
    request.response(200, 0, 0, 0, black_box(&mut [0; 512]))
}

#[library_benchmark]
fn management_binding() -> Result<usize, Error> {
    use amqp_sql_protocol::amqp10::management;
    let mut scratch = [0; 512];
    let request = management::decode(
        black_box(include_bytes!("../../../fuzz/corpus/management/binding")),
        &mut scratch,
    )?;
    if !matches!(request.operation, management::Operation::Topology(_)) {
        return Err(Error::Encoding);
    }
    request.response(200, 0, 0, 0, black_box(&mut [0; 512]))
}

#[library_benchmark]
fn management_locations() -> Result<usize, Error> {
    use amqp_sql_protocol::amqp10::management;
    let mut scratch = [0; 512];
    let mut request = management::decode(
        black_box(include_bytes!("../../../fuzz/corpus/management/lookup")),
        &mut scratch,
    )?;
    request.bindings(black_box(b"\0\x0e\x05colorS\0\0\0\x03red"))?;
    request.response(200, 0, 0, 0, black_box(&mut [0; 512]))
}

#[library_benchmark]
fn management_info() -> Result<usize, Error> {
    amqp_sql_protocol::amqp10::management::stored_arguments(
        black_box(b"\x01\0\x1f\0\0\0\x03"),
        true,
        1000,
        Some(b""),
        Some(b"sink"),
        black_box(&mut [0; 512]),
    )
}

#[library_benchmark]
fn typed_body() -> Result<(), Error> {
    amqp_sql_protocol::amqp10::validate_body(black_box(include_bytes!(
        "../../../fuzz/corpus/amqp10/body-sequence"
    )))
}

#[library_benchmark]
fn creation_time() -> Result<(usize, usize), Error> {
    amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/creation-time")),
        black_box(&mut [0; 512]),
    )
}

#[library_benchmark]
fn binary_value() -> Result<(usize, usize), Error> {
    amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/binary-value")),
        black_box(&mut [0; 512]),
    )
}

#[library_benchmark]
fn first_acquirer() -> Result<(usize, usize), Error> {
    amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/first-acquirer")),
        black_box(&mut [0; 512]),
    )
}

#[library_benchmark]
fn absent_body() -> Result<(usize, usize), Error> {
    amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/body-absent")),
        black_box(&mut [0; 512]),
    )
}

#[library_benchmark]
fn identifiers() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (_, n) = amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/ids")),
        black_box(&mut out),
    )?;
    Ok(n)
}

#[library_benchmark]
fn addresses() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (_, n) = amqp_sql_protocol::amqp10::decode_message(
        black_box(include_bytes!("../../../fuzz/corpus/amqp10/addresses")),
        black_box(&mut out),
    )?;
    Ok(n)
}

library_benchmark_group!(
    name = transport,
    benchmarks = [
        negotiate,
        oversized_frame,
        reject_session,
        unknown_flow_handle,
        flow_advance,
        flow_unsent,
        coordinator_error,
        unsettled_range,
        window_request,
        early_settlement,
        acquisition,
        filtered_acquisition,
        default_outcome,
        undeliverable_here,
        modified_annotations,
        quorum_activity,
        suspended_receiver,
        receiver_replay,
        receiver_progress,
        receiver_interrupted,
        terminal_receiver,
        dynamic_queues,
        session_move,
        source_expiry,
        durable_source,
        stream_window,
        work_window,
        stream_acquisition,
        durable_target,
        durable_exchange,
        durable_outcomes,
        transaction_outcomes,
        lifetime_policy,
        distribution_modes,
        anonymous_relay,
        publisher_burst,
        publisher_pressure,
        publisher_recovery,
        unsettled_publisher,
        replay_fragments,
        dynamic_recovery,
        publisher_second,
        invalid_disposition,
        duplicate_tag,
        presettled_burst,
        handle_in_use,
        declined_credit,
        directional_handles,
        link_name_conflict,
        publish,
        receive,
        filtered_receiver,
        expression_filters,
        selector_receiver,
        stream_receiver,
        stream_selector,
        selector_program,
        topic_receiver,
        metadata,
        absolute_expiry,
        local_discharge,
        foreign_discharge,
        anonymous_login,
        direct_open,
        small_frame_open,
        management_drain,
        management_fragments,
        management_max_response,
        management_queue,
        management_queue_array,
        management_binding,
        management_locations,
        management_info,
        typed_body,
        creation_time,
        binary_value,
        first_acquirer,
        absent_body,
        identifiers,
        addresses,
        distribution
    ]
);
main!(library_benchmark_groups = transport);
