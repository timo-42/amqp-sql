#![no_main]
#[path = "../../crates/protocol/tests/support/payloads.rs"]
mod payloads;
use amqp_sql_protocol::{
    AMQP_1_0, Access,
    amqp10::{
        Action, Connection, FilterKind, Link, Outcome, Phase, Session, compile_selector, size,
    },
};
use libfuzzer_sys::fuzz_target;
struct Guest;
impl Access for Guest {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32> {
        (user == b"guest" && password == b"guest").then_some(1)
    }
    fn authorize(&self, user: u32, host: &[u8]) -> bool {
        user == 1 && host == b"/"
    }
}

fn check_predicates(mut ops: &[u8], ascii: bool) {
    let name = |s: &[u8]| {
        !s.is_empty()
            && if ascii {
                s.is_ascii()
            } else {
                core::str::from_utf8(s).is_ok()
            }
    };
    let mut depth = 0usize;
    let mut numbers = 0usize;
    for _ in 0..250 {
        let Some((&op, tail)) = ops.split_first() else {
            break;
        };
        ops = tail;
        match op {
            b'D' | b'N' | b'X' | b'~' | b'+' | b'-' | b'*' | b'/' => {
                match op {
                    b'D' => {
                        let n = usize::from(ops[0]);
                        assert!(name(&ops[1..1 + n]));
                        ops = &ops[1 + n..];
                        numbers += 1;
                    }
                    b'N' | b'X' => {
                        if op == b'X' {
                            assert!(f64::from_be_bytes(ops[..8].try_into().unwrap()).is_finite());
                        }
                        ops = &ops[8..];
                        numbers += 1;
                    }
                    b'~' => {}
                    _ => numbers = numbers.checked_sub(1).unwrap(),
                }
                assert!((1..=64).contains(&numbers));
                continue;
            }
            b'q' | b'l' | b'g' | b'm' | b'M' | b'R' => {
                assert_eq!(numbers, if op == b'R' { 3 } else { 2 });
                numbers = 0;
                depth += 1;
                assert!(depth <= 64);
                continue;
            }
            _ => assert_eq!(numbers, 0),
        }
        if matches!(op, b'!' | b'&' | b'|') {
            depth = depth.checked_sub(usize::from(op != b'!')).unwrap();
        } else {
            depth += 1;
            if !matches!(op, b'T' | b'F') {
                let key_size = usize::from(ops[0]);
                assert!(name(&ops[1..1 + key_size]));
                ops = &ops[1 + key_size..];
                let size = match op {
                    b'B' => 16,
                    b'S' | b'I' | b'W' => 1 + usize::from(ops[0]),
                    b'Z' | b'P' | b't' | b'f' => 0,
                    b'=' | b'<' | b'>' | b'L' | b'G' => 8,
                    _ => unreachable!(),
                };
                ops = &ops[size..];
            }
        }
        assert!((1..=64).contains(&depth));
    }
    assert!(ops.is_empty());
    assert_eq!(numbers, 0);
    assert_eq!(depth, 1);
}

fuzz_target!(|input: &[u8]| {
    let mut out = [0; 512];
    use amqp_sql_protocol::amqp10::{decode_message, validate_body};
    if !input.is_empty() && validate_body(input).is_ok() {
        assert!(decode_message(input, &mut out).is_ok());
    }
    let _ = amqp_sql_protocol::amqp10::command(input);
    if let Ok((length, n, absolute)) =
        amqp_sql_protocol::amqp10::decode_with_expiry(input, &mut out)
    {
        assert!(absolute.is_none_or(|ms| (0..(1i64 << 53)).contains(&ms)));
        assert_eq!(
            amqp_sql_protocol::amqp10::decode_message(input, &mut out).is_ok(),
            absolute.is_none()
        );
        if let Some(raw) = input
            .strip_prefix(b"\0Ss\xc0\x13\x0a@@@@@@@@@\x83")
            .and_then(|tail| tail.first_chunk::<8>())
        {
            let ms = i64::from_be_bytes(*raw);
            assert_eq!(out[1] & 64 != 0, ms >= 0);
            if ms < 0 || ms % 1000 != 0 {
                assert!(out[..n].windows(21).any(|s| s == b"x-amqp-creation-timeL"));
                assert!(out[..n].windows(8).any(|s| s == raw));
            }
        }
        if out[1] & 0x20 == 0 && input.starts_with(b"\0Sw") {
            assert_eq!(&out[..n], b"\x20\0\0\0\0\x16\x13x-amqp-binary-valuet\x01");
        }
        assert!(length <= input.len());
        if out[1] & 0x20 != 0 {
            assert!(!input.is_empty());
            validate_body(&input[input.len() - length..]).unwrap();
        }
        let keys = amqp_sql_protocol::amqp091::distribution::visible_keys(b"", &out[..n]).unwrap();
        assert!(keys.len() <= 17);
        amqp_sql_protocol::amqp091::publish::validate_properties(&out[..n]).unwrap();
    }
    if let Ok(program) = compile_selector(input, &mut [0; 255]) {
        assert!(program.starts_with(b"\xffJMS"));
        assert!((5..=255).contains(&program.len()));
        if program[4] == 2 {
            check_predicates(&program[5..], true);
        } else {
            assert!(program[4] <= 1);
            let mut items = &program[5..];
            for _ in 0..85 {
                let Some((&size, rest)) = items.split_first() else {
                    break;
                };
                let (literal, tail) = rest.split_at(usize::from(size));
                assert!(core::str::from_utf8(literal).is_ok());
                items = tail;
            }
            assert!(items.is_empty());
        }
    }
    let mut out = [0; 4224];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 8];
    let guest = core::num::NonZeroU32::MIN;
    let (mut c, mut data) = if let Some(frames) = input.strip_prefix(&AMQP_1_0) {
        let (direct, n) = Connection::start_direct(4096, 4, 8, guest, &mut out).unwrap();
        assert_eq!(&out[..n], AMQP_1_0);
        (direct, frames)
    } else {
        (
            Connection::start_with_anonymous(4096, 4, 8, Some(guest), &mut out)
                .unwrap()
                .0,
            input,
        )
    };
    for _ in 0..64 {
        let Some(header) = data.get(..8) else {
            break;
        };
        let Ok(total) = c.input_size(header) else {
            if c.phase() == Phase::Ready {
                let n = c.framing_error(&mut out).unwrap();
                assert!(out[..n].ends_with(b"amqp:connection:framing-error"));
                assert_eq!(c.phase(), Phase::Done);
            }
            break;
        };
        assert!((8..=4096).contains(&total));
        let Some((frame, rest)) = data.split_at_checked(total) else {
            break;
        };
        let before = c.phase();
        let Ok(action) = c.link(frame, &mut sessions, &mut links, &mut pool, &mut out) else {
            break;
        };
        if let Some(Action::Subscribe(i) | Action::Lookup(i)) = action
            && let Some(link) = links[i].as_mut()
            && link.dynamic()
        {
            link.assign_dynamic(1, 1).unwrap();
            assert!(link.node().starts_with(b"amq.dyn-"));
            assert!(link.assign_dynamic(1, 2).is_err());
        }
        if let Some(Action::Settle {
            annotations,
            requeue,
            ..
        }) = action
            && annotations > 0
        {
            assert!(requeue && annotations <= 4076);
            let block = &out[..usize::from(annotations)];
            assert!(block.starts_with(&[0x20, 0]));
            amqp_sql_protocol::amqp091::publish::validate_properties(block).unwrap();
        }
        let result = match action {
            None => c.receive(frame, &Guest, &mut sessions, &mut out),
            Some(Action::Reply(n) | Action::Forget { length: n, .. }) => Ok(n),
            // Eight links produce at most 320 bytes of Flow frames.
            Some(Action::MoreCredit { .. }) => unreachable!(),
            Some(Action::AnnotationLimit(index)) => {
                assert!(links[index].is_some());
                break;
            }
            Some(Action::End { channel, length }) => {
                assert_eq!(sessions[usize::from(channel)].ending, Some(0));
                if frame.get(8..11) == Some(b"\0S\x15") {
                    assert!(links.iter().flatten().all(|link| link.channel() != channel));
                }
                c.arm_end(&mut sessions, channel, 123).unwrap();
                assert_eq!(c.take_session_change(), Some((channel, false)));
                assert_eq!(out[10], 0x17);
                Ok(length)
            }
            Some(Action::Manage { index, length }) => {
                use amqp_sql_protocol::amqp10::management;
                let mut scratch = [0; 4096];
                let mut response = [0; 3800];
                let payload = links[index]
                    .as_ref()
                    .unwrap()
                    .payload(&mut pool, &[], length)
                    .unwrap();
                let req = management::decode(payload, &mut scratch).unwrap();
                let Ok(n) = req.response(200, 0, 0, 0, &mut response) else {
                    break;
                };
                if management::capacity(&links, index, c.peer_frame()).is_ok_and(|v| v >= n) {
                    management::complete(
                        index,
                        &response[..n],
                        &mut links,
                        &mut sessions,
                        &mut pool,
                        &mut out,
                    )
                } else {
                    break;
                }
            }
            Some(Action::Subscribe(i)) => {
                let link = links[i].as_mut().unwrap();
                if link.durable_source() {
                    assert!(!c.container_id().is_empty() && !link.link_name().is_empty());
                    assert!(link.source_config(&mut [0; 336]).unwrap().len() >= 17);
                }
                if link.stream_recovery() {
                    let work = link.stream_position().unwrap().is_none()
                        && (rest.starts_with(b"WQ") || input.ends_with(b"WQ"));
                    let seed = if work {
                        include_bytes!("../corpus/amqp10/work-claims")
                    } else {
                        include_bytes!("../corpus/amqp10/stream-offsets")
                    };
                    let stored = if rest.windows(6).take(64).any(|w| w == b"txn-id") {
                        &[][..]
                    } else {
                        rest.strip_prefix(if work { b"WQ" } else { b"DB" })
                            .unwrap_or(&seed[seed.len() - 64..])
                    };
                    let Ok(offsets) = link.restore_window(stored, work) else {
                        break;
                    };
                    assert_eq!(offsets.iter().flatten().count() * 8, stored.len());
                    assert!(offsets.iter().flatten().is_sorted());
                    assert!(offsets.iter().flatten().all(|n| *n >= i64::from(work)));
                    assert_eq!(link.work_window(), work);
                }
                if let Some((_, pos)) = link.stream_position().unwrap() {
                    assert!(pos >= 0);
                    if let Some(predicate) = link.subject_filter() {
                        assert!(predicate.len() <= 255);
                        assert!(!matches!(
                            link.source_filter(),
                            Some((FilterKind::Stream, _))
                        ));
                    }
                    link.delivery_metadata(None, None, Some(pos)).unwrap();
                }
                if let Some((FilterKind::Selector, expression)) = link.source_filter() {
                    compile_selector(expression, &mut [0; 255]).unwrap();
                }
                if let Some((FilterKind::Expressions, _)) = link.source_filter() {
                    let mut buf = [0; 255];
                    let (kind, program) = link.predicate(&mut buf).unwrap().unwrap();
                    assert_eq!(kind, FilterKind::Topic);
                    check_predicates(program.strip_prefix(b"\xffJMS\x02").unwrap(), false);
                }
                if link.direct_reply() {
                    assert!(link.presettled());
                    link.reply_address(
                        b"amq.rabbitmq.reply-to.00000000-0000-0000-0000-000000000001",
                    )
                    .unwrap();
                }
                link.subscribed(None, &mut out)
            }
            Some(Action::Acquire { index, id, echo }) => {
                let link = links[index].as_mut().unwrap();
                let n = link.acquire(id, echo, &sessions, &mut out);
                assert_eq!(link.acquisition(), Some(id));
                n
            }
            Some(Action::Control { index, command }) => {
                use amqp_sql_protocol::amqp10::Command;
                let result = match command {
                    Command::Declare => Ok(Some(1)),
                    Command::Discharge { id: 1, .. } => Ok(None),
                    Command::Discharge { .. } => Err(b"amqp:transaction:unknown-id".as_slice()),
                };
                links[index]
                    .as_mut()
                    .unwrap()
                    .controlled(&sessions, result, &mut out)
            }
            Some(Action::Settle {
                transaction: Some(_),
                index,
                reply,
                first,
                last,
                ..
            }) => {
                let link = links[index].as_mut().unwrap();
                let slot = link.matching(first, last).next().unwrap();
                if link.acquisition().is_some() {
                    link.clear_acquisition();
                    link.rollback_acquisition(slot, !reply, &mut sessions, &mut out)
                        .map(|(n, _)| n)
                } else {
                    link.discharge_slot(slot, reply, &mut out)
                }
            }
            Some(mut action @ Action::Settle { .. }) => {
                let mut n = None;
                for _ in 0..links.len() * Link::MAX_UNSETTLED {
                    action = Link::committed(&mut links, action, &mut out).unwrap();
                    if let Action::Reply(len) = action {
                        n = Some(len);
                        break;
                    }
                }
                Ok(n.unwrap())
            }
            Some(Action::Lookup(i)) => {
                let link = links[i].as_mut().unwrap();
                assert_eq!(link.node().is_empty(), link.relay());
                assert!(!link.node().contains(&0));
                if link.durable_target() {
                    assert!(!c.container_id().is_empty() && !link.link_name().is_empty());
                    assert!(!link.tracks_dynamic());
                    let mut buf = [0; 259];
                    let config = link.target_settings(&mut buf).unwrap();
                    assert_eq!(config.len() > 3, link.is_exchange());
                    if link.is_exchange() {
                        assert_eq!(config[3] == 1, link.fixed_routing_key().is_some());
                        assert_eq!(&config[4..], link.fixed_routing_key().unwrap_or_default());
                    }
                    assert!(matches!(
                        link.target_config(),
                        [1, 0..=2, 0..=1] | [2, 0 | 2, 1]
                    ));
                }
                if link.plain_queue() {
                    assert!(!link.is_exchange());
                    assert!(!link.node().contains(&b'/'));
                    assert!(!link.node().starts_with(b"amq."));
                    assert!(core::str::from_utf8(link.node()).is_ok());
                }
                if link.durable_outcomes() {
                    let stored = rest.strip_prefix(b"DB").unwrap_or_else(|| {
                        let seed = include_bytes!("../corpus/amqp10/outcome-storage");
                        &seed[seed.len() - 272..]
                    });
                    link.recover_target(
                        &sessions,
                        1,
                        stored,
                        c.peer_frame() as usize,
                        None,
                        &mut out,
                    )
                } else {
                    link.attached(&sessions, Some(1), &mut out)
                }
            }
            Some(Action::Publish {
                index,
                length,
                properties,
            }) => {
                let link = links[index].as_mut().unwrap();
                assert_eq!(
                    link.payload(&mut pool, frame, length).unwrap().len(),
                    length
                );
                let invalid = link.relay() && link.node().is_empty();
                if link.relay() {
                    assert_eq!(link.target_id(), 0);
                    assert!(link.resolve_relay(0).is_err());
                    assert_eq!(link.resolve_relay(1).is_err(), invalid);
                }
                if link.is_exchange() && !invalid {
                    use amqp_sql_protocol::amqp10::Payloads;
                    let (token, publish) = link
                        .take_exchange(&mut pool, length, &out[..properties])
                        .unwrap();
                    assert_eq!(publish.exchange(), link.node());
                    assert_eq!(publish.key(), link.routing_key());
                    let m = publish.message(pool.bytes(token).unwrap()).unwrap();
                    assert_eq!(m.properties, &out[..properties]);
                    assert_eq!(m.body.len(), length);
                    pool.release(token);
                }
                link.discard(&mut pool);
                if link.durable_outcomes() {
                    let mut records = [0; 272];
                    if link.needs_outcome_command() {
                        link.reserve_outcomes(0).unwrap();
                        assert!(link.reserve_outcomes(0).is_err());
                    }
                    let n = link.outcome_snapshot(true, &mut records).unwrap();
                    assert!(n == 0 || records[n - 1] == 0);
                }
                if invalid {
                    link.deny_transfer(&sessions, &mut out)
                } else {
                    link.published(&sessions, Outcome::Accepted, &mut out)
                }
            }
        };
        let result = match result {
            Err(amqp_sql_protocol::amqp10::Error::Encoding)
                if matches!(before, Phase::Open | Phase::Ready) =>
            {
                c.decode_error(&mut out)
            }
            result => result,
        };
        let Ok(n) = result else {
            break;
        };
        if before == Phase::Open && c.phase() == Phase::Ready {
            // A second transport should accept the complete Open, including
            // the symbol-keyed connection properties, at minimum capacity.
            let mut response = [0; 512];
            let (mut peer, _) = Connection::start_direct(4096, 4, 8, guest, &mut response).unwrap();
            let len = peer
                .receive(&out[..n], &Guest, &mut [], &mut response)
                .unwrap();
            assert_eq!(peer.phase(), Phase::Ready);
            assert_eq!(&response[..len], &out[..n]);
            let maximum = 4096u32;
            assert_eq!(&out[..n][26..30], &maximum.to_be_bytes());
            let mut prefix = [0, 0, 0, 0, 2, 0, 0, 0];
            prefix[..4].copy_from_slice(&(maximum + 1).to_be_bytes());
            assert!(c.input_size(&prefix).is_err());
        }
        if let Some((channel, opening)) = c.take_session_change() {
            assert_eq!(sessions[usize::from(channel)].remote.is_some(), opening);
            if opening && input.last().is_some_and(|b| b & 1 == 1) {
                let mut rejection = [0; 512];
                let end =
                    Connection::reject_session(&mut sessions, channel, 1, &mut rejection).unwrap();
                assert_eq!(size(&rejection[..end], false, 512, 3).unwrap(), end);
                assert!(
                    Connection::reject_session(&mut sessions, channel, 2, &mut rejection).is_err()
                );
            }
        }
        if before == Phase::Header {
            assert_eq!(frame, AMQP_1_0);
            assert_eq!(&out[..n], AMQP_1_0);
        } else {
            let mut replies = &out[..n];
            for _ in 0..10 {
                if replies.is_empty() {
                    break;
                }
                let limit = if before == Phase::Ready {
                    c.peer_frame()
                } else {
                    512
                };
                let len = size(replies, before == Phase::Init, limit, 3).unwrap();
                replies = &replies[len..];
            }
            assert!(replies.is_empty());
        }
        if links.iter().flatten().any(Link::pending_response) {
            let Ok((n, pending)) = amqp_sql_protocol::amqp10::management::resume(
                0,
                &mut links,
                &mut sessions,
                &mut pool,
                &mut out,
            ) else {
                break;
            };
            assert!(pending.is_some());
            if n > 0 {
                assert_eq!(out[10], 0x14);
                assert!(size(&out[..n], false, c.peer_frame(), 3).unwrap() <= n);
            }
        }
        for link in links.iter_mut().flatten() {
            if link.checkpoint_due() {
                let mut records = [0; 272];
                let n = link.outcome_snapshot(false, &mut records).unwrap();
                assert!(n == 0 || matches!(records[n - 1], 0x24 | 0x26));
                link.checkpointed();
                assert!(!link.checkpoint_due());
                if link.outcome_command().is_some() {
                    assert_eq!(link.committed_outcomes(&mut records).unwrap(), n);
                    if rest.is_empty() || rest.first().is_some_and(|b| b & 1 != 0) {
                        link.resolve_publications(input.last().is_some_and(|b| b & 2 != 0));
                        assert!(link.outcome_command().is_none());
                    }
                }
            }
            let high = rest.first().is_some_and(|b| b & 2 != 0);
            let n = link.pressure(&sessions, high, 0, &mut out).unwrap();
            if n != 0 {
                assert_eq!(size(&out[..n], false, 512, 3).unwrap(), n);
                assert_eq!(out[10], 0x13);
                assert!(out[n - 1] <= if high { 0 } else { 8 });
            }
            assert_eq!(link.pressure(&sessions, high, 1, &mut out).unwrap(), 0);
            if link.interrupted_delivery() {
                assert!(link.suspended() && !link.presettled());
                assert!(link.replay_slot().is_none());
            }
            if link.suspended() {
                assert!(!link.writable(&sessions));
                link.arm(0);
                assert!(link.expired(30_000_000_000));
            }
            if link.needs_activity() {
                let active = match rest.last().copied().unwrap_or_default() % 3 {
                    0 => Some(false),
                    1 => Some(true),
                    _ => None,
                };
                let n = link.activity(&sessions, active, &mut out).unwrap();
                if n != 0 {
                    assert_eq!(size(&out[..n], false, 512, 3).unwrap(), n);
                    assert_eq!(out[10], 0x13);
                }
                assert_eq!(link.activity(&sessions, active, &mut out).unwrap(), 0);
            }
            if link.management() || !link.writable(&sessions) {
                continue;
            }
            if sessions[usize::from(link.channel())].incoming_window == 1 {
                assert!(link.last_credit(&sessions));
            }
            if let Some((slot, ..)) = link.resume_claim() {
                assert!(link.resume_committed(&mut sessions, slot, &mut []).is_err());
                let n = link
                    .resume_committed(&mut sessions, slot, &mut out)
                    .unwrap();
                assert_eq!(size(&out[..n], false, 512, 3).unwrap(), n);
                assert_eq!(out[10], 0x14);
                assert_eq!(out[n - 1], 0x41);
                continue;
            }
            // Mutations following a valid Flow also exercise the Basic decoder.
            for props in [rest, &[0, 0][..]] {
                let message = amqp_sql_protocol::amqp091::Message {
                    properties: props,
                    // Keep the body stable across continuation frames.
                    body: if input.last() == Some(&0x42) {
                        &[1; 600]
                    } else {
                        b"queue"
                    },
                };
                let prior = rest
                    .first_chunk::<4>()
                    .map_or(0, |v| u32::from_be_bytes(*v));
                if link.presettled() && link.check_message(&message, prior).is_err() {
                    continue;
                }
                let before = link.matching(0, u32::MAX).count();
                let new_claim = link.starting_claim();
                let replay = link.replay_slot();
                if link.stream_recovery()
                    && let Some(slot) = replay.or(new_claim)
                {
                    link.delivery_metadata(
                        None,
                        None,
                        Some(i64::try_from(slot).unwrap() + i64::from(link.work_window())),
                    )
                    .unwrap();
                }
                if let Ok((len, done)) = link.send(&mut sessions, &message, prior, &mut out[..512])
                {
                    assert_eq!(size(&out[..len], false, 512, 3).unwrap(), len);
                    assert_eq!(
                        link.matching(0, u32::MAX).count(),
                        before + usize::from(new_claim.is_some() || replay.is_some())
                    );
                    if link.stream_recovery()
                        && new_claim.is_some()
                        && let Some(id) = link.acquisition()
                    {
                        assert_eq!(&out[46..54], &id.to_be_bytes());
                        assert_eq!(out[54], 0x42);
                    }
                    if let Some(slot) = replay {
                        if link.stream_recovery() {
                            assert!(matches!(out[39], 0x41 | 0x42));
                        } else {
                            assert_eq!(out[35], 0x41);
                        }
                        assert!(link.matching(0, u32::MAX).any(|s| s == slot));
                    }
                    if !done {
                        assert!(link.starting_claim().is_none());
                    }
                    let slot = link.matching(0, u32::MAX).next();
                    if link.acquisition().is_none()
                        && prior & 1 != 0
                        && let Some(slot) = slot
                        && let Ok(n) = link.release_slot(slot, &mut out)
                    {
                        assert_eq!(size(&out[..n], false, 512, 3).unwrap(), n);
                        assert!(link.release_slot(slot, &mut out).is_err());
                    }
                    break;
                }
            }
        }
        for (i, s) in sessions.iter().enumerate() {
            if let Some(remote) = s.remote {
                assert!(remote < 4);
                let pending = s.next_outgoing.wrapping_sub(s.peer_next_incoming);
                assert!(pending.checked_add(s.incoming_window).is_some());
                assert!(
                    !sessions[..i]
                        .iter()
                        .any(|other| other.remote == Some(remote))
                );
            }
        }
        data = rest;
    }
    for link in links.iter_mut().flatten() {
        link.discard(&mut pool);
    }
    assert!(!pool.occupied);
});
