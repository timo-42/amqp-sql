//! Typical publish and maximum default frame (ADR 0015 B9).
#![allow(
    clippy::large_stack_arrays, // fixed benchmark buffers avoid allocator noise
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::amqp091::{Content, Error, Frame, Kind};
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};

const MAX: usize = 131_072;
static DATA: [u8; MAX] = [42; MAX];

#[library_benchmark]
#[bench::empty(0)]
#[bench::typical(1024)]
#[bench::full(MAX-8)]
fn publish(n: usize) -> Result<usize, Error> {
    let mut slot = [0; MAX];
    let mut wire = [0; MAX];
    let mut header = [0; 14];
    header[1] = 60;
    header[4..12].copy_from_slice(&(n as u64).to_be_bytes());
    let mut content = Content::new(1, &mut slot)?;
    for (kind, payload) in [(Kind::Header, header.as_slice()), (Kind::Body, &DATA[..n])] {
        if payload.is_empty() {
            break;
        }
        let size = Frame {
            kind,
            channel: 1,
            payload: black_box(payload),
        }
        .encode(&mut wire, 131_072)?;
        let (frame, _) =
            Frame::decode(black_box(&wire[..size]), 131_072)?.ok_or(Error::InvalidLength)?;
        content.push(frame)?;
    }
    Ok(black_box(content.message().ok_or(Error::UnexpectedFrame)?)
        .body
        .len())
}

use amqp_sql_protocol::amqp091::connection::{Access, Session, Tune};
struct Accounts;
impl Access for Accounts {
    fn authenticate(&self, _: &[u8], _: &[u8]) -> Option<u32> {
        Some(1)
    }
    fn authorize(&self, _: u32, _: &[u8]) -> bool {
        true
    }
}

#[library_benchmark]
#[bench::anonymous(true)]
#[bench::denied(false)]
fn anonymous_login(allowed: bool) -> Result<usize, Error> {
    let mut out = [0; 512];
    let id = if allowed {
        core::num::NonZeroU32::new(1)
    } else {
        None
    };
    let (mut session, n) = Session::start_with_anonymous(
        Tune {
            channels: 64,
            frame_max: 131_072,
            heartbeat: 60,
        },
        id,
        black_box(&mut out),
    )?;
    let wire = include_bytes!("../../../fuzz/corpus/connection/anonymous");
    let (frame, _) = Frame::decode(black_box(wire), 4096)?.ok_or(Error::InvalidLength)?;
    let len = session.receive(frame, &Accounts, &mut [false; 64], black_box(&mut out))?;
    Ok(n + len)
}

#[library_benchmark]
fn buffer_alarm() -> Result<usize, Error> {
    alarm::<false>()
}

#[library_benchmark]
fn database_alarm() -> Result<usize, Error> {
    alarm::<true>()
}

fn alarm<const DATABASE: bool>() -> Result<usize, Error> {
    let mut out = [0; 512];
    let (mut session, mut bytes) = Session::start(
        Tune {
            channels: 2,
            frame_max: 4096,
            heartbeat: 60,
        },
        &mut out,
    )?;
    let mut wire = &include_bytes!("../../../fuzz/corpus/connection/pressure")[..];
    let mut channels = [false; 2];
    for _ in 0..4 {
        let (frame, tail) = Frame::decode(wire, 4096)?.ok_or(Error::InvalidLength)?;
        bytes += session.receive(frame, &Accounts, &mut channels, &mut out)?;
        wire = tail;
    }
    session.publishing();
    for high in [true, true, false] {
        bytes += if DATABASE {
            let db = amqp_sql_protocol::amqp091::connection::database_pressure(
                false,
                16,
                black_box(if high { 1 } else { 16 }),
            );
            session.publisher_pressure(false, db, 1, black_box(&mut out))?
        } else {
            session.pressure(black_box(high), 1, black_box(&mut out))?
        };
    }
    Ok(bytes)
}

#[library_benchmark]
#[bench::invalid_frame(0, false)]
#[bench::ordinary(1, false)]
#[bench::all_channels(64, false)]
#[bench::update_secret(1, true)]
fn negotiate(count: u16, update: bool) -> Result<usize, Error> {
    let mut out = [0; 512];
    let mut channels = [false; 64];
    let (mut session, mut bytes) = Session::start(
        Tune {
            channels: 64,
            frame_max: 131_072,
            heartbeat: 60,
        },
        &mut out,
    )?;
    let login: &[u8] = b"\0\x0a\0\x0b\0\0\0\0\x05PLAIN\0\0\0\x04\0u\0p\x05en_US";
    for payload in [
        login,
        &[0, 10, 0, 31, 0, 64, 0, 0, 16, 0, 0, 1],
        &[0, 10, 0, 40, 1, b'/', 0, 1],
    ] {
        bytes += session.receive(
            Frame {
                kind: Kind::Method,
                channel: 0,
                payload: black_box(payload),
            },
            &Accounts,
            &mut channels,
            black_box(&mut out),
        )?;
    }
    if count == 0 {
        return session.frame_error(black_box(Error::UnknownType), black_box(&mut out));
    }
    if update {
        bytes += session.receive(
            Frame {
                kind: Kind::Method,
                channel: 0,
                payload: black_box(b"\0\x0a\0F\0\0\0\x03new\x05renew"),
            },
            &Accounts,
            &mut channels,
            black_box(&mut out),
        )?;
    }
    for channel in 1..=count {
        bytes += session.receive(
            Frame {
                kind: Kind::Method,
                channel,
                payload: black_box(&[0, 20, 0, 10, 0]),
            },
            &Accounts,
            &mut channels,
            black_box(&mut out),
        )?;
    }
    Ok(black_box(bytes))
}
#[library_benchmark]
#[bench::ordinary(4)]
#[bench::full(32_761)]
fn properties(count: usize) -> bool {
    let mut input = [0u8; MAX];
    input[..2].copy_from_slice(&[0x20, 0]);
    input[2..6].copy_from_slice(&u32::try_from(count * 4).unwrap_or_default().to_be_bytes());
    for cell in input[6..].chunks_exact_mut(4).take(count) {
        cell.copy_from_slice(&[1, b'k', b't', 1]);
    }
    black_box(
        amqp_sql_protocol::amqp091::publish::validate_properties(black_box(
            &input[..6 + count * 4],
        ))
        .is_ok(),
    )
}

#[library_benchmark]
#[bench::empty(0)]
#[bench::typical(12)]
#[bench::longest(255)]
fn basic_publish(length: u8) -> Option<usize> {
    let mut method = [0; 264];
    method[..8].copy_from_slice(&[0, 60, 0, 40, 0, 0, 0, length]);
    let publish = amqp_sql_protocol::amqp091::publish::Publish::decode(
        1,
        black_box(&method[..9 + usize::from(length)]),
    )
    .ok()?;
    let mut out = [0; 280];
    black_box(publish.returned(black_box(&mut out)).ok())
}
#[library_benchmark]
#[bench::ordinary(8)]
#[bench::longest(255)]
fn basic_get(length: u8) -> Option<usize> {
    use amqp_sql_protocol::amqp091::delivery::{Request, decode, get_ok};
    let mut method = [b'q'; 263];
    method[..7].copy_from_slice(&[0, 60, 0, 70, 0, 0, length]);
    let end = 7 + usize::from(length);
    method[end] = 0;
    let Request::Get { queue, .. } = decode(black_box(&method[..=end])).ok()? else {
        return None;
    };
    let mut out = [0; 544];
    black_box(get_ok(1, 1, false, b"", queue, 12, black_box(&mut out)).ok())
}

#[library_benchmark]
#[bench::ack(80)]
#[bench::reject(90)]
#[bench::nack(120)]
fn settle(method: u8) -> bool {
    black_box(
        amqp_sql_protocol::amqp091::delivery::decode(black_box(&[
            0, 60, 0, method, 0, 0, 0, 0, 0, 0, 0, 1, 1,
        ]))
        .is_ok(),
    )
}

#[library_benchmark]
#[bench::short(4)]
#[bench::maximum(255)]
fn consume(length: u8) -> Option<usize> {
    use amqp_sql_protocol::amqp091::delivery::{Subscription, deliver, subscription};
    let mut method = [0; 524];
    method[..7].copy_from_slice(&[0, 60, 0, 20, 0, 0, length]);
    let n = usize::from(length);
    method[7..7 + n].fill(b'q');
    method[7 + n] = length;
    method[8 + n..8 + 2 * n].fill(b't');
    let Subscription::Consume { tag, queue, .. } =
        subscription(black_box(&method[..13 + 2 * n])).ok()?
    else {
        return None;
    };
    let mut out = [0; 800];
    black_box(deliver(1, tag, 1, true, queue, queue, black_box(&mut out)).ok())
}

#[library_benchmark]
#[bench::ordinary(4)]
#[bench::full(256)]
fn headers(n: usize) -> Result<bool, Error> {
    use amqp_sql_protocol::amqp091::headers::{Index, canonical};
    let mut bytes = [0; 6 + 256 * 4];
    bytes[0] = 0x20;
    bytes[2..6].copy_from_slice(
        &u32::try_from(n * 4)
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    for (key, row) in (0..=255u8).rev().zip(bytes[6..].chunks_exact_mut(4)) {
        row.copy_from_slice(&[1, key, b'B', key]);
    }
    let properties = black_box(&bytes[..6 + n * 4]);
    let mut sorted = [0; 1024];
    let size = canonical(&properties[6..], &mut sorted)?;
    let mut index = Index::default();
    index.prepare(properties)?;
    index.matches(properties, black_box(&sorted[..size]))
}

#[library_benchmark]
fn expiration() -> Result<Option<i64>, Error> {
    amqp_sql_protocol::amqp091::publish::expiration(black_box(b"\x01\0\x109007199254740991"))
}

#[library_benchmark]
#[bench::empty(0)]
#[bench::typical(2)]
#[bench::full(16)]
fn distribution(count: usize) -> Option<usize> {
    use amqp_sql_protocol::{amqp091::publish::Publish, postgres};
    let mut payload = [0; 128];
    payload[1] = 60;
    payload[12] = 0x20;
    payload[17] = u8::try_from(9 + count * 6).ok()?;
    payload[18..23].copy_from_slice(b"\x03BCCA");
    payload[26] = u8::try_from(count * 6).ok()?;
    for item in payload[27..27 + count * 6].chunks_exact_mut(6) {
        item.copy_from_slice(b"S\0\0\0\x01x");
    }
    let mut p = Publish::decode(1, b"\0\x3c\0\x28\0\0\0\x01p\0").ok()?;
    let mut slot = [0; 128];
    let frame = Frame {
        kind: Kind::Header,
        channel: 1,
        payload: black_box(&payload[..27 + count * 6]),
    };
    p.push(frame, &mut slot).ok()?;
    let keys = p.keys(&slot).ok()?;
    let mut array = [0; postgres::KEY_BYTES];
    Some(
        postgres::routing_keys(keys, true, black_box(&mut array))
            .ok()?
            .len(),
    )
}

#[library_benchmark]
fn consume_priority() -> Option<i64> {
    use amqp_sql_protocol::amqp091::delivery::{Subscription, subscription};
    let input = b"\0\x3c\0\x14\0\0\x01q\0\0\0\0\0\x14\x0ax-priorityL\x80\0\0\0\0\0\0\0";
    let Subscription::Consume { priority, .. } = subscription(black_box(input)).ok()? else {
        return None;
    };
    Some(priority)
}

#[library_benchmark]
fn stream_offset() -> Option<usize> {
    use amqp_sql_protocol::amqp091::delivery::{Subscription, subscription};
    let Subscription::Consume {
        offset: Some((_, pos)),
        ..
    } = subscription(black_box(include_bytes!(
        "../../../fuzz/corpus/consumers/stream"
    )))
    .ok()?
    else {
        return None;
    };
    let message = amqp_sql_protocol::amqp091::Message {
        properties: b"\0\0",
        body: b"test",
    };
    message.stream_header(1, &mut [0; 512], 4096, pos).ok()
}

#[library_benchmark]
fn retry_headers() -> Result<usize, Error> {
    let msg = amqp_sql_protocol::amqp091::Message {
        properties: b"\x20\0\0\0\0\x04\x01kB\x01",
        body: b"message",
    };
    black_box(msg).delivery_header(1, &mut [0; 512], 4096, black_box(Some((3, 1))))
}

#[library_benchmark]
fn dead_letter() -> Result<usize, Error> {
    let death = amqp_sql_protocol::amqp091::death::Death {
        source: b"orders",
        reason: b"expired",
        time: 123,
        exchange: b"",
        key: b"key",
        target: b"dead",
        override_key: None,
        trusted: false,
    };
    let mut out = [0; 1024];
    let p = black_box(death).prepare(black_box(b"\x01\0\x041000"), black_box(&mut out))?;
    Ok(black_box(p.message(&out))
        .ok_or(Error::InvalidLength)?
        .properties
        .len())
}

#[library_benchmark]
#[bench::single(false)]
#[bench::maximum(true)]
fn legacy_history(maximum: bool) -> Result<usize, Error> {
    let input: &[u8] = if maximum {
        include_bytes!("../../../fuzz/corpus/publish/legacy_death_full")
    } else {
        include_bytes!("../../../fuzz/corpus/publish/legacy_death")
    };
    let death = amqp_sql_protocol::amqp091::death::Death {
        source: b"qA",
        reason: b"expired",
        time: 123,
        exchange: b"",
        key: b"key",
        target: b"dead",
        override_key: None,
        trusted: false,
    };
    let mut out = [0; 4096];
    let p = black_box(death).prepare(black_box(input), black_box(&mut out))?;
    Ok(black_box(p.message(&out))
        .ok_or(Error::InvalidLength)?
        .properties
        .len())
}

#[library_benchmark]
fn direct_reply() -> Option<usize> {
    let mut slot = [0; 256];
    let mut publish = amqp_sql_protocol::amqp091::publish::Publish::decode(
        1,
        black_box(b"\x00<\x00(\x00\x00\x00\x01q\x00"),
    )
    .ok()?;
    publish.push(Frame{kind:Kind::Header,channel:1,payload:black_box(b"\x00<\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x15amq.rabbitmq.reply-to")},&mut slot).ok()?;
    publish
        .expand_reply(
            black_box(&mut slot),
            Some(black_box(
                b"amq.rabbitmq.reply-to.00000000-0000-0000-0000-000000000001",
            )),
        )
        .ok()?;
    Some(publish.message(&slot)?.properties.len())
}
#[library_benchmark]
fn channel_flow() -> Option<usize> {
    use amqp_sql_protocol::amqp091::delivery::{self, Subscription};
    let Subscription::Flow { active } =
        delivery::subscription(black_box(&[0, 20, 0, 20, 0])).ok()?
    else {
        return None;
    };
    delivery::flow_ok(1, active, black_box(&mut [0; 13])).ok()
}
#[library_benchmark]
#[bench::missing(404)]
#[bench::mismatch(406)]
fn channel_error(code: u16) -> Result<usize, Error> {
    let mut out = [0; 38];
    amqp_sql_protocol::amqp091::queue::close(
        1,
        black_box(code),
        [0, 50, 0, 10],
        black_box(&mut out),
    )
}

#[library_benchmark]
fn cumulative_ack() -> Result<usize, Error> {
    let mut out = [0; 21];
    amqp_sql_protocol::amqp091::publish::confirm_through(1, black_box(128), black_box(&mut out))
}

#[library_benchmark]
fn death_counts() -> Result<usize, Error> {
    let properties = include_bytes!("../../../fuzz/corpus/publish/death_counts");
    amqp_sql_protocol::amqp091::Message {
        properties: black_box(properties),
        body: &[],
    }
    .header(1, black_box(&mut [0; 256]), 4096)
}

#[library_benchmark]
fn publisher_identity() -> Result<bool, Error> {
    let properties = include_bytes!("../../../fuzz/corpus/publish/user_id");
    Ok(amqp_sql_protocol::amqp091::publish::user_id(black_box(properties))? == Some(b"alice"))
}

library_benchmark_group!(
    name = frames,
    benchmarks = [
        publish,
        negotiate,
        buffer_alarm,
        database_alarm,
        anonymous_login,
        channel_error,
        cumulative_ack,
        publisher_identity,
        death_counts,
        properties,
        expiration,
        distribution,
        headers,
        basic_publish,
        basic_get,
        consume,
        consume_priority,
        stream_offset,
        channel_flow,
        retry_headers,
        dead_letter,
        legacy_history,
        direct_reply,
        settle
    ]
);
main!(library_benchmark_groups = frames);
