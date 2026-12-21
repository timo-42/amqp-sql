//! I4, I10, B4. Wire fixtures include Pika's legacy insist bit.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::amqp091::{
    Error, Frame, Kind,
    connection::{Access, Phase, Session, Tune},
};
use proptest::prelude::*;

struct Accounts;
impl Access for Accounts {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32> {
        (user == b"u" && password == b"p").then_some(42)
    }
    fn authorize(&self, user: u32, vhost: &[u8]) -> bool {
        user == 42 && vhost == b"/"
    }
}
const OFFER: Tune = Tune {
    channels: 2,
    frame_max: 131_072,
    heartbeat: 60,
};
const LOGIN: &[u8] = b"\0\x0a\0\x0b\0\0\0\0\x05PLAIN\0\0\0\x04\0u\0p\x05en_US";
const TUNE: &[u8] = &[0, 10, 0, 31, 0, 2, 0, 0, 16, 0, 0, 1];
const OPEN: &[u8] = &[0, 10, 0, 40, 1, b'/', 0, 1];
const CHANNEL: &[u8] = &[0, 20, 0, 10, 0];
const CLOSE: &[u8] = &[0, 20, 0, 40, 0, 200, 0, 0, 0, 0, 0];

fn method(channel: u16, payload: &[u8]) -> Frame<'_> {
    Frame {
        kind: Kind::Method,
        channel,
        payload,
    }
}

#[test]
fn b4_pika_handshake_and_channel_reuse() -> Result<(), Error> {
    let mut out = [0; 512];
    let (mut session, n) = Session::start(OFFER, &mut out)?;
    let mut channels = [false; 2];
    // ADRs 0016, 0017, 0030 and 0124 add these fields to the existing connection.start.
    let extension = b"\x16consumer_cancel_notifyt\x01\x1aexchange_exchange_bindingst\x01\x13consumer_prioritiest\x01\x1cauthentication_failure_closet\x01\x12connection.blockedt\x01";
    assert_eq!(
        out[..n]
            .windows(extension.len())
            .filter(|w| *w == extension)
            .count(),
        1
    );
    let mut bytes = n;
    let mut writes = 1;
    for (number, payload, expected) in [
        (0, LOGIN, Phase::TuneOk),
        (0, TUNE, Phase::Open),
        (0, OPEN, Phase::Ready),
        (1, CHANNEL, Phase::Ready),
        (2, CHANNEL, Phase::Ready),
        (1, CLOSE, Phase::Ready),
        (1, CHANNEL, Phase::Ready),
        (0, &[0, 10, 0, 50, 0, 200, 0, 0, 0, 0, 0], Phase::Done),
    ] {
        let n = session.receive(method(number, payload), &Accounts, &mut channels, &mut out)?;
        assert_eq!(session.phase(), expected);
        if n > 0 {
            let Some((frame, [])) = Frame::decode(&out[..n], 4096)? else {
                return Err(Error::InvalidLength);
            };
            assert_eq!(frame.channel, number);
            writes += 1;
            bytes += n;
        }
    }
    assert_eq!(writes, 8);
    assert!(
        bytes <= 196 + extension.len() + b" AMQPLAIN".len() + 52 + env!("CARGO_PKG_VERSION").len()
    );
    assert_eq!(
        session.tune(),
        Tune {
            channels: 2,
            frame_max: 4096,
            heartbeat: 1
        }
    );
    Ok(())
}

#[test]
fn malformed_plain_and_wrong_vhost_fail_closed() -> Result<(), Error> {
    let mut out = [0; 512];
    for cut in 4..LOGIN.len() {
        let (mut session, _) = Session::start(OFFER, &mut out)?;
        let n = session.receive(
            method(0, &LOGIN[..cut]),
            &Accounts,
            &mut [false; 2],
            &mut out,
        )?;
        assert_eq!(session.phase(), Phase::Done);
        assert_eq!(n, 0);
    }
    let (mut session, _) = Session::start(OFFER, &mut out)?;
    for payload in [LOGIN, TUNE, &[0, 10, 0, 40, 1, b'x', 0, 0]] {
        session.receive(method(0, payload), &Accounts, &mut [false; 2], &mut out)?;
    }
    assert_eq!(session.phase(), Phase::Closing);
    assert_eq!(&out[11..13], &530u16.to_be_bytes());
    Ok(())
}

proptest! {
    #[test]
    fn update_secret(secret in prop::collection::vec(any::<u8>(), 0..512),
                     reason in "[a-z ]{0,255}", mode in 0u8..8) {
        let mut out = [0; 512];
        let (mut session, _) = Session::start(OFFER, &mut out)?;
        let mut channels = [false; 2];
        if mode != 7 {
            for payload in [LOGIN, TUNE, OPEN] {
                session.receive(method(0, payload), &Accounts, &mut channels, &mut out)?;
            }
            session.receive(method(1, CHANNEL), &Accounts, &mut channels, &mut out)?;
        }
        let mut payload = vec![0,10,0,70];
        payload.extend_from_slice(&u32::try_from(secret.len())?.to_be_bytes());
        payload.extend_from_slice(&secret);
        match mode {
            2 => payload.extend_from_slice(&[1, 0xff]),
            3 => payload.extend_from_slice(&[1, 0]),
            _ => {
                payload.push(u8::try_from(reason.len())?);
                payload.extend_from_slice(reason.as_bytes());
            }
        }
        match mode {
            1 => payload.push(0),
            4 => payload[4..8].fill(0xff),
            5 => { payload.pop(); }
            _ => {}
        }
        let n = session.receive(method(u16::from(mode==6), &payload), &Accounts, &mut channels, &mut out)?;
        let (reply, _) = Frame::decode(&out[..n], 4096)?.ok_or(Error::InvalidLength)?;
        prop_assert_eq!(reply.channel, 0);
        if mode == 0 {
            prop_assert_eq!(reply.payload, &[0,10,0,71]);
            prop_assert_eq!(session.phase(), Phase::Ready);
            prop_assert_eq!(channels, [true,false]);
        } else {
            prop_assert_eq!(&reply.payload[..4], &[0,10,0,50]);
            prop_assert_eq!(session.phase(), Phase::Closing);
        }
    }

    #[test]
    fn tune_bounds(ch in 0u16..5, size in 0u32..150_000, hb in 0u16..120){
        let mut out=[0; 512];
        let (mut session,_)=Session::start(OFFER,&mut out)?;
        session.receive(method(0,LOGIN),&Accounts,&mut [false;2],&mut out)?;
        let mut payload=TUNE.to_vec();
        payload[4..6].copy_from_slice(&ch.to_be_bytes());
        payload[6..10].copy_from_slice(&size.to_be_bytes());
        payload[10..].copy_from_slice(&hb.to_be_bytes());
        session.receive(method(0,&payload),&Accounts,&mut [false;2],&mut out)?;
        let valid=(1..=2).contains(&ch) && (4096..=131_072).contains(&size) && hb>0;
        prop_assert_eq!(session.phase()==Phase::Open,valid);
    }

    #[test]
    fn channel_model(steps in prop::collection::vec((1u16..=3,any::<bool>()),1..40)){
        let mut out=[0; 512];
        let (mut session,_)=Session::start(OFFER,&mut out)?;
        let mut channels=[false;2];
        for payload in [LOGIN,TUNE,OPEN]{
            session.receive(method(0,payload),&Accounts,&mut channels,&mut out)?;
        }
        let mut model=[false;2];
        for (number,open) in steps {
            let frame=method(number,if open{CHANNEL}else{CLOSE});
            session.receive(frame,&Accounts,&mut channels,&mut out)?;
            let index=usize::from(number)-1;
            if number>2 || model[index]==open {
                prop_assert_eq!(session.phase(),Phase::Closing);
                prop_assert_eq!(channels,model);
                break;
            }
            model[index]=open;
            prop_assert_eq!(session.phase(),Phase::Ready);
            prop_assert_eq!(channels,model);
        }
    }
}

#[test]
fn cancel_notifications_require_a_client_capability() -> Result<(), Error> {
    for (fields, expected) in [
        (
            &b"\x0ccapabilitiesF\0\0\0\x19\x16consumer_cancel_notifyt\x01"[..],
            true,
        ),
        (
            &b"\x0ccapabilitiesF\0\0\0\x19\x16consumer_cancel_notifyt\x00"[..],
            false,
        ),
        (&b"\x16consumer_cancel_notifyt\x01"[..], false),
        (
            &b"\x01xF\0\0\0\x19\x16consumer_cancel_notifyt\x01"[..],
            false,
        ),
    ] {
        let mut out = [0; 512];
        let (mut session, _) = Session::start(OFFER, &mut out)?;
        let mut login = LOGIN[..4].to_vec();
        login.extend_from_slice(
            &u32::try_from(fields.len())
                .map_err(|_| Error::InvalidLength)?
                .to_be_bytes(),
        );
        login.extend_from_slice(fields);
        login.extend_from_slice(&LOGIN[8..]);
        session.receive(method(0, &login), &Accounts, &mut [false; 2], &mut out)?;
        assert_eq!(session.cancel_notify, expected);
    }
    Ok(())
}

proptest! {
    #[test]
    fn framing_failure_is_terminal(channel in 1..=u16::MAX, unknown in any::<bool>()) {
        let [hi,lo]=channel.to_be_bytes();
        let data=[if unknown {0} else {8},hi,lo,0,0,0,0];
        let error=if unknown {Error::UnknownType} else {Error::InvalidChannel};
        prop_assert_eq!(Frame::decode(&data,4096),Err(error));
        let mut out=[0; 512];
        let (mut session,_)=Session::start(OFFER,&mut out)?;
        prop_assert_eq!(session.frame_error(error,&mut out), Err(error));
        for payload in [LOGIN,TUNE,OPEN] {
            session.receive(method(0,payload),&Accounts,&mut [false;2],&mut out)?;
        }
        let n=session.frame_error(error,&mut out)?;
        let code=if unknown {245} else {249};
        let payload=[0,10,0,50,1,code,0,0,0,0,0];
        prop_assert_eq!(Frame::decode(&out[..n],4096)?,Some((method(0,&payload),&[][..])));
        prop_assert_eq!(session.phase(),Phase::Done);
        prop_assert_eq!(session.frame_error(error,&mut out), Err(error));
    }
}

fn start_ok(properties: &[u8], mechanism: &[u8], response: &[u8]) -> Result<Vec<u8>, Error> {
    let len = |bytes: &[u8]| {
        u32::try_from(bytes.len())
            .map(u32::to_be_bytes)
            .map_err(|_| Error::InvalidLength)
    };
    let mut payload = LOGIN[..4].to_vec();
    payload.extend_from_slice(&len(properties)?);
    payload.extend_from_slice(properties);
    payload.push(u8::try_from(mechanism.len()).map_err(|_| Error::InvalidLength)?);
    payload.extend_from_slice(mechanism);
    payload.extend_from_slice(&len(response)?);
    payload.extend_from_slice(response);
    payload.extend_from_slice(b"\x05en_US");
    Ok(payload)
}

proptest! {
    #[test]
    fn anonymous_login(allowed in any::<bool>(), trace in prop_oneof![
        prop::collection::vec(any::<u8>(),0..=512),
        (0..=257usize).prop_map(|n| "é".repeat(n).into_bytes()),
        Just(b"\0u\0p".to_vec()), Just(Vec::new())]) {
        let mut out=[0;512];
        let id=if allowed {core::num::NonZeroU32::new(42)} else {None};
        let (mut session,n)=Session::start_with_anonymous(OFFER,id,&mut out)?;
        prop_assert_eq!(out[..n].windows(9).any(|s|s==b"ANONYMOUS"),allowed);
        let payload=start_ok(&[],b"ANONYMOUS",&trace)?;
        let frame=method(0,&payload);
        let mut wire=[0;4096];
        let n=frame.encode(&mut wire,4096)?;
        prop_assert!(amqp_sql_protocol::amqp091::connection::credentials(&wire[..n]).is_none());
        let n=session.receive(frame,&Accounts,&mut [false;2],&mut out)?;
        let valid=allowed && core::str::from_utf8(&trace).is_ok_and(|s| s.chars().count()<256 && s.chars().all(|c| !c.is_control()));
        if valid {
            prop_assert_eq!(session.phase(),Phase::TuneOk);
            for payload in [TUNE,OPEN] {
                session.receive(method(0,payload),&Accounts,&mut [false;2],&mut out)?;
            }
            prop_assert_eq!(session.phase(),Phase::Ready);
        } else {
            prop_assert_eq!((session.phase(),n),(Phase::Done,0));
        }
    }

    #[test]
    fn auth_failure_notification(value in any::<bool>(), location in 0u8..5) {
        let mut out=[0;512];
        let (mut session,_)=Session::start(OFFER,&mut out)?;
        let mut entry=b"\x1cauthentication_failure_closet".to_vec();
        entry.push(u8::from(value));
        let mut fields=match location {
            0|1 => b"\x0ccapabilitiesF\0\0\0\x1f".to_vec(),
            2 => b"\x01xF\0\0\0\x1f".to_vec(),
            3 => b"\x0ccapabilitiesF\0\0\0\x26\x01xF\0\0\0\x1f".to_vec(),
            _ => Vec::new(),
        };
        fields.extend_from_slice(&entry);
        if location==1 { fields.push(1); } // malformed trailing field
        let payload=start_ok(&fields,b"PLAIN",b"\0u\0wrong")?;
        let n=session.receive(method(0,&payload),&Accounts,&mut [false;2],&mut out)?;
        if location==0 && value {
            prop_assert_eq!(session.phase(),Phase::Closing);
            prop_assert_eq!(&out[11..13],&403u16.to_be_bytes());
            prop_assert!(n>0);
        } else {
            prop_assert_eq!((session.phase(),n),(Phase::Done,0));
        }
    }
}

fn pressure_session(capability: &[u8]) -> Result<Session, Error> {
    let mut login = LOGIN[..4].to_vec();
    login.extend_from_slice(
        &u32::try_from(capability.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    login.extend_from_slice(capability);
    login.extend_from_slice(&LOGIN[8..]);
    let mut out = [0; 512];
    let (mut session, _) = Session::start(OFFER, &mut out)?;
    let mut channels = [false; 2];
    for payload in [login.as_slice(), TUNE, OPEN] {
        session.receive(method(0, payload), &Accounts, &mut channels, &mut out)?;
    }
    assert_eq!(session.phase(), Phase::Ready);
    Ok(session)
}

const BLOCKED: &[u8] = b"\x0ccapabilitiesF\0\0\0\x15\x12connection.blockedt\x01";

#[test]
fn pressure_is_negotiated_and_expires() -> Result<(), Error> {
    let mut out = [0; 512];
    for fields in [
        &b""[..],
        &b"\x0ccapabilitiesF\0\0\0\x15\x12connection.blockedt\x00"[..],
        &b"\x12connection.blockedt\x01"[..],
        &b"\x01xF\0\0\0\x15\x12connection.blockedt\x01"[..],
    ] {
        let mut session = pressure_session(fields)?;
        session.publishing();
        assert_eq!(session.pressure(true, 1, &mut out)?, 0);
        assert_eq!(session.pressure(true, u64::MAX, &mut out)?, 0);
    }
    let mut session = pressure_session(BLOCKED)?;
    assert_eq!(session.pressure(true, 1, &mut out)?, 0);
    session.publishing();
    assert!(session.pressure(true, 9, &mut []).is_err());
    assert!(session.pressure(true, 10, &mut out)? > 0);
    session.publishing();
    assert_eq!(session.pressure(true, 30_000_000_009, &mut out)?, 0);
    let n = session.pressure(true, 30_000_000_010, &mut out)?;
    let Some((frame, [])) = Frame::decode(&out[..n], 4096)? else {
        return Err(Error::InvalidLength);
    };
    assert_eq!(&frame.payload[..6], &[0, 10, 0, 50, 1, 250]);
    assert_eq!(session.phase(), Phase::Done);
    Ok(())
}

proptest! {
    #[test]
    fn database_alarm(steps in prop::collection::vec((any::<u16>(), any::<u16>(),any::<bool>()),1..64)) {
        use amqp_sql_protocol::amqp091::connection::database_pressure;
        let mut out=[0;512];
        let mut session=pressure_session(BLOCKED)?;
        session.publishing();
        let mut blocked=false;
        let mut db=false;
        for (now,(online,idle,buffers)) in steps.into_iter().enumerate() {
            let online=u32::from(online);
            let idle=u32::from(idle).min(online);
            let available=idle.saturating_sub(u32::from(online>1));
            let capacity=online.saturating_sub(1).max(1);
            let high=if db {available*10<capacity*3} else {available*10<=capacity};
            prop_assert_eq!(database_pressure(db,online,idle),high);
            db=high;
            let n=session.publisher_pressure(buffers,db,now as u64,&mut out)?;
            if blocked==(buffers||db) {
                prop_assert_eq!(n,0);
            } else {
                let Some((frame, []))=Frame::decode(&out[..n],4096)? else {
                    return Err(TestCaseError::fail("missing combined pressure notification"));
                };
                let expected:&[u8]=if buffers {b"\0\x0a\0\x3c\x0fmessage buffers"}
                    else if db {b"\0\x0a\0\x3c\x11database capacity"} else {b"\0\x0a\0\x3d"};
                prop_assert_eq!(frame.payload,expected);
            }
            blocked=buffers||db;
        }
    }

    #[test]
    fn pressure_transitions(capacity in 1u32..=u32::MAX, levels in prop::collection::vec(0u32..=100,1..64)) {
        use amqp_sql_protocol::amqp091::connection::buffer_pressure;
        let mut out = [0;512];
        let mut session=pressure_session(BLOCKED)?;
        session.publishing();
        let mut high=false;
        for (now, level) in levels.into_iter().enumerate() {
            let used=u32::try_from(u64::from(level)*u64::from(capacity)/100)?;
            let previous=high;
            if used>=capacity-capacity/10 {
                high=true;
            } else if used<=u32::try_from(u64::from(capacity)*7/10)? {
                high=false;
            }
            prop_assert_eq!(buffer_pressure(previous,used,capacity),high);
            let n=session.pressure(high,now as u64,&mut out)?;
            if previous==high {
                prop_assert_eq!(n,0);
            } else {
                let Some((frame, []))=Frame::decode(&out[..n],4096)? else {
                    return Err(TestCaseError::fail("missing pressure notification"));
                };
                prop_assert_eq!(frame.channel,0);
                let payload:&[u8]=if high {b"\0\x0a\0\x3c\x0fmessage buffers"} else {b"\0\x0a\0\x3d"};
                prop_assert_eq!(frame.payload,payload);
            }
        }
    }
}

#[test]
fn alarms_share_one_deadline() -> Result<(), Error> {
    use amqp_sql_protocol::amqp091::connection::database_pressure;
    assert!(database_pressure(false, 0, 0));
    assert!(database_pressure(false, 1, 0));
    assert!(!database_pressure(true, 1, 1));
    assert!(database_pressure(false, 2, 1));
    assert!(!database_pressure(true, 2, 2));
    let mut session = pressure_session(BLOCKED)?;
    session.publishing();
    let mut out = [0; 512];
    assert!(session.publisher_pressure(false, true, 1, &mut out)? > 0);
    assert_eq!(session.publisher_pressure(true, true, 10, &mut out)?, 0);
    assert_eq!(session.publisher_pressure(true, false, 20, &mut out)?, 0);
    assert!(session.publisher_pressure(true, false, 30_000_000_001, &mut out)? > 0);
    assert_eq!(session.phase(), Phase::Done);
    Ok(())
}

#[test]
fn closing_discards_pipelined_content_and_non_zero_channel_frames() -> Result<(), Error> {
    let mut session = pressure_session(BLOCKED)?;
    let mut channels = [false; 4];
    let mut out = [0; 512];
    // Trigger Connection.Close (504) by sending a method on an unopened channel.
    assert!(
        session.receive(
            method(1, &[0, 60, 0, 10]),
            &Accounts,
            &mut channels,
            &mut out
        )? > 0
    );
    assert_eq!(session.phase(), Phase::Closing);
    // Pipelined content frames and channel != 0 methods must be silently discarded.
    assert_eq!(
        session.receive(
            Frame {
                kind: Kind::Body,
                channel: 1,
                payload: b"abc",
            },
            &Accounts,
            &mut channels,
            &mut out,
        )?,
        0
    );
    assert_eq!(
        session.receive(
            method(1, &[0, 20, 0, 10, 0]),
            &Accounts,
            &mut channels,
            &mut out,
        )?,
        0
    );
    assert_eq!(session.phase(), Phase::Closing);
    // CloseOk completes the close handshake.
    assert_eq!(
        session.receive(
            method(0, &[0, 10, 0, 51]),
            &Accounts,
            &mut channels,
            &mut out
        )?,
        0
    );
    assert_eq!(session.phase(), Phase::Done);
    Ok(())
}
