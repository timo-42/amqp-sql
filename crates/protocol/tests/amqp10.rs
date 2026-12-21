//! Transport model, frame boundaries and negotiation budgets.
#![allow(
    clippy::indexing_slicing,
    clippy::disallowed_types,
    clippy::disallowed_macros
)]
#[path = "support/management.rs"]
mod management_pair;
#[path = "support/payloads.rs"]
mod payloads;
use amqp_sql_protocol::{
    AMQP_1_0, AMQP_1_0_SASL, Access,
    amqp10::{Connection, Error, HEARTBEAT, Phase, Session, size},
};
use proptest::prelude::*;

struct Login;
impl Access for Login {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32> {
        (user == b"guest" && password == b"guest").then_some(1)
    }
    fn authorize(&self, user: u32, vhost: &[u8]) -> bool {
        user == 1 && vhost == b"/"
    }
}

fn packet(code: u8, channel: u16, count: u8, data: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0, 0, 0, 0, 2, u8::from(code == 0x41)];
    bytes.extend_from_slice(&channel.to_be_bytes());
    bytes.extend_from_slice(&[0, 0x53, code, 0xd0]);
    bytes.extend_from_slice(
        &u32::try_from(data.len() + 4)
            .unwrap_or_default()
            .to_be_bytes(),
    );
    bytes.extend_from_slice(&u32::from(count).to_be_bytes());
    bytes.extend_from_slice(data);
    let len = u32::try_from(bytes.len()).unwrap_or_default();
    bytes[..4].copy_from_slice(&len.to_be_bytes());
    bytes
}

fn authenticated(out: &mut [u8]) -> Result<Connection, Error> {
    authenticated_with_links(out, 8)
}

fn authenticated_with_links(out: &mut [u8], links: u32) -> Result<Connection, Error> {
    let (mut c, n) = Connection::start(4096, 4, links, out)?;
    assert_eq!(&out[..8], AMQP_1_0_SASL);
    assert_eq!(size(&out[8..n], true, 512, 0)?, n - 8);
    assert_eq!(n, 32);
    let init = packet(0x41, 0, 2, b"\xa3\x05PLAIN\xa0\x0c\0guest\0guest");
    assert_eq!(c.receive(&init, &Login, &mut [], out)?, 16);
    assert_eq!(c.phase(), Phase::Header);
    assert_eq!(c.receive(&AMQP_1_0, &Login, &mut [], out)?, 8);
    assert_eq!(&out[..8], AMQP_1_0);
    Ok(c)
}

proptest! {
    #[test]
    fn open_container_utf8(
        len in 0usize..=90, wide in any::<bool>(), suffix in prop::collection::vec(any::<u8>(),0..=5),
    ) {
        let mut bytes = vec![b'x'; len];
        bytes.extend_from_slice(&suffix);
        let mut field = if wide {
            let mut field = vec![0xb1];
            field.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
            field
        } else {
            vec![0xa1, u8::try_from(bytes.len())?]
        };
        field.extend_from_slice(&bytes);
        let mut out = [0; 512];
        let mut c = authenticated(&mut out)?;
        let result = c.receive(&packet(0x10,0,1,&field), &Login, &mut [], &mut out);
        if core::str::from_utf8(&bytes).is_ok() {
            prop_assert!(result.is_ok());
            prop_assert_eq!(c.container_id(), bytes);
        } else {
            prop_assert_eq!(result, Err(Error::Encoding));
        }
    }

    #[test]
    fn open_identity_and_capacity(capacity in 0usize..=512, frame in 4096u32..=1_048_576,
                                  sessions in 1u16..=u16::MAX) {
        let mut out = [0;512];
        let (mut c, _) = Connection::start_direct(frame, sessions, 8, core::num::NonZeroU32::MIN, &mut out)?;
        let request = packet(0x10,0,3,b"\xa1\x01x\x40\x70\0\0\x02\0");
        let mut map = Vec::new();
        for (key,value) in [("product","amqp-sql"),("platform","Rust"),("version",env!("CARGO_PKG_VERSION"))] {
            map.extend_from_slice(&[0xa3,u8::try_from(key.len())?]);
            map.extend_from_slice(key.as_bytes());
            map.extend_from_slice(&[0xa1,u8::try_from(value.len())?]);
            map.extend_from_slice(value.as_bytes());
        }
        let expected = 64 + map.len();
        let reply = c.receive(&request,&Login,&mut [],&mut out[..capacity]);
        if capacity < expected {
            prop_assert_eq!(reply,Err(Error::Capacity));
        } else {
            let n = reply?;
            prop_assert_eq!(n,expected);
            prop_assert_eq!(size(&out[..n],false,512,0)?,n);
            prop_assert_eq!(&out[10..14],&[0x10,0xc0,u8::try_from(n-13)?,10]);
            prop_assert_eq!(&out[26..30],&frame.to_be_bytes());
            prop_assert_eq!(&out[31..33],&(sessions-1).to_be_bytes());
            prop_assert_eq!(&out[38..60],b"@@\xe0\x12\x01\xa3\x0fANONYMOUS-RELAY");
            prop_assert_eq!(&out[60..64],&[0x40,0xc1,u8::try_from(map.len()+1)?,6]);
            prop_assert_eq!(&out[64..n],map.as_slice());
        }
    }

    #[test]
    fn frame_prefix_matches_model(length in any::<u32>(),offset in any::<u8>(),kind in 0u8..3,
            channel in any::<u16>(),limit in any::<u32>(),sasl in any::<bool>()){
        let mut bytes=length.to_be_bytes().to_vec();
        bytes.extend_from_slice(&[offset,kind]);
        bytes.extend_from_slice(&channel.to_be_bytes());
        let valid=kind==u8::from(sasl) && offset>=2 && length>=u32::from(offset)*4 && length<=limit && channel<=32767;
        prop_assert_eq!(size(&bytes,sasl,limit,32767).ok(),valid.then_some(length as usize));
    }

    #[test]
    fn generated_session_sequences(channels in prop::collection::vec(0u16..4,0..128),initial in any::<u32>()){
        let mut out=[0;512];
        let mut slots=[Session::default();4];
        let mut c=authenticated(&mut out)?;
        let open=packet(0x10,0,1,b"\xa1\x03app");
        let n=c.receive(&open,&Login,&mut slots,&mut out)?;
        prop_assert_eq!(size(&out[..n],false,512,0)?,n);
        prop_assert_eq!(n,110 + env!("CARGO_PKG_VERSION").len());
        prop_assert_eq!(c.phase(),Phase::Ready);
        let mut model=[None;4];
        for channel in channels {
            let (request,reply,local)=if let Some(local)=model.iter().position(|v|*v==Some(channel)){
                model[local]=None;
                (packet(0x17,channel,0,b""),0x17,local)
            }else{
                let local=model.iter().position(Option::is_none).ok_or(Error::Capacity)?;
                model[local]=Some(channel);
                let mut fields=vec![0x40,0x70];
                fields.extend_from_slice(&initial.to_be_bytes());
                fields.extend_from_slice(&[0x52,5,0x52,8]);
                (packet(0x11,channel,4,&fields),0x11,local)
            };
            let n=c.receive(&request,&Login,&mut slots,&mut out)?;
            prop_assert_eq!(size(&out[..n],false,512,3)?,n);
            prop_assert_eq!(out[10],reply);
            prop_assert_eq!(usize::from(u16::from_be_bytes([out[6],out[7]])),local);
            prop_assert_eq!(slots.map(|s|s.remote),model);
            if reply==0x11{
                prop_assert_eq!(slots[local].next_incoming,initial);
                prop_assert_eq!(&out[15..17],&channel.to_be_bytes());
            }
        }
        prop_assert_eq!(c.receive(&packet(0x18,0,0,&[]),&Login,&mut slots,&mut out)?,14);
        prop_assert_eq!(c.phase(),Phase::Done);
        prop_assert!(c.input_size(&HEARTBEAT).is_err());
    }
}

#[test]
fn nested_open_properties_and_bad_counts() -> Result<(), Error> {
    let mut out = [0; 512];
    for depth in [0, 1, 16, 17] {
        let mut nested = vec![0x41];
        for _ in 0..depth {
            let n = u8::try_from(nested.len() + 1).map_err(|_| Error::Capacity)?;
            nested.splice(..0, [0xc0, n, 1]);
        }
        let mut data = b"\xa1\x01c@@@@@@@@\xc1".to_vec();
        data.extend_from_slice(&[
            u8::try_from(4 + nested.len()).map_err(|_| Error::Capacity)?,
            2,
            0xa3,
            1,
            b'k',
        ]);
        data.extend_from_slice(&nested);
        let mut c = authenticated(&mut out)?;
        assert_eq!(
            c.receive(&packet(0x10, 0, 10, &data), &Login, &mut [], &mut out)
                .is_ok(),
            depth <= 16
        );
    }
    for bad in [
        &b"\xa1\x01\xff"[..],
        b"\xa1\x01x@@@@\xe0\x02\xff\xa3",
        b"\xb1\xff\xff\xff\xff",
    ] {
        let mut c = authenticated(&mut out)?;
        assert!(
            c.receive(&packet(0x10, 0, 6, bad), &Login, &mut [], &mut out)
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn handshake_budget_bounds_and_heartbeat() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut c = authenticated(&mut out)?;
    let mut sessions = [Session::default(); 4];
    assert_eq!(c.receive(&HEARTBEAT, &Login, &mut sessions, &mut out)?, 0);
    assert_eq!(c.phase(), Phase::Open);
    let mut data = vec![0xb1, 0, 0, 1, 231];
    data.resize(492, b'a');
    let open = packet(0x10, 0, 1, &data);
    assert_eq!(open.len(), 512);
    for end in 0..512 {
        assert!(
            c.receive(&open[..end], &Login, &mut sessions, &mut out)
                .is_err()
        );
    }
    c.receive(&open, &Login, &mut sessions, &mut out)?;
    let mut idle = HEARTBEAT;
    idle[7] = 3;
    assert_eq!(c.receive(&idle, &Login, &mut sessions, &mut out)?, 0);
    idle[7] = 4;
    let len = c.receive(&idle, &Login, &mut sessions, &mut out)?;
    assert!(out[..len].ends_with(b"amqp:connection:framing-error"));
    assert_eq!(c.phase(), Phase::Closing);
    let mut c = authenticated(&mut out)?;
    c.receive(&open, &Login, &mut sessions, &mut out)?;
    let begin = packet(0x11, 1, 4, b"\x40\x43\x43\x43");
    c.receive(&begin, &Login, &mut sessions, &mut out)?;
    assert_eq!(
        c.receive(&begin, &Login, &mut sessions, &mut out),
        Err(Error::Sequence)
    );
    Ok(())
}

use amqp_sql_protocol::amqp10::{Action, Outcome};

fn sender(name: &[u8], address: &[u8]) -> Result<Vec<u8>, Error> {
    let mut fields = vec![0xa1, u8::try_from(name.len()).map_err(|_| Error::Capacity)?];
    fields.extend_from_slice(name);
    fields.extend_from_slice(&[0x43, 0x42, 0x40, 0x40, 0x40, 0, 0x53, 0x29, 0xd0]);
    let len = u32::try_from(address.len()).map_err(|_| Error::Capacity)?;
    fields.extend_from_slice(&(len + 9).to_be_bytes());
    fields.extend_from_slice(&[0, 0, 0, 1, 0xb1]);
    fields.extend_from_slice(&len.to_be_bytes());
    fields.extend_from_slice(address);
    fields.extend_from_slice(&[0x40, 0x40, 0x43]);
    Ok(packet(0x12, 3, 10, &fields))
}

proptest! {
    #[test]
    fn session_limit_end_handshake(deadline in any::<u64>(), capacity in 0usize..=80) {
        let mut out=[0;512];
        let mut slots=[Session::default();4];
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut slots,&mut out)?;
        let begin=packet(0x11,3,4,b"\x40\x43\x52\x05\x52\x08");
        let end=packet(0x17,3,0,b"");
        c.receive(&begin,&Login,&mut slots,&mut out)?;
        prop_assert_eq!(c.take_session_change(),Some((0,true)));
        prop_assert_eq!(c.take_session_change(),None);
        let mut full=slots;
        let n=Connection::reject_session(&mut full,0,deadline,&mut out)?;
        prop_assert_eq!(size(&out[..n],false,512,3)?,n);
        prop_assert_eq!(out[10],0x17);
        prop_assert!(out[..n].ends_with(b"amqp:resource-limit-exceeded"));
        let result=Connection::reject_session(&mut slots,0,deadline,&mut out[..capacity]);
        prop_assert_eq!(result.is_ok(),capacity>=n);
        if capacity<n {
            prop_assert_eq!(slots[0].ending,None);
            Connection::reject_session(&mut slots,0,deadline,&mut out)?;
        }
        prop_assert_eq!(slots[0].ending,Some(deadline));
        prop_assert!(Connection::reject_session(&mut slots,0,deadline,&mut out).is_err());
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let action=c.link(&sender(b"link",b"/queues/work")?,&mut slots,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Reply(0)));
        prop_assert!(links[0].is_none());
        prop_assert_eq!(c.receive(&end,&Login,&mut slots,&mut out)?,0);
        prop_assert_eq!(c.take_session_change(),None);
        prop_assert_eq!(slots[0].remote,None);
        c.receive(&begin,&Login,&mut slots,&mut out)?;
        prop_assert_eq!(c.take_session_change(),Some((0,true)));
        c.receive(&end,&Login,&mut slots,&mut out)?;
        prop_assert_eq!(c.take_session_change(),Some((0,false)));
    }
    #[test]
    fn link_lifecycle(name in "[a-z]{1,255}",queue in "[A-Z]{1,236}",initial in any::<u32>(),body in prop::collection::vec(any::<u8>(),0..256),settled in any::<bool>()){
        let mut out=[0;800];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"\x40\x70\xff\xff\xff\xff\x52\x01\x52\x01"),&Login,&mut sessions,&mut out)?;
        let mut address=b"/queues/%2F".to_vec();
        address.extend_from_slice(queue.as_bytes());
        let request=sender(name.as_bytes(),&address)?;
        prop_assert_eq!(c.link(&request,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.node()[0],b'/');
        prop_assert_eq!(&link.node()[1..],queue.as_bytes());
        let n=link.attached(&sessions,Some(77),&mut out)?;
        let start=size(&out[..n],false,4096,0)?;
        prop_assert_eq!(out[start+10],0x13);
        prop_assert_eq!(size(&out[start..n],false,512,0)?,n-start);
        let mut fields=vec![0x43,0x70];
        fields.extend_from_slice(&initial.to_be_bytes());
        fields.extend_from_slice(&[0xa0,1,42,0x43,if settled{0x41}else{0x42}]);
        let mut frame=packet(0x14,3,5,&fields);
        frame.extend_from_slice(&[0,0x53,0x75,0xa0,u8::try_from(body.len()).map_err(|_|Error::Capacity)?]);
        frame.extend_from_slice(&body);
        let len=u32::try_from(frame.len()).map_err(|_|Error::Capacity)?;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Publish{index:0,length:body.len(),properties:2}));
        prop_assert_eq!(sessions[0].next_incoming,0);
        prop_assert_eq!(sessions[0].next_delivery,Some(initial.wrapping_add(1)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let n=link.published(&sessions,Outcome::Accepted,&mut out)?;
        prop_assert_eq!(out[10],if settled{0x13}else{0x15});
        prop_assert_eq!(n,if settled{36}else{62});
        let detach=packet(0x16,3,2,b"\x43\x41");
        c.link(&detach,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert!(links[0].is_none());
        prop_assert_eq!(c.link(&request,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(0)));
        c.link(&packet(0x17,3,0,b""),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert!(links[0].is_none());
    }
}

#[test]
fn invalid_addresses_detach_with_an_absolute_deadline() -> Result<(), Error> {
    let mut out = [0; 800];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 1];
    let mut c = authenticated(&mut out)?;
    c.receive(
        &packet(0x10, 0, 1, b"\xa1\x01x"),
        &Login,
        &mut sessions,
        &mut out,
    )?;
    c.receive(
        &packet(0x11, 3, 4, b"\x40\x43\x43\x43"),
        &Login,
        &mut sessions,
        &mut out,
    )?;
    for address in [
        "",
        "amq.private",
        "bare/name",
        "bad\0name",
        "/queues/",
        "/queues/%00",
        "/queues/%",
        "/queues/%ZZ",
        "/queues/%ff",
        "/queues/a/b",
        "/exchanges/",
        "/exchanges//key",
        "/exchanges/a/b/c",
        "/exchanges/%00",
        "/exchanges/name/%fe",
        "/exchanges/name/%",
    ] {
        let address = address.as_bytes();
        let Some(Action::Reply(n)) = c.link(
            &sender(b"link", address)?,
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )?
        else {
            return Err(Error::Sequence);
        };
        let end = size(&out[..n], false, 512, 0)?;
        assert_eq!(out[end + 10], 0x16);
        let link = links[0].as_mut().ok_or(Error::Sequence)?;
        link.arm(0);
        link.arm(30);
        assert!(link.expired(10_000_000_000));
        assert_eq!(
            c.link(
                &packet(0x16, 3, 2, b"\x43\x41"),
                &mut sessions,
                &mut links,
                &mut pool,
                &mut out
            )?,
            Some(Action::Reply(0))
        );
    }
    Ok(())
}

fn transfer(count: u8, fields: &[u8], body: &[u8]) -> Result<Vec<u8>, Error> {
    let mut frame = packet(0x14, 3, count, fields);
    frame.extend_from_slice(body);
    let len = u32::try_from(frame.len()).map_err(|_| Error::Capacity)?;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    Ok(frame)
}

fn ready_sender(
    out: &mut [u8],
    sessions: &mut [Session],
    links: &mut [Option<amqp_sql_protocol::amqp10::Link>],
    pool: &mut impl amqp_sql_protocol::amqp10::Payloads,
) -> Result<Connection, Error> {
    sender_at(b"/queues/work", out, sessions, links, pool)
}

fn sender_at(
    address: &[u8],
    out: &mut [u8],
    sessions: &mut [Session],
    links: &mut [Option<amqp_sql_protocol::amqp10::Link>],
    pool: &mut impl amqp_sql_protocol::amqp10::Payloads,
) -> Result<Connection, Error> {
    let mut c = authenticated(out)?;
    c.receive(&packet(0x10, 0, 1, b"\xa1\x01x"), &Login, sessions, out)?;
    c.receive(
        &packet(0x11, 3, 4, b"\x40\x43\x52\x7f\x52\x7f"),
        &Login,
        sessions,
        out,
    )?;
    let attach = sender(b"a", address)?;
    assert_eq!(
        c.link(&attach, sessions, links, pool, out)?,
        Some(Action::Lookup(0))
    );
    links[0]
        .as_mut()
        .ok_or(Error::Sequence)?
        .attached(sessions, Some(91), out)?;
    Ok(c)
}

const FIRST: &[u8] = b"\x43\x43\xa0\x01t\x43\x40\x41";
#[test]
fn publisher_second_overrun_closes_only_the_link() -> Result<(), Error> {
    publisher_overrun(&publish_second(0, 8, true)?)?;
    publisher_overrun(&transfer(9, b"CR\x08\xa0\x01zC@A@@A", b"fragment")?)
}

fn publisher_overrun(frame: &[u8]) -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 2];
    let c = second_senders(&mut out, &mut sessions, &mut links, &mut pool)?;
    for id in 0..8 {
        let frame = publish_second(0, id, false)?;
        assert!(matches!(
            c.link(&frame, &mut sessions, &mut links, &mut pool, &mut out)?,
            Some(Action::Publish { .. })
        ));
        let n = links[0].as_mut().ok_or(Error::Sequence)?.published(
            &sessions,
            Outcome::Accepted,
            &mut out,
        )?;
        if id == 7 {
            assert_eq!(out[n - 1], 0);
        }
    }
    let Some(Action::Reply(n)) = c.link(frame, &mut sessions, &mut links, &mut pool, &mut out)?
    else {
        return Err(Error::Sequence);
    };
    assert_eq!(out[10], 0x16);
    let condition = b"amqp:link:transfer-limit-exceeded";
    assert!(out[..n].windows(condition.len()).any(|x| x == condition));
    assert!(matches!(
        c.link(
            &publish_second(1, 9, false)?,
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out
        )?,
        Some(Action::Publish { index: 1, .. })
    ));
    links[1]
        .as_mut()
        .ok_or(Error::Sequence)?
        .published(&sessions, Outcome::Accepted, &mut out)?;
    // The opposite direction has its own ID space, and the other link
    // can still settle its publication on this session.
    let opposite = packet(0x15, 3, 5, b"AC@B\0S$E");
    assert_eq!(
        c.link(&opposite, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Reply(0))
    );
    assert_eq!(
        c.link(
            &sender_range(9, 9),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out
        )?,
        Some(Action::Reply(36))
    );
    // A held ID from before the error still identifies the failed link.
    let Some(Action::End { channel: 0, length }) = c.link(
        &sender_range(0, 0),
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?
    else {
        return Err(Error::Sequence);
    };
    assert!(out[..length].ends_with(b"amqp:session:errant-link"));
    assert!(links.iter().all(Option::is_none));
    Ok(())
}

#[test]
fn publisher_tag_survives_settlement_during_fragment() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 1];
    let c = second_senders(&mut out, &mut sessions, &mut links, &mut pool)?;
    let first = publish_second(0, u32::MAX, false)?;
    assert!(matches!(
        c.link(&first, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Publish { .. })
    ));
    links[0]
        .as_mut()
        .ok_or(Error::Sequence)?
        .published(&sessions, Outcome::Accepted, &mut out)?;

    // The pending slot must stay stable even when an earlier slot opens.
    let fragment = transfer(6, b"CC\xa0\x00C@A", b"\0S")?;
    assert_eq!(
        c.link(&fragment, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Reply(24))
    );
    let range = sender_range(u32::MAX, u32::MAX);
    assert_eq!(
        c.link(&range, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Reply(36))
    );
    assert_eq!(out[35], 7);
    let last = transfer(1, b"C", b"u\xa0\x01x")?;
    assert!(matches!(
        c.link(&last, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Publish { .. })
    ));
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    link.discard(&mut pool);
    link.published(&sessions, Outcome::Accepted, &mut out)?;

    // An override to first cannot reuse a tag still held in second mode.
    let duplicate = transfer(7, b"CR\x01\xa0\x00C@@P\0", b"\0Su\xa0\x01y")?;
    let Some(Action::Reply(n)) =
        c.link(&duplicate, &mut sessions, &mut links, &mut pool, &mut out)?
    else {
        return Err(Error::Sequence);
    };
    assert_eq!(out[10], 0x16);
    assert!(out[..n].windows(18).any(|s| s == b"amqp:invalid-field"));
    Ok(())
}

#[test]
fn publisher_second_early_settlement() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 1];
    let c = second_senders(&mut out, &mut sessions, &mut links, &mut pool)?;
    let fragment = transfer(6, FIRST, b"\0S")?;
    assert_eq!(
        c.link(&fragment, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Reply(24))
    );
    assert_eq!(
        c.link(
            &sender_range(0, 0),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out
        )?,
        Some(Action::Reply(0))
    );
    assert!(pool.occupied);
    let last = transfer(1, b"C", b"u\xa0\x01x")?;
    assert_eq!(
        c.link(&last, &mut sessions, &mut links, &mut pool, &mut out)?,
        Some(Action::Publish {
            index: 0,
            length: 1,
            properties: 2
        })
    );
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    link.discard(&mut pool);
    assert_eq!(link.published(&sessions, Outcome::Accepted, &mut out)?, 0);
    assert!(!pool.occupied);
    Ok(())
}

fn second_senders(
    out: &mut [u8],
    sessions: &mut [Session],
    links: &mut [Option<amqp_sql_protocol::amqp10::Link>],
    pool: &mut impl amqp_sql_protocol::amqp10::Payloads,
) -> Result<Connection, Error> {
    let mut c = authenticated(out)?;
    c.receive(&packet(0x10, 0, 1, b"\xa1\x01x"), &Login, sessions, out)?;
    c.receive(
        &packet(0x11, 3, 4, b"\x40\x43\x52\x7f\x52\x7f"),
        &Login,
        sessions,
        out,
    )?;
    for index in 0..links.len() {
        let handle = u8::try_from(index).map_err(|_| Error::Capacity)?;
        let mut fields = vec![
            0xa1,
            1,
            handle + b'a',
            0x52,
            handle,
            0x42,
            0x50,
            0,
            0x50,
            1,
            0x40,
        ];
        fields.extend_from_slice(b"\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C");
        assert_eq!(
            c.link(&packet(0x12, 3, 10, &fields), sessions, links, pool, out)?,
            Some(Action::Lookup(index))
        );
        let n = links[index]
            .as_mut()
            .ok_or(Error::Sequence)?
            .attached(sessions, Some(91), out)?;
        assert_eq!(out[n - 1], 8);
    }
    Ok(c)
}

fn publish_second(handle: u8, id: u32, first: bool) -> Result<Vec<u8>, Error> {
    let mut fields = vec![0x52, handle, 0x70];
    fields.extend_from_slice(&id.to_be_bytes());
    fields.extend_from_slice(&[0xa0, 1, id.to_be_bytes()[3], 0x43]);
    if first {
        fields.extend_from_slice(b"@@P\0");
    }
    transfer(if first { 7 } else { 4 }, &fields, b"\0Su\xa0\x01x")
}

fn sender_range(first: u32, last: u32) -> Vec<u8> {
    let mut fields = vec![0x42, 0x70];
    fields.extend_from_slice(&first.to_be_bytes());
    fields.push(0x70);
    fields.extend_from_slice(&last.to_be_bytes());
    fields.push(0x41);
    packet(0x15, 3, 4, &fields)
}

proptest! {
    #[test]
    fn replay_fragment_budget(
        split in 0usize..=256, extra in 0usize..=1, occupied in any::<bool>(), abort in any::<bool>(),
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<256>::new();
        let mut links=[const{None};1];
        let c=second_senders(&mut out,&mut sessions,&mut links,&mut pool)?;
        // A sender-only replay has no saved outcome. It must still be
        // bounded even if another link owns every reservation.
        pool.occupied=occupied;
        let body=[0;257];
        let start=transfer(9,b"CC\xa0\0C@A@@A",&body[..split])?;
        let Some(Action::Reply(_))=c.link(&start,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing fragment flow"));
        };
        prop_assert_eq!(out[10],0x13);
        prop_assert_eq!(pool.occupied,occupied);
        links[0].as_mut().ok_or(Error::Sequence)?.arm(10);
        let middle=transfer(6,b"C@@@@A",&body[split..256])?;
        c.link(&middle,&mut sessions,&mut links,&mut pool,&mut out)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.arm(200);
        prop_assert!(link.expired(30_000_000_010));
        prop_assert!(!link.expired(30_000_000_009));
        let last=if abort {transfer(10,b"C@@@@@@@@A",b"")?}
                 else {transfer(1,b"C",&body[..extra])?};
        let Some(Action::Reply(n))=c.link(&last,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("unexpected replay publication"));
        };
        if !abort && extra!=0 {
            prop_assert_eq!(out[10],0x16);
            let error=b"amqp:link:message-size-exceeded";
            prop_assert!(out[..n].windows(error.len()).any(|s|s==error));
        } else {
            prop_assert_eq!(out[10],0x13);
            prop_assert_eq!(out[n-1],8);
            prop_assert!(!links[0].as_ref().ok_or(Error::Sequence)?.expired(30_000_000_010));
        }
        prop_assert_eq!(pool.occupied,occupied);
    }

    #[test]
    fn unsettled_publisher(
        (start,held,keep,prefix) in prop_oneof![
            1 => Just((u32::MAX-10,8u8,u8::MAX,vec![0u8;31])),
            4 => (any::<u32>(),1u8..=8,any::<u8>(),prop::collection::vec(any::<u8>(),0..=31)),
        ],
        accepted in any::<u8>(), wide in any::<bool>(),
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=second_senders(&mut out,&mut sessions,&mut links,&mut pool)?;
        let tag=|i:u8|{
            let mut t=vec![0xa0,u8::try_from(prefix.len()+1).unwrap_or_default()];
            t.extend_from_slice(&prefix);
            t.push(i);
            t
        };
        let code=|i:u8| if accepted & (1<<i)!=0 {0x24} else {0x26};
        for i in 0..held {
            let mut fields=vec![0x43,0x70];
            fields.extend_from_slice(&start.wrapping_add(u32::from(i)).to_be_bytes());
            fields.extend_from_slice(&tag(i));
            fields.push(0x43);
            let f=transfer(4,&fields,b"\0Su\xa0\x01x")?;
            let a=c.link(&f,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(a,Some(Action::Publish{index:0,length:1,properties:2}));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            link.discard(&mut pool);
            link.published(&sessions,if code(i)==0x24 {Outcome::Accepted}else{Outcome::Released},&mut out)?;
            link.arm(10);
        }
        let detach=packet(0x16,3,2,b"CB");
        prop_assert_eq!(c.link(&detach,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(20)));
        prop_assert_eq!(out[19],0x42);
        let mut fields=b"\xa1\x01aR\x01BP\0P\x01@\0S)\xc0\x0f\x01\xa1\x0c/queues/work".to_vec();
        let mut map=Vec::new();
        let mut expected=Vec::new();
        let mut count=0u8;
        for i in (0..held).rev().filter(|&i|keep & (1<<i)!=0) {
            map.extend_from_slice(&tag(i));
            map.push(0x40);
            expected.extend_from_slice(&tag(i));
            expected.extend_from_slice(&[0,0x53,code(i),0x45]);
            count+=2;
        }
        if wide || map.len()>=255 {
            fields.push(0xd1);
            fields.extend_from_slice(&u32::try_from(map.len()+4).unwrap_or_default().to_be_bytes());
            fields.extend_from_slice(&u32::from(count).to_be_bytes());
        } else {
            fields.extend_from_slice(&[0xc1,u8::try_from(map.len()+1).unwrap_or_default(),count]);
        }
        fields.extend_from_slice(&map);
        fields.extend_from_slice(b"@C");
        let attach=packet(0x12,3,10,&fields);
        let Some(Action::Reply(n))=c.link(&attach,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing reattach"));
        };
        let next=size(&out[..n],false,512,0)?;
        prop_assert_eq!(out[next+10],0x13);
        prop_assert_eq!(out[n-1],8);
        if !expected.is_empty() {
            prop_assert!(out[..next].windows(expected.len()).any(|v| v==expected));
        }
        pool.occupied=true;
        let first=start.wrapping_add(u32::from(held));
        for (seq,i) in (0..held).filter(|&i|keep & (1<<i)!=0).enumerate() {
            let id=first.wrapping_add(u32::try_from(seq).unwrap_or_default());
            let mut fields=vec![0x52,1,0x70];
            fields.extend_from_slice(&id.to_be_bytes());
            fields.extend_from_slice(&tag(i));
            fields.extend_from_slice(b"C@A@@A");
            let first_frame=transfer(9,&fields,b"ignored")?;
            c.link(&first_frame,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(out[10],0x13);
            let f=transfer(1,b"R\x01",b"tail")?;
            let Some(Action::Reply(n))=c.link(&f,&mut sessions,&mut links,&mut pool,&mut out)? else {
                return Err(TestCaseError::fail("duplicate publish"));
            };
            prop_assert!(n>=26);
            prop_assert_eq!(out[10],0x15);
            prop_assert_eq!(&out[16..20],&id.to_be_bytes());
            prop_assert_eq!(out[24],code(i));
            prop_assert!(pool.occupied);
        }
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.arm(100);
        prop_assert!(!link.expired(30_000_000_009));
        prop_assert_eq!(link.expired(30_000_000_010),count!=0);
        if count!=0 {
            let range=sender_range(first,first.wrapping_add(u32::from(count/2)-1));
            c.link(&range,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert!(!links[0].as_ref().ok_or(Error::Sequence)?.expired(30_000_000_100));
        }
    }

    #[test]
    fn publisher_buffer_pressure(start in any::<u32>(), held in 0u32..=8) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=second_senders(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.pressure(&sessions,true,0,&mut []).is_err());
        let n=link.pressure(&sessions,true,5,&mut out)?;
        prop_assert_eq!(out[n-1],0);
        prop_assert_eq!(&out[19..21],b"\x52\x08");
        for i in 0..held {
            let frame=publish_second(0,start.wrapping_add(i),false)?;
            let action=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(action,Some(Action::Publish{index:0,length:1,properties:2}));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            let n=link.published(&sessions,Outcome::Accepted,&mut out)?;
            if n>26 {prop_assert_eq!(out[n-1],0);}
        }
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.pressure(&sessions,true,10,&mut out)?,0);
        prop_assert!(!link.expired(30_000_000_004));
        prop_assert!(link.expired(30_000_000_005));
        prop_assert!(link.pressure(&sessions,false,11,&mut []).is_err());
        let n=link.pressure(&sessions,false,12,&mut out)?;
        prop_assert_eq!(u32::from(out[n-1]),8-held);
        prop_assert_eq!(link.pressure(&sessions,false,13,&mut out)?,0);
        prop_assert!(!link.expired(30_000_000_005));
    }

    #[test]
    fn publisher_tag_scope(
        tag in prop::collection::vec(any::<u8>(), 0..=32),
        id in any::<u32>(), first in any::<bool>(), settle in any::<bool>(),
        peer in 0u8..=1, fragmented in any::<bool>(), variant in 0..4u8,
    ) {
        let mut out = [0; 512];
        let mut sessions = [Session::default(); 4];
        let mut pool = payloads::Pool::<4096>::new();
        let mut links = [const { None }; 2];
        let c = second_senders(&mut out, &mut sessions, &mut links, &mut pool)?;
        let mut second = tag.clone();
        match variant {
            1 => second.push(0),
            2 => { second.pop(); }
            3 => { if let Some(byte) = second.last_mut() { *byte ^= 1; } }
            _ => {}
        }
        let invalid = second.len() > 32 || (second == tag && peer == 0 && !first && !settle);
        for (i, (handle, bytes)) in [(0, &tag), (peer, &second)].into_iter().enumerate() {
            let mut fields = vec![0x52, handle, 0x70];
            fields.extend_from_slice(&id.wrapping_add(u32::try_from(i)?).to_be_bytes());
            fields.extend_from_slice(&[0xa0, u8::try_from(bytes.len())?]);
            fields.extend_from_slice(bytes);
            fields.push(0x43);
            let more = fragmented && i == 1;
            let count = if more {
                fields.extend_from_slice(b"@A");
                6
            } else if i == 0 && first {
                fields.extend_from_slice(b"@@P\0");
                7
            } else { 4 };
            let frame = transfer(count, &fields, b"\0Su\xa0\x01x")?;
            let result = c.link(&frame, &mut sessions, &mut links, &mut pool, &mut out)?;
            if i == 1 && invalid {
                let Some(Action::Reply(n)) = result else {
                    return Err(TestCaseError::fail("duplicate or oversized tag reached publish"));
                };
                prop_assert_eq!(out[10], 0x16);
                prop_assert!(out[..n].windows(18).any(|s| s == b"amqp:invalid-field"));
                prop_assert!(!pool.occupied);
            } else if more {
                prop_assert_eq!(result, Some(Action::Reply(24)));
                prop_assert!(pool.occupied);
                links[usize::from(handle)].as_mut().ok_or(Error::Sequence)?.discard(&mut pool);
            } else {
                prop_assert_eq!(result, Some(Action::Publish { index: usize::from(handle), length: 1, properties: 2 }));
                links[usize::from(handle)].as_mut().ok_or(Error::Sequence)?.published(
                    &sessions, Outcome::Released, &mut out,
                )?;
            }
            if i == 0 && settle {
                c.link(&sender_range(id, id), &mut sessions, &mut links, &mut pool, &mut out)?;
            }
        }
    }

    #[test]
    fn publisher_second_credit(start in any::<u32>(), first in any::<[bool;8]>(), offset in 0u32..8) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=second_senders(&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut credit=8;
        let mut released=0;
        for (i,override_mode) in first.into_iter().enumerate(){
            let seq=u32::try_from(i)?;
            let frame=publish_second(0,start.wrapping_add(seq),override_mode)?;
            let action=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(action,Some(Action::Publish{index:0,length:1,properties:2}));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            let n=link.published(&sessions,Outcome::Accepted,&mut out)?;
            prop_assert_eq!(out[21],if override_mode{0x41}else{0x42});
            if !override_mode{credit-=1;released+=u8::from(seq>=offset);}
            if n>26{prop_assert_eq!(out[n-1],credit);}
        }
        let range=sender_range(start.wrapping_add(offset),start.wrapping_add(7));
        let result=c.link(&range,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(result,Some(Action::Reply(if released>0{36}else{0})));
        if released>0{prop_assert_eq!(out[35],credit+released);}
        prop_assert_eq!(c.link(&range,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
    }
}

#[test]
fn publisher_second_range_and_timeout() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut pool = payloads::Pool::<4096>::new();
    let mut links = [const { None }; 2];
    let c = second_senders(&mut out, &mut sessions, &mut links, &mut pool)?;
    for (id, handle) in [(u32::MAX, 0), (0, 1), (1, 0), (2, 0)] {
        let frame = publish_second(handle, id, false)?;
        assert!(matches!(
            c.link(&frame, &mut sessions, &mut links, &mut pool, &mut out)?,
            Some(Action::Publish { .. })
        ));
        let link = links[usize::from(handle)].as_mut().ok_or(Error::Sequence)?;
        link.published(&sessions, Outcome::Released, &mut out)?;
        link.arm(u64::from(id.wrapping_add(1)));
    }
    let Some(Action::MoreCredit { length, mut cursor }) = c.link(
        &sender_range(u32::MAX, 0),
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out[..40],
    )?
    else {
        return Err(Error::Sequence);
    };
    assert_eq!((length, out[35]), (36, 6));
    assert_eq!(
        cursor.write(&sessions, &mut links, &mut out[..40])?,
        (36, false)
    );
    assert_eq!(out[35], 8);
    let now = 30_000_000_002;
    assert!(!links[1].as_ref().ok_or(Error::Sequence)?.expired(now));
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    assert!(!link.expired(now - 1));
    link.timeout(now, &mut pool, &mut out)?;
    assert_eq!(out[10], 0x16);
    assert!(!link.expired(now));
    assert!(link.expired(now + 10_000_000_000));
    Ok(())
}

proptest! {
    #[test]
    fn publisher_window(session in any::<u32>(), first in any::<u32>(), outcomes in prop::collection::vec((any::<bool>(),any::<bool>()), 8..32)) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=ready_sender(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_incoming=session;
        let mut left=8u8;
        for (i,(accept,settled)) in outcomes.into_iter().enumerate() {
            let count=u32::try_from(i)?;
            let id=first.wrapping_add(count);
            let mut fields=vec![0x43,0x70];
            fields.extend_from_slice(&id.to_be_bytes());
            fields.extend_from_slice(b"\xa0\x01tC");
            fields.push(if settled {0x41} else {0x42});
            let frame=transfer(5,&fields,b"\0Su\xa0\x01x")?;
            let action=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(action,Some(Action::Publish{index:0,length:1,properties:2}));
            let outcome=if accept {Outcome::Accepted} else {Outcome::Released};
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            let n=link.published(&sessions,outcome,&mut out)?;
            let offset = if settled {0} else {26};
            if !settled {
                prop_assert_eq!(out[10],0x15);
                prop_assert_eq!(&out[16..20],&id.to_be_bytes());
                prop_assert_eq!(out[24],if accept {0x24}else{0x26});
            }
            left-=1;
            let incoming = session.wrapping_add(count+1);
            let refresh = (settled && !accept) || (count+1)%4==0 || incoming%4==0;
            prop_assert_eq!(n,offset+usize::from(refresh)*36);
            if refresh {
                prop_assert_eq!(out[offset+10],0x13);
                prop_assert_eq!(&out[offset+15..offset+19],&incoming.to_be_bytes());
                prop_assert_eq!(&out[offset+19..offset+21],b"\x52\x08");
                prop_assert_eq!(&out[n-6..n-2],&(count+1).to_be_bytes());
                prop_assert_eq!(&out[n-2..n],b"\x52\x08");
                left=8;
            }
            prop_assert!(left>4);
        }
    }

    #[test]
    fn fragmented_delivery(body in prop::collection::vec(any::<u8>(),0..1016),
        cut in 0usize..1024, step in 1usize..256, repeat in any::<bool>(), settle in any::<bool>()){
        let mut out=[0;800];
        let mut pool=payloads::Pool::<1024>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let c=ready_sender(&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut data=b"\0\x53\x75\xb0".to_vec();
        data.extend_from_slice(&u32::try_from(body.len()).map_err(|_|Error::Capacity)?.to_be_bytes());
        data.extend_from_slice(&body);
        let cut=cut.min(data.len());
        let start=transfer(6,FIRST,&data[..cut])?;
        prop_assert_eq!(c.link(&start,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(24)));
        prop_assert!(pool.occupied);
        let mut frames=1;
        for chunk in data[cut..].chunks(step){
            let fields=if repeat{FIRST}else{b"\x43\x40\x40\x40\x40\x41"};
            let frame=transfer(6,fields,chunk)?;
            prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(24)));
            prop_assert_eq!(out[10],0x13);
            frames+=1;
        }
        let mut fields=b"CR\x7f\x70".to_vec();
        fields.extend_from_slice(&u32::to_be_bytes(frames));
        fields.extend_from_slice(b"R\x7eCR\x01C@BA");
        let echo=packet(0x13,3,10,&fields);
        let Some(Action::Reply(n))=c.link(&echo,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing credit echo"));
        };
        prop_assert!(out[..n].ends_with(b"\x70\0\0\0\x01\x52\x07"));
        let last=if settle{transfer(5,b"\x43\x40\x40\x40\x41",&[])?}else{transfer(1,b"\x43",&[])?};
        prop_assert_eq!(c.link(&last,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Publish{index:0,length:body.len(),properties:2}));
        prop_assert_eq!(sessions[0].next_incoming,frames+1);
        prop_assert_eq!(sessions[0].next_delivery,Some(1));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.payload(&mut pool,&last,body.len())?,body.as_slice());
        link.discard(&mut pool);
        prop_assert!(!pool.occupied);
        let n=link.published(&sessions,Outcome::Accepted,&mut out)?;
        let refresh=(frames+1).is_multiple_of(4);
        prop_assert_eq!(n,usize::from(!settle)*26 + usize::from(refresh)*36);
        if refresh {
            prop_assert!(out[..n].ends_with(b"\x70\0\0\0\x01\x52\x08"));
        }
        if n>0 {
            prop_assert_eq!(out[10],if settle{0x13}else{0x15});
        }
    }
}

#[test]
fn reservations_released_on_every_exit() -> Result<(), Error> {
    for (frame, code) in [
        (
            transfer(10, b"\x43\x40\x40\x40\x40\x41\x40\x40\x40\x41", b"ignored")?,
            Some(0x13),
        ),
        (transfer(2, b"\x43\x52\x01", b"")?, Some(0x16)),
        (transfer(3, b"\x43\x40\xa0\x01z", b"")?, Some(0x16)),
        (transfer(4, b"\x43\x40\x40\x52\x01", b"")?, Some(0x16)),
        (transfer(1, b"\x43", &[0; 32])?, Some(0x16)),
        (transfer(1, b"\x43", b"truncated")?, Some(0x16)),
        (packet(0x16, 3, 2, b"\x43\x41"), Some(0x16)),
        (packet(0x17, 3, 0, b""), None),
    ] {
        let mut out = [0; 800];
        let mut pool = payloads::Pool::<32>::new();
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        let c = ready_sender(&mut out, &mut sessions, &mut links, &mut pool)?;
        c.link(
            &transfer(6, FIRST, b"\0\x53")?,
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )?;
        assert!(pool.occupied);
        let link = links[0].as_mut().ok_or(Error::Sequence)?;
        link.arm(3);
        link.arm(10);
        assert!(!link.expired(30_000_000_002));
        assert!(link.expired(30_000_000_003));
        let action = c.link(&frame, &mut sessions, &mut links, &mut pool, &mut out)?;
        assert_eq!(action.map(|_| out[10]), code);
        assert!(!pool.occupied);
    }
    Ok(())
}

#[test]
fn unavailable_reservation_refuses_only_this_link() -> Result<(), Error> {
    let mut out = [0; 800];
    let mut pool = payloads::Pool::<16>::new();
    pool.occupied = true;
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let c = ready_sender(&mut out, &mut sessions, &mut links, &mut pool)?;
    let Some(Action::Reply(n)) = c.link(
        &transfer(6, FIRST, b"a")?,
        &mut sessions,
        &mut links,
        &mut pool,
        &mut out,
    )?
    else {
        return Err(Error::Sequence);
    };
    assert!(pool.occupied);
    assert_eq!(out[10], 0x16);
    let end = size(&out[..n], false, 512, 0)?;
    assert_eq!(out[end + 10], 0x13);
    assert_eq!(c.phase(), Phase::Ready);
    Ok(())
}

#[path = "support/receiver.rs"]
mod receiver;
use amqp_sql_protocol::{amqp10::Link, amqp091::Message};

fn ready_receiver(
    out: &mut [u8],
    sessions: &mut [Session],
    links: &mut [Option<Link>],
    pool: &mut impl amqp_sql_protocol::amqp10::Payloads,
) -> Result<Connection, Error> {
    receiver_at(receiver::SOURCE, out, sessions, links, pool)
}

fn receiver_at(
    source: &[u8],
    out: &mut [u8],
    sessions: &mut [Session],
    links: &mut [Option<Link>],
    pool: &mut impl amqp_sql_protocol::amqp10::Payloads,
) -> Result<Connection, Error> {
    let mut c = authenticated(out)?;
    c.receive(&packet(0x10, 0, 1, b"\xa1\x01x"), &Login, sessions, out)?;
    c.receive(
        &packet(0x11, 0, 4, b"\x40\x43\x52\x7f\x52\x7f"),
        &Login,
        sessions,
        out,
    )?;
    assert_eq!(
        c.link(source, sessions, links, pool, out)?,
        Some(Action::Subscribe(0))
    );
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    link.subscribed(None, out)?;
    assert!(!link.writable(sessions));
    assert_eq!(
        c.link(receiver::CREDIT, sessions, links, pool, out)?,
        Some(Action::Reply(0))
    );
    Ok(c)
}

proptest! {
    #[test]
    fn activity_only_changes_on_promotion(classic in any::<bool>(), probes in 0..24usize, short in 0..40usize) {
        let mut out = [0; 512];
        let mut pool = payloads::Pool::<4096>::new();
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
        let link = links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.needs_activity());
        if classic {
            prop_assert_eq!(link.activity(&sessions, None, &mut out)?, 0);
        } else {
            for active in [false, true] {
                prop_assert_eq!(link.activity(&sessions, Some(active), &mut out[..short]), Err(Error::Capacity));
                prop_assert!(link.needs_activity());
                let n = link.activity(&sessions, Some(active), &mut out)?;
                prop_assert_eq!(size(&out[..n], false, 512, 0)?, n);
                prop_assert_eq!(out[10], 0x13);
                prop_assert_eq!(out[13], 11);
                prop_assert!(out[..n-1].ends_with(b"\x40\xc1\x13\x02\xa3\x0frabbitmq:active"));
                prop_assert_eq!(out[n-1], if active {0x41} else {0x42});
                for _ in 0..probes {
                    prop_assert_eq!(link.activity(&sessions, Some(active), &mut out)?, 0);
                }
            }
        }
        prop_assert!(!link.needs_activity());
        prop_assert!(link.writable(&sessions));
        prop_assert_eq!(sessions[0].next_outgoing, 0);
    }

    #[test]
    fn outbound_frame_budget(body in prop::collection::vec(any::<u8>(),0..12000),limit in 512usize..2048,again in any::<bool>(),timeout in any::<bool>()){
        let mut out=[0;2048];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let mut data=Vec::new();
        let message=Message{properties:&[0,0],body:&body};
        let mut frames=0;
        for i in 0..32{
            let (n,done)=link.send(&mut sessions,&message,again,&mut out[..limit])?;
            prop_assert!(n<=limit);
            prop_assert_eq!(size(&out[..n],false,2048,0)?,n);
            prop_assert_eq!(out[10],0x14);
            let start=13+usize::from(out[12]);
            prop_assert_eq!(out[start-1],if done{0x42}else{0x41});
            prop_assert_eq!(start,if i==0{33}else{24});
            data.extend_from_slice(&out[start..n]);
            frames+=1;
            if done{break}
        }
        prop_assert_eq!(sessions[0].next_outgoing,frames);
        prop_assert_eq!(sessions[0].next_send_id,1);
        prop_assert_eq!(sessions[0].incoming_window,127-frames);
        prop_assert!(!link.writable(&sessions));
        let offset=if again{13}else{0};
        prop_assert_eq!(&data[offset..offset+4],b"\0\x53\x75\xb0");
        prop_assert_eq!(&data[offset+8..],body.as_slice());
        if timeout{
            prop_assert!(link.released(&mut out[..8]).is_err());
            let n=link.released(&mut out)?;
            prop_assert_eq!(size(&out[..n],false,2048,0)?,n);
            prop_assert!(out[..n].ends_with(b"\x40\x41\0\x53\x26\x45"));
            prop_assert!(link.released(&mut out).is_err());
            prop_assert_eq!(c.link(receiver::ACCEPT,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            return Ok(());
        }
        let action=c.link(receiver::ACCEPT,&mut sessions,&mut links,&mut pool,&mut out)?.ok_or(Error::Sequence)?;
        prop_assert_eq!(action,Action::Settle{transaction:None,index:0,requeue:false,failed:false,undeliverable:false,annotations:0,reply:false,first:0,last:0});
        prop_assert_eq!(Link::committed(&mut links,action,&mut out)?,Action::Reply(0));
        prop_assert!(!links[0].as_ref().ok_or(Error::Sequence)?.writable(&sessions));
    }

    #[test]
    fn arbitrary_basic_properties(bytes in prop::collection::vec(any::<u8>(),0..512)){
        let mut out=[0;512];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&bytes,body:b"x"};
        let checked=link.check_message(&message,false);
        let sent=link.send(&mut sessions,&message,false,&mut out);
        prop_assert_eq!(checked,sent.map(|_|()));
        if let Ok((n,_))=sent{
            prop_assert!(amqp_sql_protocol::amqp091::publish::validate_properties(&bytes).is_ok());
            prop_assert_eq!(size(&out[..n],false,512,0)?,n);
        }else{
            prop_assert_eq!(sessions[0].next_send_id,0);
            prop_assert!(link.writable(&sessions));
        }
    }
}

#[test]
fn sender_window_and_drain() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut pool = payloads::Pool::<4096>::new();
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let c = ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    let drain = packet(
        0x13,
        0,
        9,
        b"\x43\x52\x01\x43\x52\x7f\x43\x43\x52\x03\x40\x41",
    );
    c.link(&drain, &mut sessions, &mut links, &mut pool, &mut out)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let n = link.drained(&sessions, &mut out)?;
    assert_eq!(out[n - 1], 0x41);
    assert!(!link.writable(&sessions));
    let credit = packet(0x13, 0, 7, b"\x43\x52\x01\x43\x52\x7f\x43\x52\x03\x52\x01");
    c.link(&credit, &mut sessions, &mut links, &mut pool, &mut out)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let message = Message {
        properties: &[0, 0],
        body: &[0; 640],
    };
    assert_eq!(
        link.send(&mut sessions, &message, false, &mut out)?,
        (512, false)
    );
    assert!(!link.writable(&sessions));
    let window = packet(0x13, 0, 4, b"\x52\x01\x52\x01\x43\x52\x7f");
    c.link(&window, &mut sessions, &mut links, &mut pool, &mut out)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    assert!(link.send(&mut sessions, &message, false, &mut out)?.1);
    Ok(())
}

use amqp_sql_protocol::amqp10::decode_message;

proptest! {
    #[test]
    fn typed_metadata_survives_fragmentation(blob in prop::collection::vec(any::<u8>(),0..3900),bits in any::<u64>(),limit in 512usize..1024){
        let mut table=b"\x03x-at\x01\x0btraceparentS\0\0\0\x03abc\x01dd".to_vec();
        table.extend_from_slice(&bits.to_be_bytes());
        table.extend_from_slice(b"\x01bx");
        table.extend_from_slice(&u32::try_from(blob.len())?.to_be_bytes());
        table.extend_from_slice(&blob);
        let mut basic=b"\x38\x80".to_vec();
        basic.extend_from_slice(&u32::try_from(table.len())?.to_be_bytes());
        basic.extend(table);
        basic.extend_from_slice(b"\x02\x07\x02id");
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&basic,body:b"payload"};
        let mut encoded=Vec::new();
        for _ in 0..12{
            let (n,done)=link.send(&mut sessions,&message,false,&mut out[..limit])?;
            encoded.extend_from_slice(&out[13+usize::from(out[12])..n]);
            if done{break}
        }
        let mut scratch=[0;4096];
        let (body,n)=decode_message(&encoded,&mut scratch)?;
        prop_assert_eq!(&encoded[encoded.len()-body..],message.body);
        prop_assert_eq!(&scratch[..n],basic.as_slice());
        prop_assert_eq!(decode_message(&encoded,&mut scratch[..n-1]),Err(Error::Capacity));
    }
}

#[test]
fn reject_ambiguous_sections_and_malformed_maps() {
    let mut scratch = [0; 4096];
    for invalid in [
        &b"\0Sp\x45\0Sp\x45"[..],
        b"\0Ss\x45\0Sp\x45",
        b"\0St\xc1\x05\x01\xa1\x01a\x41",
        b"\0St\xc1\x09\x04\xa1\x01a\x41\xa1\x01a\x42",
        b"\0St\xc1\x07\x02\xa1\x03x-a\x41",
        b"\0Sr\xc1\x05\x02\xa3\x01a\x41",
        b"\0St\xd1\0\0\0\x04\0\0\x02\x02",
        b"\0St\xc1\x05\x02\xa1\x01a\x45",
        b"\0Sw\xa0\0",
    ] {
        let data = [invalid, b"\0Su\xa0\0"].concat();
        assert_eq!(decode_message(&data, &mut scratch), Err(Error::Encoding));
    }
}

#[test]
fn metadata_capacity_is_inclusive() -> Result<(), Error> {
    let mut scratch = [0; 4096];
    for size in [4063u32, 4064] {
        let mut wire = b"\0St\xd1".to_vec();
        wire.extend_from_slice(&(size + 12).to_be_bytes());
        wire.extend_from_slice(b"\0\0\0\x02\xa1\x01k\xb0");
        wire.extend_from_slice(&size.to_be_bytes());
        wire.resize(wire.len() + size as usize, 0);
        wire.extend_from_slice(b"\0Su\xa0\0");
        let result = decode_message(&wire, &mut scratch);
        if size == 4063 {
            assert_eq!(result?, (0, 4076));
            let message = Message {
                properties: &scratch[..4076],
                body: b"",
            };
            assert_eq!(message.header(1, &mut [0; 4096], 4096), Ok(4096));
        } else {
            assert_eq!(result, Err(Error::Capacity));
        }
    }
    Ok(())
}

#[test]
fn scalar_types_and_compact_numbers() -> Result<(), Error> {
    for (wire, basic) in [
        (&b"\x40"[..], &b"V"[..]),
        (b"\x42", b"t\0"),
        (b"\x56\x01", b"t\x01"),
        (b"\x51\xff", b"b\xff"),
        (b"\x50\xff", b"B\xff"),
        (b"\x60\xff\xff", b"u\xff\xff"),
        (b"\x61\xff\xff", b"s\xff\xff"),
        (b"\x43", b"i\0\0\0\0"),
        (b"\x52\xff", b"i\0\0\0\xff"),
        (b"\x54\x80", b"I\xff\xff\xff\x80"),
        (b"\x44", b"l\0\0\0\0\0\0\0\0"),
        (b"\x53\xff", b"l\0\0\0\0\0\0\0\xff"),
        (b"\x55\xfe", b"L\xff\xff\xff\xff\xff\xff\xff\xfe"),
        (b"\x72\x3f\xa0\0\0", b"f\x3f\xa0\0\0"),
        (b"\x82\x3f\xf4\0\0\0\0\0\0", b"d\x3f\xf4\0\0\0\0\0\0"),
        (b"\xa1\x02hi", b"S\0\0\0\x02hi"),
        (b"\xa0\x01\xff", b"x\0\0\0\x01\xff"),
    ] {
        let size = u8::try_from(wire.len() + 4).map_err(|_| Error::Capacity)?;
        let message = [
            &b"\0St\xc1"[..],
            &[size],
            b"\x02\xa1\x01k",
            wire,
            b"\0Su\xa0\0",
        ]
        .concat();
        let mut out = [0; 512];
        let (body, n) = decode_message(&message, &mut out)?;
        assert_eq!(body, 0);
        assert_eq!(&out[8..n], basic);
        let mut pool = payloads::Pool::<4096>::new();
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        let mut frame = [0; 512];
        ready_receiver(&mut frame, &mut sessions, &mut links, &mut pool)?;
        let link = links[0].as_mut().ok_or(Error::Sequence)?;
        let message = Message {
            properties: &out[..n],
            body: b"",
        };
        let (len, done) = link.send(&mut sessions, &message, false, &mut frame)?;
        assert!(done);
        let mut decoded = [0; 512];
        assert_eq!(decode_message(&frame[33..len], &mut decoded)?, (0, n));
        assert_eq!(&decoded[..n], message.properties);
    }
    Ok(())
}

proptest! {
    #[test]
    fn exchange_slot_handoff(subject in "[a-z./]{0,255}",explicit in any::<bool>(),body in prop::collection::vec(any::<u8>(),0..1200),cut in 0usize..1500){
        use amqp_sql_protocol::amqp10::Payloads;
        let mut out=[0;800];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<2048>::new();
        let address:&[u8]=if explicit{b"/exchanges/e%2Fx/a%2Fb"}else{b"/exchanges/e%2Fx"};
        let c=sender_at(address,&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut data=b"\0Ss\xd0".to_vec();
        data.extend_from_slice(&u32::try_from(subject.len()+9).map_err(|_|Error::Capacity)?.to_be_bytes());
        data.extend_from_slice(b"\0\0\0\x04@@@\xa1");
        data.push(u8::try_from(subject.len()).map_err(|_|Error::Capacity)?);
        data.extend_from_slice(subject.as_bytes());
        data.extend_from_slice(b"\0Su\xb0");
        data.extend_from_slice(&u32::try_from(body.len()).map_err(|_|Error::Capacity)?.to_be_bytes());
        data.extend_from_slice(&body);
        let last=if cut<data.len(){
            let first=transfer(6,FIRST,&data[..cut])?;
            prop_assert_eq!(c.link(&first,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(24)));
            transfer(1,b"\x43",&data[cut..])?
        }else{transfer(4,b"\x43\x43\xa0\x01t\x43",&data)?};
        let action=c.link(&last,&mut sessions,&mut links,&mut pool,&mut out)?;
        let mut expected=b"\x20\0".to_vec();
        expected.extend_from_slice(&u32::try_from(20+subject.len())?.to_be_bytes());
        expected.extend_from_slice(b"\x0ex-amqp-subjectS");
        expected.extend_from_slice(&u32::try_from(subject.len())?.to_be_bytes());
        expected.extend_from_slice(subject.as_bytes());
        prop_assert_eq!(action,Some(Action::Publish{index:0,length:body.len(),properties:expected.len()}));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let (token,publish)=link.take_exchange(&mut pool,body.len(),&out[..expected.len()])?;
        link.discard(&mut pool);
        prop_assert!(pool.occupied);
        prop_assert_eq!(publish.exchange_id,Some(91));
        prop_assert_eq!(publish.exchange(),b"e/x");
        prop_assert_eq!(publish.key(),if explicit{&b"a/b"[..]}else{subject.as_bytes()});
        let message=publish.message(pool.bytes(token).ok_or(Error::Capacity)?).ok_or(Error::Encoding)?;
        prop_assert_eq!(message.properties,expected.as_slice());
        prop_assert_eq!(message.body,body.as_slice());
        pool.release(token);
        prop_assert!(!pool.occupied);
    }
}

#[test]
fn exchange_exhaustion_and_oversized_subject_detach() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::Payloads;
    for exhausted in [true, false] {
        let mut out = [0; 800];
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        let mut pool = payloads::Pool::<4096>::new();
        let c = sender_at(
            b"/exchanges/e",
            &mut out,
            &mut sessions,
            &mut links,
            &mut pool,
        )?;
        let other = if exhausted { pool.acquire() } else { None };
        let mut data = b"\0Ss\xd0\0\0\x01\x0c\0\0\0\x04@@@\xb1\0\0\x01\0".to_vec();
        data.extend_from_slice(&[b'x'; 256]);
        data.extend_from_slice(b"\0Su\xa0\0");
        let frame = transfer(4, b"\x43\x43\xa0\x01t\x43", &data)?;
        let Some(Action::Reply(n)) =
            c.link(&frame, &mut sessions, &mut links, &mut pool, &mut out)?
        else {
            return Err(Error::Sequence);
        };
        let condition: &[u8] = if exhausted {
            b"amqp:resource-limit-exceeded"
        } else {
            b"amqp:invalid-field"
        };
        assert!(out[..n].windows(condition.len()).any(|w| w == condition));
        assert_eq!(pool.occupied, exhausted);
        if let Some(token) = other {
            pool.release(token);
        }
        assert!(!pool.occupied);
    }
    Ok(())
}

proptest! {
    #[test]
    fn presettled_credit_and_continuations(body in prop::collection::vec(any::<u8>(),0..12000),limit in 512usize..1024){
        let mut out=[0;1024];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=receiver_at(receiver::SETTLED,&mut out,&mut sessions,&mut links,&mut pool)?;
        let flow=packet(0x13,0,7,b"\x43\x52\x7f\x43\x52\x7f\x43\x43\x52\x02");
        c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?;
        for id in 0u32..2{
            let message=Message{properties:&[0,0],body:&body};
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert!(link.presettled());
            link.check_message(&message,false)?;
            prop_assert_eq!(sessions[0].next_send_id,id);
            let mut encoded=Vec::new();
            for frame in 0..32{
                let link=links[0].as_mut().ok_or(Error::Sequence)?;
                let (n,done)=link.send(&mut sessions,&message,false,&mut out[..limit])?;
                let start=13+usize::from(out[12]);
                prop_assert_eq!(out[start-2],if frame==0{0x41}else{0x40});
                if frame==0{prop_assert_eq!(&out[20..24],&id.to_be_bytes())}
                encoded.extend_from_slice(&out[start..n]);
                // A stale disposition must never select a settled transfer,
                // even while its session window is carrying continuations.
                prop_assert_eq!(c.link(receiver::ACCEPT,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
                if done{break}
            }
            prop_assert_eq!(&encoded[8..],body.as_slice());
            prop_assert_eq!(links[0].as_ref().ok_or(Error::Sequence)?.writable(&sessions),id==0);
        }
    }
}

#[test]
fn presettled_size_limit_includes_metadata() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let mut pool = payloads::Pool::<4096>::new();
    let mut fields = receiver::SETTLED[14..].to_vec();
    fields.extend_from_slice(b"\x40\x40\x40\x40\x53\x09");
    let source = packet(0x12, 0, 11, &fields);
    receiver_at(&source, &mut out, &mut sessions, &mut links, &mut pool)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let message = Message {
        properties: &[0, 0],
        body: b"x",
    };
    assert_eq!(link.check_message(&message, true), Err(Error::Capacity));
    assert_eq!(
        link.send(&mut sessions, &message, true, &mut out),
        Err(Error::Capacity)
    );
    assert_eq!(sessions[0].next_send_id, 0);
    assert_eq!(sessions[0].incoming_window, 127);
    link.check_message(&message, false)?;
    assert_eq!(
        link.send(&mut sessions, &message, false, &mut out)?,
        (42, true)
    );
    Ok(())
}

#[test]
fn receiver_second_waits_for_sender_settlement() -> Result<(), Error> {
    for premature in [false, true] {
        let mut out = [0; 512];
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        let mut pool = payloads::Pool::<4096>::new();
        let mut source = receiver::SETTLED.to_vec();
        source[19..22].copy_from_slice(b"\x40\x50\x01");
        let c = receiver_at(&source, &mut out, &mut sessions, &mut links, &mut pool)?;
        let link = links[0].as_mut().ok_or(Error::Sequence)?;
        let message = Message {
            properties: &[0, 0],
            body: b"x",
        };
        link.send(&mut sessions, &message, false, &mut out)?;
        if premature {
            let Some(Action::End { channel, length }) = c.link(
                receiver::ACCEPT,
                &mut sessions,
                &mut links,
                &mut pool,
                &mut out,
            )?
            else {
                return Err(Error::Sequence);
            };
            assert_eq!(channel, 0);
            assert!(out[..length].ends_with(b"amqp:illegal-state"));
            assert!(links[0].is_none());
            continue;
        }
        let accept = packet(0x15, 0, 5, b"\x41\x43\x40\x42\0\x53\x24\x45");
        let action = c
            .link(&accept, &mut sessions, &mut links, &mut pool, &mut out)?
            .ok_or(Error::Sequence)?;
        assert!(matches!(action, Action::Settle { reply: true, .. }));
        let Action::Reply(n) = Link::committed(&mut links, action, &mut out)? else {
            return Err(Error::Sequence);
        };
        assert_eq!(size(&out[..n], false, 512, 0)?, n);
        assert_eq!(
            &out[10..n],
            b"\x15\xc0\x0d\x04\x42\x70\0\0\0\0\x70\0\0\0\0\x41"
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn creation_time_roundtrip(ms in prop_oneof![any::<i64>(), Just(i64::MIN), Just(i64::MAX), Just(-1000i64), Just(0i64), Just(1000i64)]) {
        let mut input=b"\0Ss\xc0\x13\x0a@@@@@@@@@\x83".to_vec();
        input.extend(ms.to_be_bytes());
        input.extend_from_slice(b"\0Su\xa0\x01x");
        let mut basic=[0;512];
        let (body,n)=decode_message(&input,&mut basic)?;
        prop_assert_eq!(body,1);
        prop_assert_eq!(basic[1]&64!=0,ms>=0);
        prop_assert_eq!(basic[0]&32!=0,ms<0 || ms%1000!=0);
        if ms>=0 {
            prop_assert_eq!(&basic[n-8..n],&(ms/1000).to_be_bytes());
        }
        let wire=deliver_properties(&basic[..n])?;
        prop_assert_eq!(&wire[12..30],&input[6..24]);
        let mut again=[0;512];
        prop_assert_eq!(decode_message(&wire,&mut again)?,(body,n));
        prop_assert_eq!(&again[..n],&basic[..n]);
        prop_assert_eq!(decode_message(&input,&mut again[..n-1]),Err(Error::Capacity));
    }
}

#[test]
fn creation_time_annotation_is_reserved() {
    let mut input = b"\0Sr\xc1\x18\x02\xa3\x14x-amqp-creation-time\x43".to_vec();
    input.extend_from_slice(b"\0Su\xa0\0");
    assert_eq!(decode_message(&input, &mut [0; 512]), Err(Error::Encoding));
}

proptest! {
    #[test]
    fn ttl_round_trip(ms in any::<u32>(), elapsed in any::<u32>(), acquired in any::<bool>()) {
        use amqp_sql_protocol::amqp091::publish::expiration;
        let mut input=vec![0,0x53,0x70,0xc0,9,4,0x40,0x40,0x70];
        input.extend_from_slice(&ms.to_be_bytes());
        input.push(if acquired {0x41} else {0x42});
        input.extend_from_slice(b"\0Su\xa0\0");
        let mut props=[0;512];
        let (_,n)=decode_message(&input,&mut props)?;
        prop_assert_eq!(expiration(&props[..n]),Ok(Some(i64::from(ms))));
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut frame=[0;512];
        ready_receiver(&mut frame,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let left=ms.saturating_sub(elapsed);
        link.delivery_expiry(Some(left), None)?;
        let message=Message{properties:&props[..n],body:b""};
        let (len,done)=link.send(&mut sessions,&message,false,&mut frame)?;
        prop_assert!(done);
        prop_assert_eq!(frame[47], if acquired {0x41} else {0x40});
        let (_,n)=decode_message(&frame[33..len],&mut props)?;
        prop_assert_eq!(expiration(&props[..n]),Ok(Some(i64::from(left))));
    }
}

fn with_expiry(ms: i64) -> Vec<u8> {
    let mut wire = b"\0Ss\xc0\x12\x09@@@@@@@@\x83".to_vec();
    wire.extend_from_slice(&ms.to_be_bytes());
    wire.extend_from_slice(b"\0Su\xa0\0");
    wire
}

proptest! {
    #[test]
    fn absolute_expiry_round_trip(ms in 1i64..=amqp_sql_protocol::amqp091::publish::MAX_TTL_MS,
                                  remaining in 1u32..=u32::MAX) {
        use amqp_sql_protocol::amqp10::decode_with_expiry;
        let mut props=[0;512];
        let wire=with_expiry(ms);
        let (body,n,absolute)=decode_with_expiry(&wire,&mut props)?;
        prop_assert_eq!((body,n,absolute),(0,2,Some(ms)));
        prop_assert_eq!(&props[..n],b"\0\0");
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut frame=[0;512];
        ready_receiver(&mut frame,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.delivery_expiry(Some(remaining),absolute)?;
        let message=Message{properties:&props[..n],body:b""};
        let (len,done)=link.send(&mut sessions,&message,false,&mut frame)?;
        prop_assert!(done);
        let (body,n,result)=decode_with_expiry(&frame[33..len],&mut props)?;
        prop_assert_eq!((body,result),(0,absolute));
        prop_assert_eq!(amqp_sql_protocol::amqp091::publish::expiration(&props[..n]),Ok(Some(i64::from(remaining))));
    }
}

#[test]
fn absolute_expiry_domain() {
    use amqp_sql_protocol::amqp10::decode_with_expiry;
    let mut props = [0; 512];
    for ms in [i64::MIN, -1, 0, 1, (1i64 << 53) - 1, 1i64 << 53, i64::MAX] {
        let mut wire = with_expiry(ms);
        let expected = if ms < (1i64 << 53) {
            Ok((0, 2, Some(ms.max(0))))
        } else {
            Err(Error::Encoding)
        };
        assert_eq!(decode_with_expiry(&wire, &mut props), expected);
        // Conversion to Basic bytes alone would silently lose this deadline.
        assert_eq!(decode_message(&wire, &mut props), Err(Error::Encoding));
        for n in 0..wire.len() {
            let result = decode_with_expiry(&wire[..n], &mut props);
            if n == wire.len() - 5 && ms < (1i64 << 53) {
                // A complete properties section with no body.
                assert_eq!(result, Ok((0, 11, Some(ms.max(0)))));
            } else {
                assert!(result.is_err());
            }
        }
        wire[14] = 0x81;
        assert_eq!(decode_with_expiry(&wire, &mut props), Err(Error::Encoding));
    }
}

proptest! {
    #[test]
    fn duplicate_receiver_preserves_original(handle in 1u8..8, full in any::<bool>()) {
        let mut out = [0; 512];
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 2];
        let mut pool = payloads::Pool::<4096>::new();
        let c = ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut fields = receiver::SOURCE[14..].to_vec();
        fields.splice(3..4, [0x52, handle]);
        let request = packet(0x12, 0, 6, &fields);
        let slots = if full {1} else {2};
        let action = c.link(&request,&mut sessions,&mut links[..slots],&mut pool,&mut out)?;
        if full {
            let Some(Action::End {length,..}) = action else {return Err(Error::Sequence.into())};
            prop_assert!(out[..length].ends_with(b"amqp:resource-limit-exceeded"));
            prop_assert!(links.iter().all(Option::is_none));
        } else {
            let Some(Action::Reply(n)) = action else {return Err(Error::Sequence.into())};
            let start = size(&out[..n],false,512,0)?;
            prop_assert_eq!(out[start+10],0x16);
            prop_assert!(out[..n].ends_with(b"amqp:resource-locked"));
            let detach = packet(0x16,0,2,&[0x52,handle,0x41]);
            prop_assert_eq!(c.link(&detach,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert!(links[0].as_ref().is_some_and(|l| l.writable(&sessions)));
            prop_assert!(links[1].is_none());
        }
    }
}

#[test]
fn directional_link_names_share_handle_space() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 3];
    let mut pool = payloads::Pool::<4096>::new();
    let c = ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    // The existing receiver has name R and handle zero.
    let mut fields =
        b"\xa1\x01R\x52\x00\x42\x40\x40\x40\0\x53\x29\xc0\x0f\x01\xa1\x0c/queues/work\x40\x40\x43"
            .to_vec();
    for handle in [1, 2, 0] {
        fields[4] = handle;
        let result = c.link(
            &packet(0x12, 0, 10, &fields),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        );
        if handle == 1 {
            assert_eq!(result, Ok(Some(Action::Lookup(1))));
        } else if handle == 2 {
            let Some(Action::Reply(n)) = result? else {
                return Err(Error::Sequence);
            };
            assert!(out[..n].ends_with(b"amqp:resource-locked"));
            assert!(links[0].as_ref().is_some_and(|l| l.writable(&sessions)));
        } else {
            let Some(Action::End { channel: 0, length }) = result? else {
                return Err(Error::Sequence);
            };
            assert!(out[..length].ends_with(b"amqp:session:handle-in-use"));
            assert!(links.iter().all(Option::is_none));
        }
    }
    Ok(())
}

proptest! {
    #[test]
    fn distribution_annotation_roundtrip(keys in prop::collection::vec("[a-z.]{0,20}",0..=16)){
        let mut list=Vec::new();
        for key in &keys {
            list.extend_from_slice(&[0xa1,u8::try_from(key.len())?]);
            list.extend_from_slice(key.as_bytes());
        }
        let mut wire=b"\0Sr\xd1".to_vec();
        wire.extend_from_slice(&u32::try_from(19+list.len())?.to_be_bytes());
        wire.extend_from_slice(b"\0\0\0\x02\xa3\x04x-cc\xd0");
        wire.extend_from_slice(&u32::try_from(list.len()+4)?.to_be_bytes());
        wire.extend_from_slice(&u32::try_from(keys.len())?.to_be_bytes());
        wire.extend_from_slice(&list);
        wire.extend_from_slice(b"\0Su\xa0\0");
        let mut props=[0;512];
        let (_,n)=decode_message(&wire,&mut props)?;
        let actual=amqp_sql_protocol::amqp091::distribution::visible_keys(b"primary",&props[..n])?;
        prop_assert!(actual.skip(1).eq(keys.iter().map(String::as_bytes)));
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut frame=[0;512];
        ready_receiver(&mut frame,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&props[..n],body:b""};
        let (len,done)=link.send(&mut sessions,&message,false,&mut frame)?;
        prop_assert!(done);
        let mut copy=[0;512];
        let (_,size)=decode_message(&frame[33..len],&mut copy)?;
        prop_assert_eq!(&copy[..size],&props[..n]);
    }
}

#[test]
fn invalid_distribution_annotations() {
    for wire in [
        b"\0Sr\xc1\x0d\x02\xa3\x04x-cc\xa1\x03foo\0Su\xa0\0".as_slice(),
        b"\0Sr\xc1\x0b\x02\xa3\x04x-cc\xc0\x02\x01\x40\0Su\xa0\0",
        b"\0St\xc1\x07\x02\xa1\x03BCC\x41\0Su\xa0\0",
        b"\0St\xc1\x06\x02\xa1\x02CC\x41\0Su\xa0\0",
    ] {
        assert_eq!(decode_message(wire, &mut [0; 512]), Err(Error::Encoding));
    }
}

proptest! {
    #[test]
    fn receiver_priority(value in prop_oneof![any::<i32>(),any::<i8>().prop_map(i32::from)],compact in any::<bool>()){
        let mut fields=receiver::SOURCE[14..].to_vec();
        // Skip target through desired-capabilities. A nested priority in
        // unrelated metadata must not override the top-level property.
        fields.extend_from_slice(b"@@@@@@@");
        let mut pairs=b"\xa3\x01k\xc1\x16\x02\xa3\x11rabbitmq:priority\x54\x05\xa3\x11rabbitmq:priority".to_vec();
        if compact && let Ok(v)=i8::try_from(value) {
            pairs.extend_from_slice(&[0x54,v.to_be_bytes()[0]]);
        } else {
            pairs.push(0x71);
            pairs.extend_from_slice(&value.to_be_bytes());
        }
        fields.extend_from_slice(&[0xc1,u8::try_from(pairs.len()+1)?,4]);
        fields.extend_from_slice(&pairs);
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        receiver_at(&packet(0x12,0,14,&fields),&mut out,&mut sessions,&mut links,&mut pool)?;
        prop_assert_eq!(links[0].as_ref().ok_or(Error::Sequence)?.consumer_priority(),value);
    }
}

fn modified_packet(entries: &[u8], count: u32) -> Result<Vec<u8>, Error> {
    let n = u32::try_from(entries.len()).map_err(|_| Error::Capacity)?;
    let mut fields = b"AC@B\0S\x27\xd0".to_vec();
    fields.extend((n + 15).to_be_bytes());
    fields.extend(b"\0\0\0\x03@@\xd1");
    fields.extend((n + 4).to_be_bytes());
    fields.extend(count.to_be_bytes());
    fields.extend(entries);
    Ok(packet(0x15, 0, 5, &fields))
}

proptest! {
    #[test]
    fn modified_annotations(key in "x-test-[a-z]{0,20}", data in prop::collection::vec(any::<u8>(),0..=255)) {
        let mut out=[0;4096];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.send(&mut sessions,&Message{properties:&[0,0],body:b"one"},false,&mut out)?;
        let mut entries=vec![0xa3,u8::try_from(key.len())?];
        entries.extend(key.as_bytes());
        entries.extend([0xa0,u8::try_from(data.len())?]);
        entries.extend(&data);
        let frame=modified_packet(&entries,2)?;
        let mut expected=vec![0x20,0];
        expected.extend(u32::try_from(key.len()+6+data.len())?.to_be_bytes());
        expected.push(u8::try_from(key.len())?);
        expected.extend(key.as_bytes());
        expected.push(b'x');
        expected.extend(u32::try_from(data.len())?.to_be_bytes());
        expected.extend(data);
        let result=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(result,Some(Action::Settle{transaction:None,index:0,requeue:true,failed:false,
            undeliverable:false,annotations:u16::try_from(expected.len())?,reply:true,first:0,last:0}));
        prop_assert_eq!(&out[..expected.len()],expected.as_slice());
        prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out[..expected.len()-1])?,Some(Action::AnnotationLimit(0)));
        let duplicate=modified_packet(&entries.repeat(2),4)?;
        prop_assert_eq!(c.link(&duplicate,&mut sessions,&mut links,&mut pool,&mut out),Err(Error::Encoding));
        prop_assert_eq!(links[0].as_ref().ok_or(Error::Sequence)?.matching(0,0).count(),1);
    }
}

#[test]
fn modified_rejects_reserved_fields() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut pool = payloads::Pool::<4096>::new();
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let c = ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    for key in [
        "app",
        "x-cc",
        "x-amqp-to",
        "x-amqp-subject",
        "x-amqp-binary-value",
        "x-death",
        "x-first-death-reason",
        "x-last-death-queue",
        "x-opt-deaths",
        "x-delivery-count",
        "x-acquired-count",
    ] {
        let mut entries = vec![0xa3, u8::try_from(key.len()).map_err(|_| Error::Capacity)?];
        entries.extend(key.as_bytes());
        entries.push(0x41);
        assert_eq!(
            c.link(
                &modified_packet(&entries, 2)?,
                &mut sessions,
                &mut links,
                &mut pool,
                &mut out
            ),
            Err(Error::Encoding)
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn retry_disposition(prior in prop_oneof![0u32..=255,any::<u32>()], failed in any::<bool>(), undeliverable in any::<bool>()){
        let mut out=[0;512];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&[0,0],body:b"retry"};
        link.check_message(&message,prior)?;
        let (n,done)=link.send(&mut sessions,&message,prior,&mut out)?;
        prop_assert!(done);
        let data=&out[33..n];
        if prior==0{
            prop_assert_eq!(data[2],0x75);
        }else if let Ok(small)=u8::try_from(prior) {
            prop_assert_eq!(&data[11..13],&[0x52,small]);
            prop_assert_eq!(data[4],8);
        }else{
            prop_assert_eq!(data[4],11);
            prop_assert_eq!(data[11],0x70);
            prop_assert_eq!(&data[12..16],&prior.to_be_bytes());
        }
        let mut fields=b"\x41\x43\x40\x41\x00\x53\x27\xc0\x03\x02".to_vec();
        fields.push(if failed{0x41}else{0x42});
        fields.push(if undeliverable{0x41}else{0x42});
        let action=c.link(&packet(0x15,0,5,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Settle{transaction:None,index:0,requeue:true,failed,undeliverable,annotations:0,reply:false,first:0,last:0}));
    }
}

proptest! {
    #[test]
    fn direct_reply_requires_settled_source(mode in 0u8..=2, suffix in "[a-f0-9]{36}"){
        let mut out=[0;512];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,0,4,b"\x40\x43\x52\x7f\x52\x7f"),&Login,&mut sessions,&mut out)?;
        let mut src=receiver::DIRECT.to_vec();
        src[20]=mode;
        let result=c.link(&src,&mut sessions,&mut links,&mut pool,&mut out)?;
        if mode==1{
            prop_assert_eq!(result,Some(Action::Subscribe(0)));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert!(link.direct_reply() && link.presettled());
            let addr=format!("amq.rabbitmq.reply-to.{suffix}");
            link.reply_address(addr.as_bytes())?;
            let n=link.subscribed(None,&mut out)?;
            prop_assert_eq!(size(&out[..n],false,512,0)?,n);
            prop_assert!(out[..n].windows(addr.len()).any(|s|s==addr.as_bytes()));
        }else{
            prop_assert!(matches!(result,Some(Action::Reply(_))));
        }
    }
}

proptest! {
    #[test]
    fn foreign_transaction_id(id in prop::collection::vec(any::<u8>(),0..=250)){
        use amqp_sql_protocol::amqp10::{Command,command};
        let mut bytes=b"\0Sw\0S2\xc0".to_vec();
        let n=u8::try_from(id.len())?;
        bytes.extend_from_slice(&[n+3,1,0xa0,n]);
        bytes.extend_from_slice(&id);
        let expected=id.as_slice().try_into().map_or(u64::MAX,u64::from_be_bytes);
        prop_assert_eq!(command(&bytes),Ok(Command::Discharge{id:expected,fail:false}));
        bytes[9]=0xa1;
        prop_assert!(command(&bytes).is_err());
    }

    #[test]
    fn local_transaction_command(id in any::<u64>(),fail in any::<bool>(),symbolic in any::<bool>()){
        use amqp_sql_protocol::amqp10::{Command,command};
        let mut bytes=b"\0SpE\0SsE\0Sw".to_vec();
        let declare=if symbolic{&b"\0\xa3\x11amqp:declare:list\xc0\x02\x01@"[..]}else{b"\0S1E"};
        bytes.extend_from_slice(declare);
        prop_assert_eq!(command(&bytes),Ok(Command::Declare));
        bytes.truncate(bytes.len()-declare.len());
        bytes.extend_from_slice(if symbolic{&b"\0\xa3\x13amqp:discharge:list"[..]}else{b"\0S2"});
        bytes.extend_from_slice(b"\xc0\x0c\x02\xa0\x08");
        bytes.extend_from_slice(&id.to_be_bytes());
        bytes.push(if fail{0x41}else{0x42});
        prop_assert_eq!(command(&bytes),Ok(Command::Discharge{id,fail}));
        for end in 0..bytes.len(){prop_assert!(command(&bytes[..end]).is_err());}
        bytes.push(0x40);
        prop_assert!(command(&bytes).is_err());
    }
}

proptest! {
    #[test]
    fn management_correlation_and_limits(id in prop::collection::vec(any::<u8>(),0..=255), ready in any::<u32>(), consumers in any::<u32>()){
        use amqp_sql_protocol::amqp10::management::{self,Operation};
        let mut data=b"\0Ss\xd0".to_vec();
        data.extend_from_slice(&[0;4]);
        data.extend_from_slice(b"\0\0\0\x05\xa0");
        data.push(u8::try_from(id.len())?);
        data.extend_from_slice(&id);
        data.extend_from_slice(b"\x40\xa1\x0d/queues/a%2Fb\xa1\x03GET\xa1\x03$me");
        // list32 size covers count and values
        let actual=u32::try_from(data.len()-8)?;
        data[4..8].copy_from_slice(&actual.to_be_bytes());
        let mut scratch=[0;512];
        let request=management::decode(&data,&mut scratch)?;
        prop_assert!(matches!(request.operation,Operation::Declare(d) if d.name==b"a/b" && d.passive));
        let mut out=[0;1024];
        let n=request.response(200,ready,consumers,3,&mut out)?;
        prop_assert_eq!(&out[21..23],&[0xa0,u8::try_from(id.len())?]);
        prop_assert_eq!(&out[23..23+id.len()],id.as_slice());
        prop_assert!(request.response(200,ready,consumers,3,&mut out[..n-1]).is_err());
        for len in 0..data.len(){
            prop_assert!(management::decode(&data[..len],&mut scratch).is_err());
        }
    }

    #[test]
    fn management_stream_configuration(seconds in 1i64..=9_007_199_254_740, bytes in 0i64..=i64::MAX) {
        use amqp_sql_protocol::amqp10::management::stored_arguments;
        let mut saved=vec![b'S'];
        saved.extend_from_slice(&bytes.to_be_bytes());
        saved.extend_from_slice(&(seconds*1000).to_be_bytes());
        let mut out=[0;256];
        let n=stored_arguments(&saved,false,0,None,None,&mut out)?;
        let age=format!("{seconds}s");
        prop_assert!(out[..n].ends_with(age.as_bytes()));
        prop_assert!(out[..n].windows(6).any(|s|s==b"stream"));
        prop_assert!(stored_arguments(&saved,true,0,None,None,&mut out).is_err());
        prop_assert!(stored_arguments(&saved,false,0,None,None,&mut out[..n-1]).is_err());
        saved[16]|=1;
        prop_assert!(stored_arguments(&saved,false,0,None,None,&mut out).is_err());
        prop_assert!(stored_arguments(&[],false,0,Some(b"\xff"),None,&mut out).is_err());
    }

    #[test]
    fn management_stored_configuration(length in 0i64..=i64::MAX,limit in -1i32..=i32::MAX,timeout in any::<u32>(),quorum in any::<bool>(),single in any::<bool>()){
        use amqp_sql_protocol::amqp10::management::{self,Operation};
        let mut saved=Vec::new();
        for v in [length,200,1,1000,60000]{saved.extend_from_slice(&v.to_be_bytes());}
        if single{saved.push(1);}
        saved.extend_from_slice(&[0,31]);
        saved.extend_from_slice(&limit.to_be_bytes());
        let mut map=[0;1024];
        let n=management::stored_arguments(&saved,quorum,timeout,Some(b""),Some(b"sink"),&mut map)?;
        let mut data=b"\0Ss\xc0\x1c\x05\x53\x01\x40\xa1\x0c/queues/work\xa1\x03PUT\xa1\x03$me\0Sw\xd1".to_vec();
        data.extend_from_slice(&u32::try_from(n+15)?.to_be_bytes());
        data.extend_from_slice(b"\0\0\0\x02\xa1\x09arguments");
        data.extend_from_slice(&map[..n]);
        let mut scratch=[0;1024];
        let req=management::decode(&data,&mut scratch)?;
        let Operation::Declare(d)=req.operation else{return Err(TestCaseError::fail("queue configuration rejected"))};
        prop_assert_eq!(d.quorum,quorum);
        prop_assert_eq!(d.single_active,single.then_some(true));
        prop_assert_eq!(d.consumer_timeout,(timeout>0).then_some(timeout));
        prop_assert_eq!(d.max_length,Some(length));
        prop_assert_eq!(d.delivery_limit,Some(limit));
        prop_assert_eq!(d.max_priority,(!quorum).then_some(31));
        prop_assert_eq!(d.dead_key,Some(b"sink".as_slice()));
    }
}

proptest! {
    #[test]
    fn management_drain(grants in prop::collection::vec(any::<u32>(),1..12), echo in any::<bool>(), retry in any::<bool>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};2];
        let mut pool=payloads::Pool::<4096>::new();
        let (mut c,_)=Connection::start(4096,4,8,&mut out)?;
        let mut input=&include_bytes!("../../../fuzz/corpus/amqp10/management-drain")[..];
        for _ in 0..6 {
            let n=c.input_size(&input[..8])?;
            let (frame,rest)=input.split_at(n);
            if c.link(frame,&mut sessions,&mut links,&mut pool,&mut out)?.is_none() {
                c.receive(frame,&Login,&mut sessions,&mut out)?;
            }
            input=rest;
        }
        let mut count=0u32;
        for grant in grants {
            let mut fields=b"CCCR\x7fR\x01p".to_vec();
            fields.extend_from_slice(&count.to_be_bytes());
            fields.push(0x70);
            fields.extend_from_slice(&grant.to_be_bytes());
            fields.extend_from_slice(&[0x40,0x41,if echo {0x41} else {0x42}]);
            let frame=packet(0x13,0,10,&fields);
            let n=if retry {
                prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out[..8]),Err(Error::Capacity));
                links[1].as_mut().ok_or(Error::Sequence)?.drained(&sessions,&mut out)?
            } else {
                let Some(Action::Reply(n))=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)? else {
                    return Err(TestCaseError::fail("missing drain response"));
                };
                n
            };
            count=count.wrapping_add(grant);
            prop_assert_eq!(n,size(&out[..n],false,512,0)?);
            prop_assert_eq!(out[10],0x13);
            prop_assert_eq!(&out[n-11..n-7],&count.to_be_bytes());
            prop_assert_eq!(&out[n-7..n],b"p\0\0\0\0@A");
            prop_assert_eq!(sessions[0].next_send_id,0);
            prop_assert_eq!(sessions[0].next_outgoing,0);
            prop_assert_eq!(links[1].as_mut().ok_or(Error::Sequence)?.drained(&sessions,&mut out)?,0);
        }
    }

    #[test]
    fn management_drain_stalled(grant in 1u8..=255, cancel in any::<bool>(), partial in any::<bool>()) {
        use amqp_sql_protocol::amqp10::management;
        let mut out=[0;4224];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};2];
        let mut pool=payloads::Pool::<4096>::new();
        let (c,_)=management_pair::request(&Login,512,&mut sessions,&mut links,&mut pool,&mut out)?;
        sessions[0].incoming_window=u32::from(partial);
        let response=[7;600];
        management::complete(0,&response,&mut links,&mut sessions,&mut pool,&mut out)?;
        prop_assert!(pool.occupied);
        let sent=u8::from(partial);
        let flow=|drain|packet(0x13,0,9,&[0x52,sent,0x43,0x52,1,0x52,127,0x52,1,0x52,sent,0x52,grant,0x40,drain]);
        prop_assert_eq!(c.link(&flow(0x41),&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
        if cancel {
            prop_assert_eq!(c.link(&flow(0x42),&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
        }
        let window=packet(0x13,0,4,&[0x52,sent,0x52,3,0x52,1,0x52,127]);
        let Some(Action::Reply(n))=c.link(&window,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing response"));
        };
        let mut rest=&out[..n];
        for _ in sent..2 {
            prop_assert_eq!(rest[10],0x14);
            rest=&rest[size(rest,false,512,0)?..];
        }
        if !cancel {
            let len=size(rest,false,512,0)?;
            prop_assert_eq!(rest[10],0x13);
            prop_assert_eq!(&rest[len-11..len-7],&(u32::from(sent)+u32::from(grant)).to_be_bytes());
            prop_assert_eq!(&rest[len-7..len],b"p\0\0\0\0@A");
            rest=&rest[len..];
        }
        prop_assert_eq!(rest[10],0x13);
        prop_assert_eq!(rest.len(),size(rest,false,512,0)?);
        prop_assert_eq!(rest.last(),Some(&1));
        prop_assert!(!pool.occupied);
        prop_assert_eq!(sessions[0].next_outgoing,2);
        prop_assert_eq!(sessions[0].next_send_id,1);
        prop_assert_eq!(links[1].as_ref().ok_or(Error::Sequence)?.writable(&sessions),cancel && (partial || grant>1));
    }

    #[test]
    fn management_fragments(
        maximum in prop_oneof![Just(512u32), 513u32..=4096],
        length in prop_oneof![Just(3800usize), 1usize..=3800],
        window in 1u32..=8,
        id in any::<u32>(),
    ) {
        use amqp_sql_protocol::amqp10::management;
        let mut out=[0;4224];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};2];
        let mut pool=payloads::Pool::<4096>::new();
        let (c,_)=management_pair::request(&Login,maximum,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(c.peer_frame(),maximum);
        prop_assert_eq!(management::capacity(&links,0,maximum)?,3800);
        sessions[0].next_send_id=id;
        sessions[0].incoming_window=window;
        let response: Vec<_>=(0u8..251).cycle().take(length).collect();
        let mut n=management::complete(0,&response,&mut links,&mut sessions,&mut pool,&mut out)?;
        let mut used=0;
        for i in 0u8..8 {
            let frame=size(&out[..n],false,maximum,0)?;
            prop_assert_eq!(out[10],0x14);
            let start=if i==0 {33} else {24};
            if i==0 {
                prop_assert_eq!(&out[20..24],&id.to_be_bytes());
                prop_assert_eq!(out[31],0x41);
            } else {
                prop_assert_eq!(&out[19..23],b"@@@@");
            }
            let end=length.min(used+maximum as usize-start);
            prop_assert_eq!(&out[start..frame],&response[used..end]);
            prop_assert_eq!(out[start-1],if end==length {0x42} else {0x41});
            prop_assert_eq!(sessions[0].next_send_id,id.wrapping_add(1));
            used=end;
            if end==length {
                prop_assert_eq!(out[frame+10],0x13);
                prop_assert_eq!(out[n-1],1);
                prop_assert_eq!(sessions[0].next_outgoing,u32::from(i)+1);
                break;
            }
            if frame==n {
                prop_assert!(pool.occupied);
                prop_assert_eq!(sessions[0].incoming_window,0);
                let update=packet(0x13,0,4,&[0x52,i+1,0x52,1,0x52,1,0x52,127]);
                let Some(Action::Reply(extra))=c.link(&update,&mut sessions,&mut links,&mut pool,&mut out)? else {
                    return Err(TestCaseError::fail("missing continuation"));
                };
                n=extra;
            } else {
                out.copy_within(frame..n,0);
                n-=frame;
            }
        }
        prop_assert_eq!(used,length);
        prop_assert!(!pool.occupied);
    }
}

proptest! {
    #[test]
    fn management_credit_model(credit in any::<bool>(),window in any::<bool>(),expire in any::<bool>(),now in 0u64..=u64::MAX-30_000_000_000){
        use amqp_sql_protocol::amqp10::management;
        let mut out=[0;512];
        let mut c=authenticated(&mut out)?;
        let mut sessions=[Session::default();4];
        let mut links=[const{None};2];
        let mut pool=payloads::Pool::<512>::new();
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"\x40\x43\x52\x7f\x52\x7f"),&Login,&mut sessions,&mut out)?;
        for role in 0..=1 {
            let mut fields=b"\xa1\x01m\x52".to_vec();
            fields.extend_from_slice(&[role,0x42-role,0x50,1,0x50,0]);
            for descriptor in [0x28,0x29]{
                fields.extend_from_slice(&[0,0x53,descriptor]);
                fields.extend_from_slice(b"\xc0\x0e\x01\xa1\x0b/management");
            }
            fields.extend_from_slice(b"\x40\x40\x43\x40\x40\x40\xc1\x0a\x02\xa3\x06paired\x41");
            let action=c.link(&packet(0x12,3,14,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert!(matches!(action,Some(Action::Reply(_))));
            prop_assert_eq!(out[10],0x12);
        }
        let flow=|w:u8,next:u8,n:u8|packet(0x13,3,7,&[0x43,0x52,w,0x52,next,0x52,127,0x52,1,0x43,0x52,n]);
        c.link(&flow(u8::from(window),0,u8::from(credit)),&mut sessions,&mut links,&mut pool,&mut out)?;
        let body=b"\0Ss\xc0\x1c\x05\x53\x01\x40\xa1\x0c/queues/work\xa1\x03GET\xa1\x03$me";
        let request=transfer(5,b"\x43\x43\xa0\x01t\x43\x41",body)?;
        let action=c.link(&request,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Manage{index:0,length:body.len()}));
        let mut response=[0;384];
        let n=management::decode(body,&mut [0;512])?.response(404,0,0,0,&mut response)?;
        management::complete(0,&response[..n],&mut links,&mut sessions,&mut pool,&mut out)?;
        if credit&&window{
            prop_assert_eq!(out[10],0x14);
        }else{
            prop_assert!(pool.occupied);
            prop_assert_eq!(out[10],0x13);
            let held=links[0].as_mut().ok_or(Error::Sequence)?;
            held.arm(now);
            held.arm(now+1);
            prop_assert!(!held.expired(now+29_999_999_999));
            if expire{
                held.timeout(now+30_000_000_000,&mut pool,&mut out)?;
                prop_assert_eq!(out[10],0x16);
            }else{
                c.link(&flow(1,1,1),&mut sessions,&mut links,&mut pool,&mut out)?;
                prop_assert_eq!(out[10],0x14);
            }
        }
        prop_assert!(!pool.occupied);
        prop_assert_eq!(sessions[0].next_send_id,u32::from((credit&&window)||!expire));
    }
}

fn management_path(verb: &[u8], path: &[u8]) -> Result<Vec<u8>, core::num::TryFromIntError> {
    let mut data = b"\0Ss\xd0\0\0\0\0\0\0\0\x05\x44\x40\xb1".to_vec();
    data.extend_from_slice(&u32::try_from(path.len())?.to_be_bytes());
    data.extend_from_slice(path);
    data.extend_from_slice(&[0xa1, u8::try_from(verb.len())?]);
    data.extend_from_slice(verb);
    data.extend_from_slice(b"\xa1\x03$me");
    let size = u32::try_from(data.len() - 8)?;
    data[4..8].copy_from_slice(&size.to_be_bytes());
    Ok(data)
}

proptest! {
    #[test]
    fn management_binding_location_roundtrip(bytes in prop::collection::vec(any::<u8>(),0..=255),queue in any::<bool>(),empty in any::<bool>()){
        use amqp_sql_protocol::amqp10::management::{self,Operation};
        let path=if queue{b"/bindings?src=a%2Fb&dstq=%25&key=%C2%A3%3B"}else{b"/bindings?src=a%2Fb&dste=%25&key=%C2%A3%3B"};
        let packet=management_path(b"GET",path)?;
        let mut scratch=[0;4096];
        let mut request=management::decode(&packet,&mut scratch)?;
        let mut args=vec![];
        if !empty{
            args.extend_from_slice(b"\x01kx");
            args.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
            args.extend_from_slice(&bytes);
        }
        let mut rows=u16::try_from(args.len())?.to_be_bytes().to_vec();
        rows.extend_from_slice(&args);
        request.bindings(&rows)?;
        let mut out=[0;3800];
        let n=request.response(200,0,0,0,&mut out)?;
        prop_assert!(request.response(200,0,0,0,&mut out[..n-1]).is_err());
        let offset=out[..n].windows(10).rposition(|w|w==b"/bindings/").ok_or(Error::Encoding)?;
        let delete=management_path(b"DELETE",&out[offset..n])?;
        let Operation::Topology(r)=management::decode(&delete,&mut scratch)?.operation else{prop_assert!(false);return Ok(())};
        prop_assert_eq!(r.reply,[0,if queue{50}else{40},0,51]);
        prop_assert_eq!(r.arguments,args);
        prop_assert_eq!(r.queue,b"%");
        prop_assert_eq!(r.exchange,b"a/b");
        prop_assert_eq!(r.key,b"\xc2\xa3;");
    }
}

proptest! {
    #[test]
    fn anonymous_needs_explicit_principal(trace in prop::collection::vec(any::<u8>(),0..=255),allow in any::<bool>()){
        let mut data=b"\xa3\x09ANONYMOUS\xa0".to_vec();
        data.push(u8::try_from(trace.len())?);
        data.extend_from_slice(&trace);
        let init=packet(0x41,0,2,&data);
        let mut out=[0;512];
        let id=core::num::NonZeroU32::new(u32::from(allow));
        let (mut c,n)=Connection::start_with_anonymous(4096,4,8,id,&mut out)?;
        prop_assert_eq!(out[..n].ends_with(b"ANONYMOUS"),allow);
        prop_assert!(amqp_sql_protocol::amqp10::credentials(&init).is_none());
        let n=c.receive(&init,&Login,&mut [],&mut out)?;
        let ok=allow && core::str::from_utf8(&trace).is_ok_and(|s|s.chars().all(|ch|!ch.is_control()));
        prop_assert_eq!(out[n-1],u8::from(!ok));
        prop_assert_eq!(c.phase(),if ok{Phase::Header}else{Phase::Done});
    }
}

proptest! {
    #[test]
    fn management_reports_one_store_member(identity in any::<[u8;16]>()){
        use amqp_sql_protocol::amqp10::management;
        let mut scratch=[0;512];
        let mut request=management::decode(include_bytes!("../../../fuzz/corpus/management/get"),&mut scratch)?;
        request.broker_id=identity;
        let mut out=[0;1024];
        let n=request.response(200,0,0,0,&mut out)?;
        let name=format!("rabbit@amqp-sql-{:032X}",u128::from_be_bytes(identity));
        let leader=[b"\xa1\x06leader\xa1\x30".as_slice(),name.as_bytes()].concat();
        let members=[b"\xa1\x08replicas\xe0\x33\x01\xa1\x30".as_slice(),name.as_bytes()].concat();
        prop_assert!(out[..n].windows(leader.len()).any(|w|w==leader));
        prop_assert!(out[..n].windows(members.len()).any(|w|w==members));
    }
}

#[test]
fn body_section_boundaries() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::validate_body;
    for valid in [
        include_bytes!("../../../fuzz/corpus/amqp10/body-sequence").as_slice(),
        include_bytes!("../../../fuzz/corpus/amqp10/body-value"),
        include_bytes!("../../../fuzz/corpus/amqp10/body-data"),
        b"\0\xa3\x17amqp:amqp-sequence:list\x45\0\xa3\x0famqp:footer:map\xc1\x03\x02\x44\x40",
    ] {
        validate_body(valid)?;
    }
    for invalid in [
        b"\0Sv\x40".as_slice(),
        b"\0Sw\x41\0Sw\x42",
        b"\0Sv\x45\0Su\xa0\0",
        b"\0Sw\x56\x02",
        b"\0Sw\x73\0\0\xd8\0",
        b"\0Sw\xa1\x01\xff",
        b"\0Sw\xc1\x03\x02\x40\x41",
        b"\0Sw\xc0\x02\x02\x41",
        b"\0Sw\x41\0Sx\xc1\x03\x02\x41\x42",
        b"\0Sv\x45\0Sx\xc1\x01\0\0Sv\x45",
        b"\0Sx\xc1\x01\0",
        b"\0Su\xb0\xff\xff\xff\xff",
    ] {
        assert!(validate_body(invalid).is_err(), "{invalid:?}");
    }
    let mut many = b"\0Sv\x45".repeat(256);
    validate_body(&many)?;
    many.extend_from_slice(b"\0Sv\x45");
    assert_eq!(validate_body(&many), Err(Error::Capacity));
    Ok(())
}

proptest! {
    #[test]
    fn omitted_body_round_trip(id in any::<u64>(), durable in any::<bool>(), again in any::<u32>()) {
        let mut wire=b"\0Sp\xc0\x05\x04".to_vec();
        wire.push(if durable { 0x41 } else { 0x42 });
        wire.extend_from_slice(b"@@A");
        wire.extend_from_slice(b"\0Ss\xc0\x0a\x01\x80");
        wire.extend_from_slice(&id.to_be_bytes());
        let mut props=[0;512];
        let (body,n)=decode_message(&wire,&mut props)?;
        prop_assert_eq!(body,0);
        prop_assert_ne!(props[1]&0x20,0);
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&props[..n],body:b""};
        let (count,done)=link.send(&mut sessions,&message,again,&mut out)?;
        prop_assert!(done);
        prop_assert_eq!(out[43], if again == 0 {0x41} else {0x40});
        prop_assert!(out[..count].ends_with(b"\0Sw\x40"));
    }

    #[test]
    fn typed_body_fragments(parts in prop::collection::vec(prop::collection::vec(any::<u8>(),0..800),2..6),kind in 0u8..3,footer in any::<bool>(),limit in 512usize..1024){
        let mut wire=Vec::new();
        for part in &parts {
            if kind==0 {wire.extend_from_slice(b"\0Su");}
            if kind==1 {
                wire.extend_from_slice(b"\0Sv\xd0");
                wire.extend_from_slice(&u32::try_from(part.len()+9)?.to_be_bytes());
                wire.extend_from_slice(&1u32.to_be_bytes());
            }
            wire.push(0xb0);
            wire.extend_from_slice(&u32::try_from(part.len())?.to_be_bytes());
            wire.extend(part);
        }
        if kind==2 {
            let mut list=b"\0Sw\xd0".to_vec();
            list.extend_from_slice(&u32::try_from(wire.len()+4)?.to_be_bytes());
            list.extend_from_slice(&u32::try_from(parts.len())?.to_be_bytes());
            list.extend(wire);
            wire=list;
        }
        if footer { wire.extend_from_slice(b"\0Sx\xc1\x05\x02\xa3\x01f\x41"); }
        let mut props=[0;512];
        let (body,n)=decode_message(&wire,&mut props)?;
        prop_assert_eq!(body,wire.len());
        prop_assert_eq!(&props[..n],b"\0\x20\x08amqp-1.0");
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let message=Message{properties:&props[..n],body:&wire};
        let mut encoded=Vec::new();
        for _ in 0..12{
            let (n,done)=link.send(&mut sessions,&message,false,&mut out[..limit])?;
            encoded.extend_from_slice(&out[13+usize::from(out[12])..n]);
            if done{break}
        }
        prop_assert_eq!(encoded,wire);
    }
}

#[test]
fn typed_body_nesting_bound() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::validate_body;
    for depth in [17u8, 18] {
        let mut data = b"\0Sw".to_vec();
        for level in (0..depth).rev() {
            data.extend_from_slice(&[0xc0, 2 + level * 3, 1]);
        }
        data.push(0x41);
        assert_eq!(validate_body(&data).is_ok(), depth == 17);
    }
    let mut full = b"\0Su\xa0\0".repeat(256);
    full.extend_from_slice(b"\0Sx\xc1\x01\0");
    validate_body(&full)?;
    full.extend_from_slice(b"\0Sx\xc1\x01\0");
    assert!(validate_body(&full).is_err());
    Ok(())
}

#[test]
fn invalid_stored_body_does_not_spend_credit() -> Result<(), Error> {
    let mut out = [0; 1024];
    let mut pool = payloads::Pool::<4096>::new();
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let mut message = Message {
        properties: b"\0\x20\x08amqp-1.0",
        body: b"\0Sw\xa1\x05x",
    };
    assert_eq!(
        link.send(&mut sessions, &message, false, &mut out),
        Err(Error::Encoding)
    );
    message.body = b"\0Sw\x41";
    let (n, done) = link.send(&mut sessions, &message, false, &mut out)?;
    assert!(done);
    assert_eq!(&out[33..n], message.body);
    Ok(())
}

fn deliver_properties(basic: &[u8]) -> Result<Vec<u8>, Error> {
    deliver_payload(basic, b"x")
}

fn deliver_payload(basic: &[u8], body: &[u8]) -> Result<Vec<u8>, Error> {
    let mut out = [0; 512];
    let mut pool = payloads::Pool::<4096>::new();
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    let link = links[0].as_mut().ok_or(Error::Sequence)?;
    let message = Message {
        properties: basic,
        body,
    };
    let mut encoded = Vec::new();
    for _ in 0..2 {
        let (n, done) = link.send(&mut sessions, &message, false, &mut out)?;
        encoded.extend_from_slice(&out[13 + usize::from(out[12])..n]);
        if done {
            return Ok(encoded);
        }
    }
    Err(Error::Capacity)
}

proptest! {
    #[test]
    fn binary_section_roundtrip(payload in prop::collection::vec(any::<u8>(),0..=750), wide in any::<bool>(), value in any::<bool>()) {
        let code = if value {0x77} else {0x75};
        let mut input = vec![0,0x53,code];
        if wide || payload.len()>255 {
            input.push(0xb0);
            input.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
        } else {
            input.extend_from_slice(&[0xa0,u8::try_from(payload.len())?]);
        }
        input.extend_from_slice(&payload);
        let mut scratch=[0;512];
        let (len,n)=decode_message(&input,&mut scratch)?;
        prop_assert_eq!(len,payload.len());
        let wire=deliver_payload(&scratch[..n],&payload)?;
        let mut expected=vec![0,0x53,code,0xb0];
        expected.extend_from_slice(&u32::try_from(len)?.to_be_bytes());
        expected.extend_from_slice(&payload);
        prop_assert_eq!(wire,expected);
    }
}

#[test]
fn binary_value_marker() -> Result<(), Error> {
    let spoof = b"\0Sr\xc1\x17\x02\xa3\x13x-amqp-binary-value\x41\0Su\xa0\0";
    assert_eq!(decode_message(spoof, &mut [0; 512]), Err(Error::Encoding));
    let mut basic = *b"\x20\0\0\0\0\x16\x13x-amqp-binary-valuet\0";
    assert_eq!(deliver_properties(&basic)?, b"\0Su\xb0\0\0\0\x01x");
    basic[26] = b'b';
    basic[27] = 1;
    assert_eq!(deliver_properties(&basic)?, b"\0Su\xb0\0\0\0\x01x");
    let input = b"\0Sw\xa0\0";
    assert_eq!(decode_message(input, &mut [0; 27]), Err(Error::Capacity));
    assert_eq!(decode_message(input, &mut [0; 28])?, (0, 28));
    Ok(())
}

proptest! {
    #[test]
    fn identifier_roundtrip(binary in prop::collection::vec(any::<u8>(),0..=121), number in any::<u64>(),uuid in any::<[u8;16]>()){
        let mut blob=vec![0xa0,u8::try_from(binary.len())?];
        blob.extend(binary);
        let mut unique=vec![0x98];
        unique.extend(uuid);
        let mut unsigned=vec![0x80];
        unsigned.extend(number.to_be_bytes());
        for (mid,cid) in [(&blob,&unique),(&unique,&unsigned),(&unsigned,&blob)]{
            let mut props=mid.clone();
            props.extend_from_slice(b"@@@@");
            props.extend(cid);
            let mut input=b"\0Ss\xc0".to_vec();
            input.push(u8::try_from(props.len()+1)?);
            input.push(6);
            input.extend(&props);
            input.extend_from_slice(b"\0Su\xa0\x01x");
            let mut basic=[0;512];
            let (_,n)=decode_message(&input,&mut basic)?;
            let wire=deliver_properties(&basic[..n])?;
            prop_assert_eq!(&wire[12..12+props.len()],props.as_slice());
        }
    }
}

#[test]
fn identifier_boundaries() -> Result<(), Error> {
    for text in [
        "AMQP_BINARY:F",
        "AMQP_UUID:abc",
        "AMQP_ULONG:18446744073709551616",
        "AMQP_ULONG:+1",
        "AMQP_ULONG:01",
        "AMQP_STRING:x",
    ] {
        let mut basic = vec![
            0,
            128,
            u8::try_from(text.len()).map_err(|_| Error::Capacity)?,
        ];
        basic.extend(text.as_bytes());
        let wire = deliver_properties(&basic)?;
        assert_eq!(wire[12], 0xa1);
        assert_eq!(&wire[13..14 + text.len()], &basic[2..]);
    }
    let mut input = b"\0Ss\xc0\x7d\x01\xa0\x7a".to_vec();
    input.extend([0; 122]);
    input.extend_from_slice(b"\0Su\xa0\0");
    assert_eq!(decode_message(&input, &mut [0; 512]), Err(Error::Capacity));
    let mut text = vec![4, 128];
    for _ in 0..2 {
        text.push(255);
        text.extend([b'X'; 255]);
    }
    let mut scratch = [0; 514];
    let encoded = deliver_properties(&text)?;
    assert!(encoded.len() > 512);
    let (_, n) = decode_message(&encoded, &mut scratch)?;
    assert_eq!(&scratch[..n], text);
    let mut both = vec![4, 128];
    for _ in 0..2 {
        both.push(254);
        both.extend_from_slice(b"AMQP_BINARY:");
        both.extend([b'F'; 242]);
    }
    let mut scratch = [0; 512];
    let (_, n) = decode_message(&deliver_properties(&both)?, &mut scratch)?;
    assert_eq!(&scratch[..n], both);
    Ok(())
}

proptest! {
    #[test]
    fn address_fields_across_frames(subject in "[a-zé]{0,340}", sequence in 1u32..=u32::MAX, reply_group in any::<bool>()){
        let mut table=Vec::new();
        for (name,value) in [("x-amqp-to","work"),("x-amqp-subject",subject.as_str()),("x-amqp-reply-to","/exchanges/answers")] {
            table.push(u8::try_from(name.len())?);
            table.extend_from_slice(name.as_bytes());
            table.push(b'S');
            table.extend_from_slice(&u32::try_from(value.len())?.to_be_bytes());
            table.extend_from_slice(value.as_bytes());
        }
        table.extend_from_slice(b"\x15x-amqp-group-sequencei");
        table.extend_from_slice(&sequence.to_be_bytes());
        if reply_group {table.extend_from_slice(b"\x18x-amqp-reply-to-group-idS\0\0\0\x01r");}
        let mut basic=b"\x20\0".to_vec();
        basic.extend_from_slice(&u32::try_from(table.len())?.to_be_bytes());
        basic.extend(table);
        let wire=deliver_properties(&basic)?;
        prop_assert_eq!(&wire[..3],b"\0Ss");
        let mut scratch=[0;1024];
        let (body,n)=decode_message(&wire,&mut scratch)?;
        prop_assert_eq!(body,1);
        prop_assert_eq!(&scratch[..n],basic);
    }
}

#[test]
fn ambiguous_address_headers() -> Result<(), Error> {
    let mut scratch = [0; 1024];
    assert_eq!(
        decode_message(
            include_bytes!("../../../fuzz/corpus/amqp10/reserved"),
            &mut scratch
        ),
        Err(Error::Encoding)
    );
    for field in [
        b"\x09x-amqp-toI\0\0\0\0".as_slice(),
        b"\x0ex-amqp-subjectS\0\0\0\x01\xff",
        b"\x15x-amqp-group-sequenceI\xff\xff\xff\xff",
        b"\x15x-amqp-group-sequencel\0\0\0\x01\0\0\0\0",
        b"\x0fx-amqp-reply-toS\0\0\0\x01a",
    ] {
        let mut basic = b"\x22\0".to_vec();
        basic.extend_from_slice(
            &u32::try_from(field.len())
                .map_err(|_| Error::Capacity)?
                .to_be_bytes(),
        );
        basic.extend_from_slice(field);
        basic.extend_from_slice(b"\x01q");
        assert_eq!(deliver_properties(&basic), Err(Error::Encoding));
    }
    Ok(())
}

#[test]
fn delivery_annotations_are_link_local() -> Result<(), Error> {
    let mut scratch = [0; 512];
    for section in [
        b"\0Sq\xc1\x03\x02\x44\x41".as_slice(),
        b"\0\xa3\x1damqp:delivery-annotations:map\xc1\x01\0",
        b"\0Sq\xc1\x14\x02\xa3\x08rejected\0S\x1d\xc0\x04\x01\xa3\x01e",
    ] {
        let wire = [section, b"\0Su\xa0\x01x"].concat();
        assert_eq!(decode_message(&wire, &mut scratch)?, (1, 2));
        assert_eq!(&scratch[..2], &[0, 0]);
    }
    for bad in [
        b"\0Sq\xc1\x03\x02\x41\x41".as_slice(),
        b"\0Sq\xc1\x03\x02\x44\xc0",
        b"\0Sq\xc1\x0c\x02\xa3\x08rejected\x40",
        b"\0Sq\xc1\x0f\x02\xa3\x08rejected\0S\x1d\x45",
        b"\0Sq\xc1\x01\0\0Sq\xc1\x01\0",
        b"\0Sq\xc1\x01\0\0Sp\x45",
    ] {
        let wire = [bad, b"\0Su\xa0\x01x"].concat();
        assert_eq!(decode_message(&wire, &mut scratch), Err(Error::Encoding));
    }
    let input = include_bytes!("../../../fuzz/corpus/amqp10/addresses");
    let (len, n) = decode_message(input, &mut scratch)?;
    assert_eq!(len, 1);
    assert!(!scratch[..n].windows(4).any(|s| s == b"x-cc"));
    Ok(())
}

fn filtered_attach(key: &[u8], name: &[u8], desc: &[u8]) -> Result<Vec<u8>, Error> {
    let mut raw = vec![0xb1];
    raw.extend_from_slice(
        &u32::try_from(key.len())
            .map_err(|_| Error::Capacity)?
            .to_be_bytes(),
    );
    raw.extend_from_slice(key);
    typed_filter(&raw, name, desc)
}

fn typed_filter(raw: &[u8], name: &[u8], desc: &[u8]) -> Result<Vec<u8>, Error> {
    let mut entry = vec![0xa3, u8::try_from(name.len()).map_err(|_| Error::Capacity)?];
    entry.extend_from_slice(name);
    entry.push(0);
    entry.extend_from_slice(desc);
    entry.extend_from_slice(raw);
    filter_map(&entry, 2)
}

fn filter_map(entry: &[u8], count: u32) -> Result<Vec<u8>, Error> {
    let mut source = b"\xa1\x0c/queues/work@@@@@@\xd1".to_vec();
    source.extend_from_slice(
        &u32::try_from(4 + entry.len())
            .map_err(|_| Error::Capacity)?
            .to_be_bytes(),
    );
    source.extend_from_slice(&count.to_be_bytes());
    source.extend(entry);
    let mut fields = b"\xa1\x01RCA@@\0S\x28\xd0".to_vec();
    fields.extend_from_slice(
        &u32::try_from(4 + source.len())
            .map_err(|_| Error::Capacity)?
            .to_be_bytes(),
    );
    fields.extend_from_slice(&8u32.to_be_bytes());
    fields.extend(source);
    Ok(packet(0x12, 0, 6, &fields))
}

proptest! {
    #[test]
    fn declined_initial_credit(credit in any::<u32>(),window in 1u8..=127, invalid in 0u8..=3) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,0,4,b"@CCC"),&Login,&mut sessions,&mut out)?;
        let seed=include_bytes!("../../../fuzz/corpus/amqp10/declined-credit");
        let Some(Action::Reply(n))=c.link(&seed[78..174],&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing source refusal"));
        };
        prop_assert!(out[..n].ends_with(b"amqp:not-implemented"));
        links[0].as_mut().ok_or(Error::Sequence)?.arm(1);
        let mut fields=vec![0x43,0x52,window,0x43,0x43,0x43,0x52,u8::from(invalid==1),0x70];
        fields.extend_from_slice(&credit.to_be_bytes());
        fields.extend_from_slice(&[0x40,if invalid==2{0x41}else{0x42},if invalid==3{0x41}else{0x42}]);
        let flow=packet(0x13,0,10,&fields);
        if invalid==0 {
            prop_assert_eq!(c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert_eq!(sessions[0].incoming_window,u32::from(window));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            link.arm(2);
            prop_assert!(link.expired(10_000_000_001));
            prop_assert!(!link.writable(&sessions));
        }
        let Some(Action::End{length,..})=c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("expected session end"));
        };
        prop_assert!(out[..length].ends_with(b"amqp:session:errant-link"));
    }

    #[test]
    fn stream_predicate_pair(pos in 0i64..i64::MAX, key in "[a-z.#]{0,156}",topic in any::<bool>()) {
        let mut offset=b"\xa3\x02at\0\xa3\x1brabbitmq:stream-offset-spec\x81".to_vec();
        offset.extend_from_slice(&pos.to_be_bytes());
        let mut predicate=b"\xa3\x01p\0\x80\0\0\x46\x8c\0\0\0".to_vec();
        predicate.extend_from_slice(&[u8::from(topic),0xa1,u8::try_from(key.len())?]);
        predicate.extend_from_slice(key.as_bytes());
        let mut canonical=Vec::new();
        for entries in [[&offset[..],&predicate[..]].concat(),[&predicate[..],&offset[..]].concat()] {
            let mut out=[0;1024];
            let mut sessions=[Session::default();4];
            let mut links=[const {None};1];
            let mut pool=payloads::Pool::<4096>::new();
            receiver_at(&filter_map(&entries,4)?,&mut out,&mut sessions,&mut links,&mut pool)?;
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert_eq!(link.stream_position()?,Some(("offset",pos)));
            prop_assert_eq!(link.subject_filter(),Some(key.as_bytes()));
            let n=link.subscribed(None,&mut out)?;
            prop_assert!(out[..n].windows(offset.len()).any(|x|x==offset));
            prop_assert!(out[..n].windows(predicate.len()).any(|x|x==predicate));
            let mut storage=[0;336];
            let config=link.source_config(&mut storage)?;
            if canonical.is_empty(){canonical.extend_from_slice(config);}
            prop_assert_eq!(config,canonical.as_slice());
        }
    }

    #[test]
    fn stream_attach(n in 0i64..=i64::MAX, kind in 0..4u8, name in "[a-z]{1,64}") {
        let desc=b"\xa3\x1brabbitmq:stream-offset-spec";
        let (tag,mode,value) = match kind {
            0=>(0x81,"offset",n),
            1=>(0x80,"offset",n),
            2=>(0x83,"timestamp",n%(1i64<<53)),
            _=>(0x81,"offset",0)
        };
        let mut raw=vec![tag];
        raw.extend_from_slice(&value.to_be_bytes());
        let attach=typed_filter(&raw,name.as_bytes(),desc)?;
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let connection=receiver_at(&attach,&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.stream_position()?,Some((mode,value)));
        prop_assert_eq!(link.subject_filter(),None);
        let n=link.subscribed(None,&mut out)?;
        prop_assert!(n<=512);
        let mut expected=vec![0xa3,u8::try_from(name.len())?];
        expected.extend_from_slice(name.as_bytes());
        expected.push(0);
        expected.extend_from_slice(desc);
        expected.extend_from_slice(&raw);
        prop_assert!(out[..n].windows(expected.len()).any(|s|s==expected));
        link.delivery_metadata(None,None,Some(value))?;
        let seed=include_bytes!("../../../fuzz/corpus/amqp10/stream-filter-acquire");
        let flow=connection.link(&seed[174..222],&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(flow,Some(Action::Acquire{index:0,id:1,echo:true}));
    }

    #[test]
    fn selector_attach(first in "[a-zé'*.]{0,40}", second in "[a-z0-9' #]{0,40}", negative in any::<bool>(), descriptor in 0..3u8) {
        use amqp_sql_protocol::amqp10::{compile_selector, FilterKind};
        let numeric = [0x80,0,0,0x46,0x8c,0,0,0,4];
        let desc: &[u8] = match descriptor {
            0 => &numeric,
            1 => b"\xa3\x21apache.org:selector-filter:string",
            _ => b"\xa3\x25apache.org:jms-selector-filter:string",
        };
        let expression = format!(" JMSType {}iN ('{}', '{}') ", if negative {"Not "} else {""},
                                 first.replace('\'',"''"),second.replace('\'',"''"));
        let mut expected = b"\xffJMS".to_vec();
        expected.push(u8::from(negative));
        for value in [&first, &second] {
            expected.push(u8::try_from(value.len())?);
            expected.extend_from_slice(value.as_bytes());
        }
        let mut program = [0;255];
        prop_assert_eq!(compile_selector(expression.as_bytes(), &mut program)?, expected);
        let attach=filtered_attach(expression.as_bytes(), b"jms", desc)?;
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        receiver_at(&attach,&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.source_filter(),Some((FilterKind::Selector,expression.as_bytes())));
        let n=link.subscribed(None,&mut out)?;
        prop_assert!(out[..n].windows(numeric.len()).any(|s|s==numeric));
        prop_assert!(out[..n].windows(expression.len()).any(|s|s==expression.as_bytes()));
    }

    #[test]
    fn subject_attach(key in "[a-z0-9.*#]{0,255}",name in "[A-Za-z]{1,64}",symbolic in any::<bool>(),topic in any::<bool>()){
        use amqp_sql_protocol::amqp10::FilterKind;
        let numeric=[0x80,0,0,0x46,0x8c,0,0,0,u8::from(topic)];
        let desc:&[u8]=match (symbolic,topic) {
            (false,_)=>&numeric,
            (true,true)=>b"\xa3\x2bapache.org:legacy-amqp-topic-binding:string",
            (true,false)=>b"\xa3\x2capache.org:legacy-amqp-direct-binding:string",
        };
        let attach=filtered_attach(key.as_bytes(),name.as_bytes(),desc)?;
        let mut out=[0;1024];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        receiver_at(&attach,&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let kind=if topic {FilterKind::Topic}else{FilterKind::Exact};
        prop_assert_eq!(link.source_filter(),Some((kind,key.as_bytes())));
        prop_assert_eq!(link.subject_filter(),Some(key.as_bytes()));
        let n=link.subscribed(None,&mut out)?;
        prop_assert!(n<=512);
        let mut expected=vec![0xa3,u8::try_from(name.len())?];
        expected.extend_from_slice(name.as_bytes());
        expected.push(0);
        expected.extend_from_slice(&numeric);
        expected.push(0xa1);
        expected.push(u8::try_from(key.len())?);
        expected.extend_from_slice(key.as_bytes());
        prop_assert!(out[..n].windows(expected.len()).any(|s|s==expected));
    }
}

fn selected(program: &[u8], subject: &[u8]) -> bool {
    assert_eq!(&program[..4], b"\xffJMS");
    let mut entries = &program[5..];
    let mut found = false;
    for _ in 0..85 {
        let Some((&len, remaining)) = entries.split_first() else {
            break;
        };
        let (key, tail) = remaining.split_at(usize::from(len));
        found |= key == subject;
        entries = tail;
    }
    assert!(entries.is_empty());
    found != (program[4] == 1)
}

proptest! {
    #[test]
    fn selector_properties(value in any::<i64>(), literal in "[a-zé'\\x00]{0,40}",
                            field in "prop[A-Za-z0-9_]{0,30}", negative in any::<bool>()) {
        use amqp_sql_protocol::amqp10::compile_selector;
        let quote = literal.replace('\'',"''");
        let comparison = if negative {"<>"} else {"="};
        let prefix = format!("{field} {comparison} '{quote}' AND qty >= {value} OR paid IS NULL");
        let mirror = format!("'{quote}' {comparison} {field} AND {value}<=qty OR paid IS NULL");
        let mut expected = b"\xffJMS\x02S".to_vec();
        expected.push(u8::try_from(field.len())?);
        expected.extend_from_slice(field.as_bytes());
        expected.push(u8::try_from(literal.len())?);
        expected.extend_from_slice(literal.as_bytes());
        if negative {expected.push(b'!');}
        expected.extend_from_slice(b"G\x03qty");
        expected.extend_from_slice(&value.to_be_bytes());
        expected.extend_from_slice(b"&Z\x04paid|");
        for sql in [prefix,mirror] {
            let mut buf=[0;255];
            prop_assert_eq!(compile_selector(sql.as_bytes(),&mut buf)?,expected.as_slice());
        }
    }

    #[test]
    fn selector_truth_table(a in "[abc]{0,2}", b in "[abc]{0,2}", c in "[abc]{0,2}", d in "[abc]{0,2}",
                            invert in any::<bool>(), group in any::<bool>()) {
        let prefix = if invert { "NOT " } else { "" };
        let (left, right) = if group { ("(", ")") } else { ("", "") };
        let sql = format!("{prefix}({left}JMSType='{a}' or '{b}' = JMSType{right} AND NOT JMSType IN ('{c}', '{d}'))");
        let mut storage=[0;255];
        let program = amqp_sql_protocol::amqp10::compile_selector(sql.as_bytes(), &mut storage)?;
        for subject in [a.as_str(),b.as_str(),c.as_str(),d.as_str(),"other",""] {
            let tail = subject != c && subject != d;
            let expected = if group {
                (subject == a || subject == b) && tail
            } else {
                subject == a || (subject == b && tail)
            };
            prop_assert_eq!(selected(program,subject.as_bytes()),expected != invert);
        }
    }
}

#[test]
fn selector_limits_and_constants() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::compile_selector;
    let mut buf = [0; 255];
    let nested = format!("{}FALSE{}", "(".repeat(125), ")".repeat(125));
    assert_eq!(compile_selector(nested.as_bytes(), &mut buf)?, b"\xffJMS\0");
    for (selector, expected) in [
        ("JMSType='a' AND JMSType<>'a'", false),
        ("JMSType='a' OR NOT (JMSType='a')", true),
        ("NOT NOT TRUE", true),
        ("FALSE AND TRUE OR TRUE", true),
    ] {
        let program = compile_selector(selector.as_bytes(), &mut buf)?;
        assert_eq!(program.len(), 5);
        assert_eq!(selected(program, b"a"), expected);
        assert_eq!(selected(program, b"b"), expected);
    }
    // Exercise a long list and the default bit.
    let keys = (33u8..=89)
        .filter(|v| *v != b'\'')
        .map(|v| format!("'{}'", char::from(v)))
        .collect::<Vec<_>>();
    let expression = format!("NOT (JMSType IN ({}))", keys.join(","));
    let program = compile_selector(expression.as_bytes(), &mut buf)?;
    assert!(!selected(program, b"Y"));
    assert!(selected(program, b"unlisted"));
    Ok(())
}

proptest! {
    #[test]
    fn selector_patterns(low in any::<i64>(), high in any::<i64>(), negate in any::<bool>(),
                        prefix in "[a-z]{0,20}") {
        use amqp_sql_protocol::amqp10::compile_selector;
        let mut buf = [0;255];
        let op = if negate { "NOT " } else { "" };
        let expression = format!("qty {op}between {low} AND {high} AND x {op}like '{prefix}é%é_éé''_%' escape 'é'");
        let mut expected = b"\xffJMS\x02B\x03qty".to_vec();
        expected.extend(low.to_be_bytes());
        expected.extend(high.to_be_bytes());
        if negate { expected.push(b'!'); }
        expected.extend(b"W\x01x");
        let suffix = b"%_\xc3\xa9'\xfe\xff";
        expected.push(u8::try_from(prefix.len()+suffix.len())?);
        expected.extend(prefix.as_bytes());
        expected.extend(suffix);
        if negate { expected.push(b'!'); }
        expected.push(b'&');
        prop_assert_eq!(compile_selector(expression.as_bytes(),&mut buf)?,expected.as_slice());
    }
}

#[test]
fn selector_syntax() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::compile_selector;
    let mut buf = [0; 255];
    for input in [b"JMSType='a''b'".as_slice(), b"'a''b'\n= JMSType"] {
        assert_eq!(compile_selector(input, &mut buf)?, b"\xffJMS\0\x03a'b");
    }
    assert_eq!(
        compile_selector(b"JMSType <> ''", &mut buf)?,
        b"\xffJMS\x01\0"
    );
    let maximum = format!("JMSType='{}'", "x".repeat(245));
    assert_eq!(maximum.len(), 255);
    assert_eq!(compile_selector(maximum.as_bytes(), &mut buf)?.len(), 251);
    assert!(compile_selector(format!("{maximum} ").as_bytes(), &mut buf).is_err());
    for input in [
        b"JMSType='a' OR unknown".as_slice(),
        b"TRUE OR",
        b"TRUE FALSE",
        b"(TRUE",
        b"TRUE)",
        b"()",
        b"NOT",
        b"NOT ()",
        b"AND FALSE",
        b"TRUE OR (AND TRUE)",
        b"'a'=JMSTypeAND TRUE",
        b"TRUE OR NOT (JMSType='a' AND)",
        b"FALSE ORTRUE",
        b"((TRUE) OR FALSE))",
        b"JMSType='a''",
        b"JMSTypeIN('a')",
        b"JMSType NOTIN('a')",
        b"JMSType in ()",
        b"JMSType in ('a',)",
        b"JMSType in ('a') x",
        b"JMSType=1",
        b"JMSType='\xff'",
        b"JMSPriorityExtra = 4",
        b"JMSExpiration = 0",
        b"JMSMessageId IS NULL",
        b"CC IS NULL",
        b"x:secret = 7",
        b"qty < 9223372036854775808",
        b"qty > -9223372036854775809",
        b"qty = 1.0.0",
        b"qty > true",
        b"color IN ()",
        b"price IS NOT",
        b"qty = 4 OR flag",
        b"price = 4; DROP TABLE work",
        b"TRUE OR fake LIKE 'bad' ESCAPE ''",
        b"x LIKE 'abc!' ESCAPE '!'",
        b"x LIKE '%' ESCAPE 'xx'",
        b"x LIKE 4",
        b"x BETWEEN 1 AND",
        b"x BETWEEN 0 OR 5",
        b"x BETWEEN 0 AND 9223372036854775808",
        b"JMSType BETWEEN 1 AND 3",
        b"'x' = 'x'",
        b"JMSType not in ('x' 'y')",
    ] {
        assert_eq!(compile_selector(input, &mut buf), Err(Error::Encoding));
    }
    Ok(())
}

proptest! {
    #[test]
    fn expression_filter_program(price in any::<i64>(), text in "[a-z%_雪]{0,40}", prefix in any::<bool>(), reverse in any::<bool>()) {
        use amqp_sql_protocol::amqp10::FilterKind;
        let mut fields=b"\x04\xa1\x05price\x81".to_vec();
        fields.extend_from_slice(&price.to_be_bytes());
        fields.extend_from_slice(b"\xa1\x01k\xa1");
        fields.push(u8::try_from(text.len()+3)?);
        fields.extend_from_slice(if prefix{b"&p:"}else{b"&s:"});
        fields.extend_from_slice(text.as_bytes());
        let mut entry=b"\xa3\x01a\0\x80\0\0\0\0\0\0\x01\x74\xc1".to_vec();
        entry.push(u8::try_from(fields.len())?);
        entry.extend_from_slice(&fields);
        let cursor=b"\xa3\x01b\0\xa3\x1brabbitmq:stream-offset-spec\x52\x07";
        let entries=if reverse{[cursor.as_slice(),&entry].concat()}else{[&entry[..],cursor].concat()};
        let mut out=[0;1024];
        let mut sessions=[Session::default();4];
        let mut links=[None];
        let mut pool=payloads::Pool::<4096>::new();
        receiver_at(&filter_map(&entries,4)?,&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.stream_position()?,Some(("offset",7)));
        let mut expected=b"\xffJMS\x02=\x05price".to_vec();
        expected.extend_from_slice(&price.to_be_bytes());
        expected.extend_from_slice(b"W\x01k");
        expected.push(u8::try_from(text.len()+1)?);
        if !prefix{expected.push(0xff);}
        expected.extend_from_slice(text.as_bytes());
        if prefix{expected.push(0xff);}
        expected.push(b'&');
        let mut buf=[0;255];
        prop_assert_eq!(link.predicate(&mut buf)?,Some((FilterKind::Topic,expected.as_slice())));
        let mut normalized=vec![4];
        normalized.extend_from_slice(&entry);
        normalized.extend_from_slice(cursor);
        prop_assert_eq!(link.source_filter(),Some((FilterKind::Expressions,normalized.as_slice())));
        let n=link.subscribed(None,&mut out)?;
        prop_assert!(out[..n].windows(normalized.len()).any(|s|s==normalized));
    }
}

#[test]
fn unsupported_subject_filters_never_subscribe() -> Result<(), Error> {
    let exact = b"\x80\0\0\x46\x8c\0\0\0\0";
    let cursor = b"\xa3\x01a\0\xa3\x1brabbitmq:stream-offset-spec\x43";
    let key = b"\xa3\x01b\0\x80\0\0\x46\x8c\0\0\0\0\xa1\x01x";
    let mut large = key[..key.len() - 2].to_vec();
    large.push(240);
    large.extend_from_slice(&[b'x'; 240]);
    let mut duplicate = key.to_vec();
    duplicate[2] = b'a';
    let mut other = cursor.to_vec();
    other[2] = b'c';
    let app = b"\x80\0\0\0\0\0\0\x01\x74";
    // Compact numeric literals fit the wire budget but overflow the program.
    let mut large_program = vec![0xc1, 97, 48];
    for key in b'a'..=b'x' {
        large_program.extend_from_slice(&[0xa1, 1, key, 0x43]);
    }
    for request in [
        typed_filter(&large_program, b"a", app)?,
        typed_filter(b"\xc1\x09\x04\xa1\x01kA\xa1\x01kB", b"a", app)?,
        typed_filter(b"\xc1\x08\x02\xa1\x04x-ccA", b"a", app)?,
        typed_filter(b"\xc1\x07\x02\xa1\x03JMSA", b"a", app)?,
        typed_filter(b"\xc1\x09\x02\xa1\x01k\xa1\x03&x:", b"a", app)?,
        typed_filter(b"\xc1\x09\x02\xa1\x01k\x72\x7f\x80\0\0", b"a", app)?,
        filter_map(&[&cursor[..], &duplicate].concat(), 4)?,
        filter_map(&[&cursor[..], &other].concat(), 4)?,
        filter_map(&[&cursor[..], &large].concat(), 4)?,
        filter_map(&[&key[..], &duplicate].concat(), 4)?,
        filtered_attach(&[b'x'; 256], b"route", exact)?,
        filtered_attach(b"blue", &[b'x'; 65], exact)?,
        filtered_attach(b"0s", b"route", b"\xa3\x1brabbitmq:stream-offset-spec")?,
        typed_filter(
            b"\x80\x80\0\0\0\0\0\0\0",
            b"route",
            b"\xa3\x1brabbitmq:stream-offset-spec",
        )?,
        typed_filter(
            b"\x55\xff",
            b"route",
            b"\xa3\x1brabbitmq:stream-offset-spec",
        )?,
        typed_filter(
            b"\x83\x00\x20\0\0\0\0\0\0",
            b"route",
            b"\xa3\x1brabbitmq:stream-offset-spec",
        )?,
        filtered_attach(b"blue", b"route", b"\xa3\x07unknown")?,
    ] {
        let mut out = [0; 1024];
        let mut c = authenticated(&mut out)?;
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 1];
        let mut pool = payloads::Pool::<4096>::new();
        c.receive(
            &packet(0x10, 0, 1, b"\xa1\x01x"),
            &Login,
            &mut sessions,
            &mut out,
        )?;
        c.receive(
            &packet(0x11, 0, 4, b"\x40\x43\x52\x7f\x52\x7f"),
            &Login,
            &mut sessions,
            &mut out,
        )?;
        let Some(Action::Reply(n)) =
            c.link(&request, &mut sessions, &mut links, &mut pool, &mut out)?
        else {
            return Err(Error::Sequence);
        };
        let condition = b"amqp:not-implemented";
        assert!(out[..n].windows(condition.len()).any(|s| s == condition));
    }
    Ok(())
}

proptest! {
    #[test]
    fn plain_queue_address_is_literal(name in "[a-z][a-z0-9_%.-]{0,80}") {
        prop_assume!(!name.starts_with("amq."));
        let mut out=[0;800];
        let mut sessions=[Session::default();4];
        let mut links=[None];
        let mut pool=payloads::Pool::<4096>::new();
        sender_at(name.as_bytes(),&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_ref().ok_or(Error::Sequence)?;
        prop_assert!(link.plain_queue());
        prop_assert_eq!(link.node(),name.as_bytes());
        prop_assert_eq!(link.target_id(),91);
    }
}

proptest! {
    #[test]
    fn advertised_frame_limit_matches_prefix_checks(
        offer in prop_oneof![Just(512u32),512u32..=4096,4097u32..=u32::MAX],
    ) {
        let mut out=[0;512];
        let mut c=authenticated(&mut out)?;
        let mut fields=b"\xa1\x01c@p".to_vec();
        fields.extend_from_slice(&offer.to_be_bytes());
        c.receive(&packet(0x10,0,3,&fields),&Login,&mut [],&mut out)?;
        prop_assert_eq!(c.phase(),Phase::Ready);
        let limit=4096u32;
        prop_assert_eq!(&out[26..30],&limit.to_be_bytes());
        prop_assert_eq!(c.peer_frame(),offer);
        let mut prefix=HEARTBEAT;
        prefix[..4].copy_from_slice(&limit.to_be_bytes());
        prop_assert_eq!(c.input_size(&prefix),Ok(limit as usize));
        prefix[..4].copy_from_slice(&(limit+1).to_be_bytes());
        prop_assert_eq!(c.input_size(&prefix),Err(Error::Frame));
    }

    #[test]
    fn corrupt_prefix_ends_transport(length in 4097u32..=u32::MAX, offset in any::<u8>(), channel in any::<u16>()) {
        let mut out=[0;512];
        let mut c=authenticated(&mut out)?;
        prop_assert_eq!(c.framing_error(&mut out), Err(Error::Sequence));
        let mut slots=[Session::default();4];
        c.receive(&packet(0x10,0,1,b"\xa1\x01c"),&Login,&mut slots,&mut out)?;
        let mut header=[0;8];
        header[..4].copy_from_slice(&length.to_be_bytes());
        header[4]=offset;
        header[6..].copy_from_slice(&channel.to_be_bytes());
        prop_assert_eq!(c.input_size(&header),Err(Error::Frame));
        prop_assert_eq!(c.framing_error(&mut []), Err(Error::Capacity));
        prop_assert_eq!(c.phase(),Phase::Ready);
        let n=c.framing_error(&mut out)?;
        prop_assert_eq!(size(&out[..n],false,512,0)?,n);
        prop_assert_eq!(out[10],0x18);
        prop_assert!(out[..n].ends_with(b"amqp:connection:framing-error"));
        prop_assert_eq!(c.phase(),Phase::Done);
        prop_assert_eq!(c.framing_error(&mut out), Err(Error::Sequence));
    }

    #[test]
    fn illegal_channel_closes_without_allocating_session(channel in 4u16..=u16::MAX, during_open in any::<bool>()) {
        let mut out=[0;512];
        let mut c=authenticated(&mut out)?;
        let mut slots=[Session::default();4];
        if !during_open {
            c.receive(&packet(0x10,0,1,b"\xa1\x01c"),&Login,&mut slots,&mut out)?;
        }
        let input=packet(if during_open {0x10} else {0x11},channel,0,b"");
        let n=c.receive(&input,&Login,&mut slots,&mut out)?;
        prop_assert_eq!(c.phase(),Phase::Closing);
        prop_assert!(slots.iter().all(|s|s.remote.is_none()));
        let start=if during_open {size(&out[..n],false,512,0)?} else {0};
        prop_assert_eq!(out[start+10],0x18);
        prop_assert!(out[..n].ends_with(b"amqp:connection:framing-error"));
        prop_assert_eq!(c.receive(&packet(0x18,0,0,b""),&Login,&mut slots,&mut out)?,0);
        prop_assert_eq!(c.phase(),Phase::Done);
    }
}

#[test]
fn directional_handles_cross_bitmap_word() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut pool = payloads::Pool::<4096>::new();
    let mut sessions = [Session::default(); 4];
    let mut links = Vec::with_capacity(66);
    links.resize_with(66, || None);
    let mut c = authenticated_with_links(&mut out, 66)?;
    c.receive(
        &packet(0x10, 0, 1, b"\xa1\x01x"),
        &Login,
        &mut sessions,
        &mut out,
    )?;
    c.receive(
        &packet(0x11, 3, 5, b"@CCCR\x40"),
        &Login,
        &mut sessions,
        &mut out,
    )?;
    for handle in (0u8..64).chain([65, 64]) {
        let mut fields = vec![
            0xa1,
            2,
            b'a' + handle / 10,
            b'a' + handle % 10,
            0x52,
            handle,
        ];
        fields.extend_from_slice(b"B@@@\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C");
        let action = c.link(
            &packet(0x12, 3, 10, &fields),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out,
        )?;
        if handle == 64 {
            let Some(Action::End { length, .. }) = action else {
                return Err(Error::Sequence);
            };
            assert!(out[..length].ends_with(b"amqp:resource-limit-exceeded"));
            assert!(links.iter().all(Option::is_none));
        } else {
            let Some(Action::Lookup(i)) = action else {
                return Err(Error::Sequence);
            };
            links[i]
                .as_mut()
                .ok_or(Error::Sequence)?
                .attached(&sessions, Some(91), &mut out)?;
            assert_eq!(&out[18..23], &[0x70, 0, 0, 0, handle.min(64)]);
        }
    }
    Ok(())
}

proptest! {
    #[test]
    fn directional_handles(limit in 0u8..8, capacity in 1u8..=8, operations in prop::collection::vec(0u8..8, 2..40)) {
        let mut out = [0; 512];
        let mut pool = payloads::Pool::<4096>::new();
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 8];
        let mut c = authenticated_with_links(&mut out,u32::from(capacity))?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,5,&[0x40,0x43,0x43,0x43,0x52,limit]),&Login,&mut sessions,&mut out)?;
        let mut mapped = [None; 8];
        for handle in operations {
            if let Some(local) = mapped[usize::from(handle)].take() {
                let frame = packet(0x16,3,2,&[0x52,handle,0x41]);
                let result = c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
                prop_assert_eq!(result,Some(Action::Reply(20)));
                prop_assert_eq!(out[18],local);
                continue;
            }
            let mut fields = vec![0xa1,1,b'a'+handle,0x52,handle];
            fields.extend_from_slice(b"B@@@\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C");
            let action = c.link(&packet(0x12,3,10,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
            let expected = (0..=limit)
                .find(|h| !mapped.contains(&Some(*h)))
                .filter(|_| mapped.iter().flatten().count() < usize::from(capacity));
            let Some(free) = expected else {
                let Some(Action::End {length, ..}) = action else {
                    return Err(TestCaseError::fail("missing session resource error"));
                };
                prop_assert!(out[..length].ends_with(b"amqp:resource-limit-exceeded"));
                prop_assert!(links.iter().all(Option::is_none));
                break;
            };
            let Some(Action::Lookup(i)) = action else {
                return Err(TestCaseError::fail("missing lookup"));
            };
            let local = if handle <= limit && !mapped.contains(&Some(handle)) { handle } else { free };
            mapped[usize::from(handle)] = Some(local);
            let n = links[i].as_mut().ok_or(Error::Sequence)?.attached(&sessions,Some(91),&mut out)?;
            prop_assert_eq!(&out[17..22], &[0x70,0,0,0,local]);
            let flow = size(&out[..n],false,512,0)?;
            prop_assert_eq!(out[flow+10],0x13);
            prop_assert_eq!(out[n-8],local);
        }
    }

    #[test]
    fn sparse_handle(handle in 8u32..=u32::MAX) {
        let mut out = [0; 512];
        let mut pool = payloads::Pool::<4096>::new();
        let mut sessions = [Session::default(); 4];
        let mut links = [const { None }; 2];
        let c = ready_sender(&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut fields = b"\xa1\x01Zp".to_vec();
        fields.extend_from_slice(&handle.to_be_bytes());
        fields.extend_from_slice(b"B@@@\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C");
        let frame = packet(0x12,3,10,&fields);
        prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(1)));
        links[1].as_mut().ok_or(Error::Sequence)?.attached(&sessions,Some(91),&mut out)?;
        prop_assert_eq!(&out[18..22], &handle.to_be_bytes());
        let mut closing=fields[3..8].to_vec();
        closing.push(0x41);
        let frame = packet(0x16,3,2,&closing);
        prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(20)));
        prop_assert_eq!(&out[15..19], &handle.to_be_bytes());
        prop_assert!(links[0].is_some() && links[1].is_none());
    }

    #[test]
    fn invalid_link_frame_ends_one_session(handle in 2u32..=u32::MAX, case in 0u8..13,
        start in any::<u32>(), span in prop_oneof![Just(1u32<<31), Just(u32::MAX), (1u32<<31)..=u32::MAX]) {
        let mut out=[0;800];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};2];
        let mut c=second_senders(&mut out,&mut sessions,&mut links,&mut pool)?;
        c.receive(&packet(0x11,2,4,b"@CCC"),&Login,&mut sessions,&mut out)?;
        let first=transfer(6,FIRST,b"\0Su")?;
        c.link(&first,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert!(pool.occupied);
        let mut fields=if case<2 {vec![0x43,0x43,0x52,case,0x43,0x70]} else {vec![0x70]};
        fields.extend_from_slice(&handle.to_be_bytes());
        let invalid=match case {
            0|1=>packet(0x13,3,5,&fields),
            2=>{fields.extend_from_slice(b"R\x01\xa0\x01xC");transfer(4,&fields,b"\0Su\xa0\0")?},
            3=>packet(0x16,3,1,&fields),
            4=>sender(b"new",b"/queues/work")?,
            5=>transfer(4,b"R\x01@\xa0\x01tC",b"")?,
            6=>transfer(4,b"R\x01C\xa0\x01tC",b"")?,
            10|11=>{
                let mut range=sender_range(start,start.wrapping_add(span));
                if case==11 {range[20]=0x41;}
                range
            },
            12=>packet(0x15,3,5,b"AC@A\0S#\xc0\x03\x02CD"),
            _=>{
                let bad=transfer(4,b"R\x01R\x01@C",b"")?;
                let Some(Action::Reply(n))=c.link(&bad,&mut sessions,&mut links,&mut pool,&mut out)? else {
                    return Err(TestCaseError::fail("missing Detach"));
                };
                prop_assert_eq!(out[10],0x16);
                prop_assert!(out[..n].windows(18).any(|s|s==b"amqp:invalid-field"));
                match case {
                    7 => bad,
                    8 => packet(0x13,3,5,b"CCR\x02CR\x01"),
                    _ => sender_range(u32::MAX, 1),
                }
            },
        };
        let Some(Action::End{channel,length})=c.link(&invalid,&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing End"));
        };
        let condition: &[u8]=match case {0=>b"amqp:session:window-violation",4=>b"amqp:session:handle-in-use",5|6|10|11=>b"amqp:invalid-field",12=>b"amqp:illegal-state",7..=9=>b"amqp:session:errant-link",_=>b"amqp:session:unattached-handle"};
        prop_assert_eq!(channel,0);
        prop_assert!(out[..length].ends_with(condition));
        prop_assert!(links.iter().all(Option::is_none) && !pool.occupied);
        prop_assert_eq!(sessions[1].remote,Some(2));
        c.arm_end(&mut sessions,channel,123)?;
        prop_assert_eq!(c.take_session_change(),Some((channel,false)));
        prop_assert!(c.arm_end(&mut sessions,channel,456).is_err());
        prop_assert_eq!(sessions[0].ending,Some(123));
        prop_assert_eq!(c.link(&invalid,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
        prop_assert_eq!(c.receive(&packet(0x17,3,0,b""),&Login,&mut sessions,&mut out)?,0);
        prop_assert!(sessions[0].remote.is_none());
        prop_assert_eq!(c.phase(),Phase::Ready);
    }
}

proptest! {
    #[test]
    fn coordinator_failure_obeys_source_outcomes(
        allow in any::<bool>(), reverse in any::<bool>(), wide in any::<bool>(), omit in any::<bool>(),
        scalar in any::<bool>()
    ) {
        let mut out=[0;512];
        let mut pool=payloads::Pool::<4096>::new();
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,0,4,b"@CCC"),&Login,&mut sessions,&mut out)?;
        let mut fields=b"\xa1\x01T\x43\x42@@".to_vec();
        if omit { fields.push(0x40); } else {
            let mut symbols=vec![b"amqp:accepted:list".as_slice()];
            if allow {symbols.push(b"amqp:rejected:list");}
            if reverse {symbols.reverse();}
            let mut body=vec![0xa3];
            for name in &symbols {
                body.push(u8::try_from(name.len())?);
                body.extend_from_slice(name);
            }
            let mut array=Vec::new();
            if wide {
                array.push(0xf0);
                array.extend_from_slice(&u32::try_from(body.len()+4)?.to_be_bytes());
                array.extend_from_slice(&u32::try_from(symbols.len())?.to_be_bytes());
            } else {
                array.extend_from_slice(&[0xe0,u8::try_from(body.len()+1)?,u8::try_from(symbols.len())?]);
            }
            array.extend(body);
            if scalar {
                array = if allow {
                    b"\xb3\0\0\0\x12amqp:rejected:list".to_vec()
                } else {
                    b"\xa3\x12amqp:accepted:list".to_vec()
                };
            }
            fields.extend_from_slice(b"\0S(\xc0");
            fields.push(u8::try_from(array.len()+10)?);
            fields.extend_from_slice(b"\x0a@@@@@@@@@");
            fields.extend(array);
        }
        fields.extend_from_slice(b"\0S0E@@C");
        let attach=packet(0x12,0,10,&fields);
        c.link(&attach,&mut sessions,&mut links,&mut pool,&mut out)?;
        let mut transfer=packet(0x14,0,4,b"CC\xa0\x01tC");
        transfer.extend_from_slice(b"\0Sw\0S1E");
        let len=u32::try_from(transfer.len())?;
        transfer[..4].copy_from_slice(&len.to_be_bytes());
        let action=c.link(&transfer,&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Control{index:0,command:amqp_sql_protocol::amqp10::Command::Declare}));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let n=link.controlled(&sessions,Err(b"amqp:resource-limit-exceeded"),&mut out)?;
        let first=size(&out[..n],false,512,0)?;
        prop_assert_eq!(link.coordinator(),allow||omit);
        if allow || omit {
            prop_assert_eq!(out[10],0x15);
            prop_assert_eq!(out[first+10],0x13);
        } else {
            prop_assert_eq!(out[10],0x16);
            prop_assert_eq!(first,n);
            link.arm(10);
            prop_assert!(link.expired(10_000_000_010));
            let detach=packet(0x16,0,2,b"CA");
            let reply=c.link(&detach,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert!(matches!(reply,Some(Action::Reply(n)) if n>0));
            prop_assert_eq!(out[10],0x13);
            prop_assert!(links[0].is_none());
        }
    }
}

proptest! {
    #[test]
    fn unsettled_window_wraps(
        start in prop_oneof![any::<u32>(), (u32::MAX-6)..=u32::MAX],
        lo in 0u32..8, width in 0u32..8, implicit in 0u8..3
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_send_id=start;
        let mut credit=receiver::CREDIT.to_vec();
        *credit.last_mut().ok_or(Error::Encoding)?=16;
        c.link(&credit,&mut sessions,&mut links,&mut pool,&mut out)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let msg=Message{properties:&[0,0],body:b"window"};
        for i in 0..Link::MAX_UNSETTLED {
            prop_assert!(link.writable(&sessions));
            prop_assert_eq!(link.last_credit(&sessions),i+1==Link::MAX_UNSETTLED);
            prop_assert!(link.send(&mut sessions,&msg,false,&mut out)?.1);
        }
        prop_assert!(!link.writable(&sessions));
        prop_assert!(link.released(&mut out).is_err());
        prop_assert!(link.discharge_delivery(false,&mut out).is_err());
        let hi=(lo+width).min(7);
        let mut fields=vec![0x41,0x70];
        fields.extend_from_slice(&start.wrapping_add(lo).to_be_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&start.wrapping_add(hi).to_be_bytes());
        let unchanged = packet(0x15,0,3,&fields);
        prop_assert_eq!(c.link(&unchanged,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
        let (count,tail): (u8,&[u8])=match implicit {
            0 => (5,b"\x42\0S$E"),
            1 => (4,b"\x41"),
            _ => (6,b"\x41\x40\x41"),
        };
        fields.extend_from_slice(tail);
        let range=packet(0x15,0,count,&fields);
        let mut action=c.link(&range,&mut sessions,&mut links,&mut pool,&mut out)?.ok_or(Error::Sequence)?;
        for _ in lo..=hi {
            prop_assert_eq!(action,Action::Settle{transaction:None,index:0,first:start.wrapping_add(lo),
                last:start.wrapping_add(hi),requeue:implicit!=0,failed:implicit!=0,undeliverable:false,annotations:0,reply:implicit==0});
            action=Link::committed(&mut links,action,&mut out)?;
        }
        prop_assert!(matches!(action,Action::Reply(n) if (n>0)==(implicit==0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        for i in 0..8 {
            let id=start.wrapping_add(i);
            prop_assert_eq!(link.matching(id,id).count(),usize::from(!(lo..=hi).contains(&i)));
        }
        for _ in lo..=hi {
            prop_assert!(link.send(&mut sessions,&msg,false,&mut out)?.1);
        }
        prop_assert!(!link.writable(&sessions));
        prop_assert_eq!(c.link(&range,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
    }
}

proptest! {
    #[test]
    fn stalled_fragment_requests_one_update_per_window(id in any::<u32>(), span in 0..=i32::MAX as u32) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_send_id=id;
        sessions[0].incoming_window=1;
        let msg=Message{properties:&[0,0],body:&[1;1200]};
        let report=|first:u32,last:u32| {
            let mut fields=b"Ap".to_vec();
            fields.extend_from_slice(&first.to_be_bytes());
            fields.push(0x70);
            fields.extend_from_slice(&last.to_be_bytes());
            fields.extend_from_slice(b"B\0S#\xc0\x03\x02CD");
            packet(0x15,0,5,&fields)
        };
        let progress=report(id.wrapping_sub(span),id);
        let unrelated=report(id.wrapping_add(1),id.wrapping_add(1));
        for next in 1..=3u8 {
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert_eq!(link.send(&mut sessions,&msg,false,&mut out)?.1,next==3);
            prop_assert_eq!(c.link(&unrelated,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            if next<3 {
                prop_assert!(c.link(&progress,&mut sessions,&mut links,&mut pool,&mut out[..8]).is_err());
                prop_assert!(!sessions[0].window_requested);
                let Some(Action::Reply(n))=c.link(&progress,&mut sessions,&mut links,&mut pool,&mut out)? else {
                    return Err(TestCaseError::fail("missing window request"));
                };
                prop_assert_eq!(size(&out[..n],false,512,0)?,n);
                prop_assert_eq!((out[10],out[13]),(0x13,10));
                prop_assert!(out[..n].ends_with(b"@@@@@A"));
            }
            prop_assert_eq!(c.link(&progress,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert_eq!(sessions[0].incoming_window,0);
            prop_assert_eq!(sessions[0].window_requested,next<3);
            prop_assert!(!links[0].as_ref().ok_or(Error::Sequence)?.writable(&sessions));
            let update=packet(0x13,0,4,&[0x52,next,0x52,1,0x43,0x52,127]);
            prop_assert_eq!(c.link(&update,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert!(!sessions[0].window_requested);
        }
        prop_assert_eq!(links[0].as_ref().ok_or(Error::Sequence)?.matching(id,id).count(),1);
    }
}

proptest! {
    #[test]
    fn received_is_progress_only(section in any::<u32>(), offset in any::<u64>(),symbolic in any::<bool>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let msg=Message{properties:&[0,0],body:&[1;600]};
        let mut fields=b"AC@B\0".to_vec();
        fields.extend_from_slice(if symbolic {b"\xa3\x12amqp:received:list"} else {b"S#".as_slice()});
        fields.extend_from_slice(b"\xc0\x0f\x02\x70");
        fields.extend_from_slice(&section.to_be_bytes());
        fields.push(0x80);
        fields.extend_from_slice(&offset.to_be_bytes());
        for complete in [false,true] {
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert_eq!(link.send(&mut sessions,&msg,false,&mut out)?.1,complete);
            let before=sessions[0].incoming_window;
            prop_assert_eq!(c.link(&packet(0x15,0,5,&fields),&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert_eq!(sessions[0].incoming_window,before);
            let link=links[0].as_ref().ok_or(Error::Sequence)?;
            prop_assert_eq!(link.writable(&sessions),!complete);
            prop_assert_eq!(link.matching(0,0).count(),1);
        }
        let malformed=packet(0x15,0,5,b"AC@B\0S#\xc0\x03\x02CC");
        prop_assert!(c.link(&malformed,&mut sessions,&mut links,&mut pool,&mut out).is_err());
        let accept=c.link(receiver::ACCEPT,&mut sessions,&mut links,&mut pool,&mut out)?.ok_or(Error::Sequence)?;
        prop_assert_eq!(Link::committed(&mut links,accept,&mut out)?,Action::Reply(0));
        fields[3]=0x41;
        let Some(Action::End{channel,length})=c.link(&packet(0x15,0,5,&fields),&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing End on settled Received"));
        };
        prop_assert_eq!(channel,0);
        prop_assert!(out[..length].ends_with(b"amqp:illegal-state"));
    }
}

proptest! {
    #[test]
    fn suspended_receiver_tags(start in any::<u32>(),count in 0u8..=8,wide in any::<bool>(),bad in any::<bool>(),handle in 0u8..=3,terminal in any::<bool>(),code in 0x24u8..=0x27, partial in any::<bool>(), progress in any::<Option<(u32,u64)>>(), malformed in any::<bool>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_send_id=start;
        let mut credit=receiver::CREDIT.to_vec();
        *credit.last_mut().ok_or(Error::Encoding)?=9;
        c.link(&credit,&mut sessions,&mut links,&mut pool,&mut out)?;
        let msg=Message{properties:&[0,0],body:b"held"};
        for i in 0..count {
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            let interrupt=partial && i+1==count;
            let cap=if interrupt {34}else{512};
            prop_assert_eq!(link.send(&mut sessions,&msg,false,&mut out[..cap])?.1,!interrupt);
        }
        let reply=c.link(&packet(0x16,0,1,b"C"),&mut sessions,&mut links,&mut pool,&mut out)?;
        let Some(Action::Reply(n))=reply else {return Err(TestCaseError::fail("missing Detach"));};
        prop_assert_eq!(out[n-1],0x42);
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.suspended());
        prop_assert_eq!(link.interrupted_delivery(),partial && count>0);
        prop_assert!(!link.writable(&sessions));
        link.arm(5);
        link.arm(100);
        prop_assert!(!link.expired(30_000_000_004));
        prop_assert!(link.expired(30_000_000_005));

        let mut fields=vec![0xa1,1,b'R',0x52,handle];
        fields.extend_from_slice(&receiver::SOURCE[18..]);
        fields.push(0x40);
        let entries=count+u8::from(bad);
        let mut state=vec![0x40];
        if terminal {
            state=vec![0,0x53,code,0x45];
        } else if let Some((section,offset))=progress {
            state=vec![0,0x53,0x23,0xc0,15,2,0x70];
            state.extend_from_slice(&section.to_be_bytes());
            state.push(if malformed {0x81}else{0x80});
            state.extend_from_slice(&offset.to_be_bytes());
        }
        let bad=bad || (!terminal && progress.is_some() && malformed && count>0);
        let width=6+u8::try_from(state.len()).map_err(|_|Error::Capacity)?;
        if wide {
            fields.push(0xd1);
            fields.extend_from_slice(&u32::from(4+width*entries).to_be_bytes());
            fields.extend_from_slice(&u32::from(2*entries).to_be_bytes());
        } else {
            fields.extend_from_slice(&[0xc1,1+width*entries,2*entries]);
        }
        for i in (0..entries).rev() {
            fields.extend_from_slice(&[0xa0,4]);
            fields.extend_from_slice(&start.wrapping_add(u32::from(i)).to_be_bytes());
            fields.extend_from_slice(&state);
        }
        let reply=c.link(&packet(0x12,0,8,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        let Some(Action::Reply(n))=reply else {return Err(TestCaseError::fail("missing Attach"));};
        let first=size(&out[..n],false,512,0)?;
        let link=links[0].as_ref().ok_or(Error::Sequence)?;
        prop_assert!(!link.suspended());
        prop_assert!(!link.writable(&sessions));
        prop_assert_eq!(link.matching(0,u32::MAX).count(),if bad {usize::from(count)}else{0});
        if bad {
            prop_assert_eq!(out[first+10],0x16);
        } else {
            prop_assert_eq!(first,n);
            prop_assert!(out[..n].windows(3).any(|v| v==[0xc1,1+7*count,2*count]));
            prop_assert!(!link.expired(u64::MAX));
            let flow=if wide {
                packet(0x13,0,7,&[0x43,0x52,127,0x43,0x52,127,0x52,handle,0x40,0x52,1])
            }else{
                packet(0x13,0,7,&[0x43,0x52,127,0x43,0x52,127,0x52,handle,0x52,count,0x52,1])
            };
            c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?;
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            prop_assert!(link.writable(&sessions));
            if !terminal && count>0 {
                let fresh = start.wrapping_add(u32::from(count));
                prop_assert!(link.pending_resumes());
                prop_assert_eq!(link.replay_slot(),Some(0));
                prop_assert_eq!(link.starting_claim(),None);
                prop_assert!(link.send(&mut sessions,&msg,false,&mut out[..35]).is_err());
                let (n,done)=link.send(&mut sessions,&msg,false,&mut out)?;
                prop_assert!(done && out[..n].ends_with(b"held"));
                prop_assert_eq!(&out[20..24],&fresh.to_be_bytes());
                prop_assert_eq!(&out[26..30],&start.to_be_bytes());
                prop_assert_eq!(out[35],0x41);
                prop_assert_eq!(link.pending_resumes(),count>1);
                prop_assert_eq!(link.matching(fresh,fresh).next(),Some(0));
                prop_assert_eq!(link.matching(start,start).next(),None);
                prop_assert!(!link.writable(&sessions));
            }
            if terminal && count>0 {
                prop_assert_eq!(link.resume_claim(),Some((0,code>=0x26,code==0x25,false)));
                prop_assert!(link.resume_committed(&mut sessions,0,&mut []).is_err());
                let n=link.resume_committed(&mut sessions,0,&mut out)?;
                prop_assert_eq!(size(&out[..n],false,512,0)?,n);
                prop_assert_eq!(out[10],0x14);
                prop_assert_eq!(&out[20..24],&start.wrapping_add(u32::from(count)).to_be_bytes());
                prop_assert_eq!(&out[26..30],&start.to_be_bytes());
                prop_assert_eq!(out[n-1],0x41);
                prop_assert!(!link.writable(&sessions));
                // Repeating a count-less Flow does not replenish spent credit.
                c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?;
                let link=links[0].as_ref().ok_or(Error::Sequence)?;
                prop_assert!(!link.writable(&sessions));
                prop_assert_eq!(link.vacant(),Some(0));
            }
        }
    }
}

proptest! {
    #[test]
    fn dynamic_terminus_lifetime(peer in 0u16..4,code in 43u8..=46,owner in 1i64..=i64::MAX,generation in 1u64..=u64::MAX,
            receiver in any::<bool>(),symbolic in any::<bool>(),valid in any::<bool>(),wide in any::<bool>(), mode in 0u8..=4, first in any::<bool>()){
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,0,4,b"@C\x52\x7f\x52\x7f"),&Login,&mut sessions,&mut out)?;
        let mut fields=b"\xa1\x01DC".to_vec();
        fields.extend_from_slice(if receiver {b"A@@\0S(".as_slice()}else{b"B@@@\0S)"});
        let mut policy=b"\xa3\x0flifetime-policy\0".to_vec();
        if symbolic{
            let symbol=match (valid,code){(true,43)=>b"amqp:delete-on-close:list".as_slice(),(true,44)=>b"amqp:delete-on-no-links:list".as_slice(),(true,45)=>b"amqp:delete-on-no-messages:list".as_slice(),(true,46)=>b"amqp:delete-on-no-links-or-messages:list".as_slice(),_=>b"amqp:unsupported:list"};
            policy.extend_from_slice(&[0xa3,u8::try_from(symbol.len())?]);
            policy.extend_from_slice(symbol);
        }else{
            policy.extend_from_slice(&[0x53,if valid {code}else{0x2f}]);
        }
        policy.push(0x45);
        let count = if mode == 0 { 2u8 } else { 4 };
        if mode != 0 {
            let mut modes=b"\xa3\x14supported-dist-modes".to_vec();
            modes.extend_from_slice(match mode {
                1 => b"\xa3\x04move",
                2 => b"\xe0\x07\x01\xa3\x04move",
                3 => b"\xf0\0\0\0\x0d\0\0\0\x01\xb3\0\0\0\x04move",
                _ => b"\xe0\x0c\x02\xa3\x04move\x04copy",
            });
            if first {
                modes.extend_from_slice(&policy);
                policy = modes;
            } else {
                policy.extend_from_slice(&modes);
            }
        }
        let mut node=b"@@@@A".to_vec();
        if wide{
            node.push(0xd1);
            node.extend_from_slice(&u32::try_from(policy.len()+4)?.to_be_bytes());
            node.extend_from_slice(&u32::from(count).to_be_bytes());
        }else{
            node.extend_from_slice(&[0xc1,u8::try_from(policy.len()+1)?,count]);
        }
        node.extend_from_slice(&policy);
        fields.extend_from_slice(&[0xc0,u8::try_from(node.len()+1)?,6]);
        fields.extend_from_slice(&node);
        if !receiver {fields.extend_from_slice(b"@@C");}
        let attach=packet(0x12,0,if receiver{6}else{10},&fields);
        let action=c.link(&attach,&mut sessions,&mut links,&mut pool,&mut out)?;
        if !valid || mode == 4 {
            prop_assert!(matches!(action,Some(Action::Reply(_))));
            prop_assert!(!links[0].as_ref().ok_or(Error::Sequence)?.owns_dynamic());
            return Ok(());
        }
        prop_assert_eq!(action,Some(if receiver{Action::Subscribe(0)}else{Action::Lookup(0)}));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let unnamed=if receiver{link.subscribed(None,&mut out)}else{link.attached(&sessions,Some(1),&mut out)};
        prop_assert_eq!(unnamed,Err(Error::Sequence));
        prop_assert!(link.assign_dynamic(0,generation).is_err());
        link.assign_dynamic(owner,generation)?;
        let expected=format!("amq.dyn-{owner:016x}{generation:016x}");
        prop_assert_eq!(link.node(),expected.as_bytes());
        prop_assert!(link.assign_dynamic(1,1).is_err());
        let n=if receiver{link.subscribed(None,&mut out)?}else{link.attached(&sessions,Some(1),&mut out)?};
        prop_assert!(out[..n].windows(3).any(|s|s==[0x53,code,0x45]));
        prop_assert!(out[..n].windows(31).any(|s|s==b"\xa3\x14supported-dist-modes\xe0\x07\x01\xa3\x04move"));
        prop_assert!(out[..n].windows(40).any(|s|s==expected.as_bytes()));
        c.link(&packet(0x16,0,2,b"CB"),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert!(links[0].as_ref().ok_or(Error::Sequence)?.suspended());
        let local = u16::from(peer!=0);
        if peer!=0 {
            c.receive(&packet(0x11,peer,4,b"@C\x52\x7f\x52\x7f"),&Login,&mut sessions,&mut out)?;
        }
        let resume=packet(0x12,peer,if receiver{6}else{10},&fields);
        let reply=c.link(&resume,&mut sessions,&mut links,&mut pool,&mut out)?;
        let Some(Action::Reply(n))=reply else {return Err(TestCaseError::fail("missing dynamic resume"));};
        prop_assert!(out[..n].windows(3).any(|s|s==[0x53,code,0x45]));
        prop_assert!(out[..n].windows(31).any(|s|s==b"\xa3\x14supported-dist-modes\xe0\x07\x01\xa3\x04move"));
        prop_assert!(out[..n].windows(40).any(|s|s==expected.as_bytes()));
        prop_assert_eq!(&out[6..8],&local.to_be_bytes());
        prop_assert_eq!(links[0].as_ref().ok_or(Error::Sequence)?.channel(),local);
        c.link(&packet(0x16,peer,2,b"CA"),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert!(links[0].is_none());
    }
}

proptest! {
    #[test]
    fn peer_receive_cursor(start in prop_oneof![Just(0u32),Just(u32::MAX),any::<u32>()],
        sent in prop_oneof![Just(0u32), Just(2), Just(u32::MAX), any::<u32>()],
        report in any::<u32>(), kind in 0u8..6, window in any::<u32>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].peer_next_incoming=start;
        sessions[0].next_outgoing=start.wrapping_add(sent);
        sessions[0].incoming_window=0;
        sessions[0].window_requested=true;
        let delta=match kind {
            0=>0,1=>sent,2=>sent.wrapping_add(1),3=>u32::MAX,4=>sent/2,_=>report,
        };
        let cursor=start.wrapping_add(delta);
        let mut fields=vec![0x70];
        fields.extend_from_slice(&cursor.to_be_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&window.to_be_bytes());
        fields.extend_from_slice(b"R\x01R\x03");
        let flow=packet(0x13,0,4,&fields);
        let action=c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?;
        if delta>sent {
            let Some(Action::End{channel,length})=action else {
                return Err(TestCaseError::fail("invalid peer receive cursor accepted"));
            };
            prop_assert_eq!(channel,0);
            prop_assert!(out[..length].ends_with(b"amqp:session:window-violation"));
            prop_assert_eq!(sessions[0].peer_next_incoming,start);
            prop_assert_eq!(sessions[0].next_incoming,0);
            prop_assert_eq!(sessions[0].outgoing_window,127);
            prop_assert_eq!(sessions[0].incoming_window,0);
            prop_assert!(sessions[0].window_requested && links[0].is_none());
        } else {
            let usable=window.saturating_sub(sent-delta);
            prop_assert_eq!(action,Some(Action::Reply(0)));
            prop_assert_eq!(sessions[0].peer_next_incoming,cursor);
            prop_assert_eq!(sessions[0].next_incoming,1);
            prop_assert_eq!(sessions[0].outgoing_window,3);
            prop_assert_eq!(sessions[0].window_requested,usable==0);
            prop_assert_eq!(sessions[0].incoming_window,usable);
            prop_assert_eq!(c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
            prop_assert_eq!(sessions[0].incoming_window,usable);
        }
        prop_assert_eq!(sessions[0].next_outgoing,start.wrapping_add(sent));
    }

    #[test]
    fn flow_sequence_update(start in any::<u32>(),
        delta in prop_oneof![Just(0u32),Just(1),Just(0x7fff_ffff),Just(0x8000_0000),Just(u32::MAX),any::<u32>()],
        window in any::<u32>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[const{None};1];
        let c=ready_sender(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_incoming=start;
        let next=start.wrapping_add(delta);
        let mut fields=b"CR\x05p".to_vec();
        fields.extend_from_slice(&next.to_be_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&window.to_be_bytes());
        fields.extend_from_slice(b"@@@@@A");
        let flow=packet(0x13,3,10,&fields);
        let response=c.link(&flow,&mut sessions,&mut links,&mut pool,&mut out)?;
        if i32::try_from(delta).is_err() {
            let Some(Action::End{length,..})=response else {
                return Err(TestCaseError::fail("expected End"));
            };
            prop_assert!(out[..length].ends_with(b"amqp:session:window-violation"));
            prop_assert_eq!(sessions[0].next_incoming,start);
            prop_assert_eq!(sessions[0].outgoing_window,127);
            prop_assert_eq!(sessions[0].incoming_window,127);
        } else {
            let Some(Action::Reply(_))=response else {
                return Err(TestCaseError::fail("expected echo"));
            };
            prop_assert_eq!(&out[14..19],&fields[3..8]);
            prop_assert_eq!(sessions[0].next_incoming,next);
            prop_assert_eq!(sessions[0].outgoing_window,window);
            prop_assert_eq!(sessions[0].incoming_window,5);
            prop_assert_eq!(sessions[0].next_delivery,None);
            let first=transfer(6,FIRST,b"\0Su")?;
            c.link(&first,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(sessions[0].next_incoming,next.wrapping_add(1));
            prop_assert_eq!(sessions[0].outgoing_window,window.saturating_sub(1));
            prop_assert_eq!(sessions[0].next_delivery,Some(1));
        }
    }
}

proptest! {
    #[test]
    fn direct_open_matches_authenticated_guest(
        host in "[a-z/]{0,40}", limit in any::<u32>(), principal in 1u32..=2,
        idle in 0u32..=1000, heartbeat in any::<bool>()) {
        let mut out = [0;512];
        let id = core::num::NonZeroU32::new(principal).ok_or(Error::Capacity)?;
        let (mut direct,n) = Connection::start_direct(4096,4,8,id,&mut out)?;
        prop_assert_eq!(&out[..n], AMQP_1_0);
        prop_assert_eq!(direct.phase(),Phase::Open);
        prop_assert!(direct.input_size(&[0,0,2,1,2,0,0,0]).is_err());
        if heartbeat {
            prop_assert_eq!(direct.receive(&HEARTBEAT,&Login,&mut [],&mut out)?,0);
            prop_assert_eq!(direct.phase(),Phase::Open);
        }
        let host = if host.is_empty() { "/" } else { host.as_str() };
        let mut fields = b"\xa1\x01c\xa1".to_vec();
        fields.push(u8::try_from(host.len()+6)?);
        fields.extend_from_slice(b"vhost:");
        fields.extend_from_slice(host.as_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&limit.to_be_bytes());
        fields.extend_from_slice(b"@p");
        fields.extend_from_slice(&idle.to_be_bytes());
        let open = packet(0x10,0,5,&fields);
        let n=direct.receive(&open,&Login,&mut [],&mut out)?;
        if principal==1 {
            let mut reference=[0;512];
            let mut sasl=authenticated(&mut reference)?;
            let len=sasl.receive(&open,&Login,&mut [],&mut reference)?;
            prop_assert_eq!(&out[..n],&reference[..len]);
            prop_assert_eq!(direct.phase(),sasl.phase());
        }
        let allowed=principal==1 && host=="/" && limit>=512 && !(1..500).contains(&idle);
        prop_assert_eq!(direct.phase(),if allowed{Phase::Ready}else{Phase::Closing});
        if principal!=1 || host!="/" {
            prop_assert!(out[..n].ends_with(b"amqp:unauthorized-access"));
        }
    }
}
proptest! {
    #[test]
    fn selector_arithmetic(left in any::<i64>(), right in any::<i64>(), grouped in any::<bool>(), invert in any::<bool>()) {
        use amqp_sql_protocol::amqp10::compile_selector;
        let mut buf=[0;255];
        let value=if grouped{format!("(x+{left})*y")}else{format!("x+{left}*y")};
        let comparison=if invert{"<>"}else{"="};
        let expression=format!("NOT ({value} {comparison} -z / {right}) OR paid = TRUE");
        let mut expected=b"\xffJMS\x02D\x01xN".to_vec();
        expected.extend(left.to_be_bytes());
        expected.extend(if grouped{b"+D\x01y*"}else{b"D\x01y*+"});
        expected.extend(b"D\x01z~N");
        expected.extend(right.to_be_bytes());
        expected.extend(b"/q");
        if invert{expected.push(b'!');}
        expected.extend(b"!t\x04paid|");
        prop_assert_eq!(compile_selector(expression.as_bytes(),&mut buf)?,expected.as_slice());
    }
}

#[test]
fn arithmetic_limits() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::compile_selector;
    let mut buf = [0; 255];
    let nested = format!("{}a+b{}=c", "(".repeat(125), ")".repeat(125));
    assert_eq!(
        compile_selector(nested.as_bytes(), &mut buf)?,
        b"\xffJMS\x02D\x01aD\x01b+D\x01cq"
    );
    assert_eq!(
        compile_selector(b"x-secret=cost", &mut buf)?,
        b"\xffJMS\x02D\x01xD\x06secret-D\x04costq"
    );
    assert_eq!(
        compile_selector(b"a/b/c NOT BETWEEN +d AND -(e-f)", &mut buf)?,
        b"\xffJMS\x02D\x01aD\x01b/D\x01c/D\x01dD\x01eD\x01f-~R!"
    );
    for bad in [
        "x+y",
        "a=5+",
        "a+*b=c",
        "a+(b=c)",
        "(a+b=c)*d",
        "a>b>c",
        "x / = 5",
        "x BETWEEN y AND",
        "a=1+2AND TRUE",
        "a+JMSType=1",
        "x+(y*z=2",
        "x+1 > '1'",
        "x+(2.e)=3",
        "x=9223372036854775808+1",
    ] {
        assert!(compile_selector(bad.as_bytes(), &mut buf).is_err(), "{bad}");
    }
    assert!(compile_selector(format!("{}y=z", "x+".repeat(64)).as_bytes(), &mut buf).is_err());
    Ok(())
}

proptest! {
    #[test]
    fn selector_float_encoding(bits in any::<u64>()){
        use amqp_sql_protocol::amqp10::compile_selector;
        let value=f64::from_bits(bits);
        prop_assume!(value.is_finite());
        let sql=format!("x >= {value:e}");
        let mut buf=[0;255];
        let mut want=b"\xffJMS\x02D\x01xX".to_vec();
        want.extend(bits.to_be_bytes());
        want.push(b'M');
        prop_assert_eq!(compile_selector(sql.as_bytes(),&mut buf)?,want.as_slice());
    }
}

#[test]
fn approximate_literals() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::compile_selector;
    let mut buf = [0; 255];
    let seed = include_bytes!("../../../fuzz/corpus/amqp10/selector-floating");
    assert!(compile_selector(seed, &mut buf)?.ends_with(b"R"));
    for (literal, expected) in [
        (".5", 0.5f64),
        ("-.5E+1", -5.0),
        ("+7.", 7.0),
        ("-0e-500", -0.0),
        ("5e-324", f64::from_bits(1)),
        ("1.7976931348623157e308", f64::MAX),
    ] {
        let program = compile_selector(format!("{literal} < qty").as_bytes(), &mut buf)?;
        assert_eq!(&program[5..6], b"X");
        assert_eq!(&program[6..14], &expected.to_be_bytes());
        assert_eq!(&program[14..], b"D\x03qtyl");
    }
    for bad in [
        ".",
        ".e1",
        "1.e",
        "1e+",
        "2e.5",
        "2e3x",
        "1e-500",
        "-1.e309",
        "1.7976931348623159e308",
        "1.5.0",
        "1e3e3",
    ] {
        assert!(
            compile_selector(format!("qty = {bad}").as_bytes(), &mut buf).is_err(),
            "{bad}"
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn selector_jms_headers(priority in any::<u8>(), seconds in 0i64..=i64::MAX/1000, persistent in any::<bool>()){
        use amqp_sql_protocol::amqp10::compile_selector;
        let mode=if persistent{"PERSISTENT"}else{"NON_PERSISTENT"};
        let time=seconds*1000;
        let expression=format!("JMSPriority >= {priority} AND {time} <= JMSTimestamp AND JMSDeliveryMode = '{mode}' AND JMSMessageID IS NOT NULL AND JMSCorrelationID IS NULL");
        let mut want=b"\xffJMS\x02G\x0bJMSPriority".to_vec();
        want.extend(i64::from(priority).to_be_bytes());
        want.extend(b"G\x0cJMSTimestamp");
        want.extend(time.to_be_bytes());
        want.extend(b"&S\x0fJMSDeliveryMode");
        want.push(u8::try_from(mode.len())?);
        want.extend(mode.as_bytes());
        want.extend(b"&P\x0cJMSMessageID&Z\x10JMSCorrelationID&");
        let mut buf=[0;255];
        prop_assert_eq!(compile_selector(expression.as_bytes(),&mut buf)?,want.as_slice());
    }
}

#[test]
fn jms_header_combinations() -> Result<(), Error> {
    use amqp_sql_protocol::amqp10::compile_selector;
    let mut buf = [0; 255];
    let seed = include_bytes!("../../../fuzz/corpus/amqp10/selector-headers");
    assert!(compile_selector(seed, &mut buf)?.ends_with(b"&"));
    assert_eq!(
        compile_selector(b"JMSMessageID = JMSCorrelationID", &mut buf)?,
        b"\xffJMS\x02D\x0cJMSMessageIDD\x10JMSCorrelationIDq"
    );
    Ok(())
}

proptest! {
    #[test]
    fn dynamic_outcome_frame_budget(name_len in prop_oneof![Just(14usize),Just(15usize),1usize..=255],
            count in any::<u32>(), tag_byte in any::<u8>()) {
        let mut out=[0;640];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,3,b"\xa1\x01x@p\0\0\x02\0"),&Login,&mut sessions,&mut out)?;
        let begin=packet(0x11,3,4,b"@CR\x7fR\x7f");
        c.receive(&begin,&Login,&mut sessions,&mut out)?;
        let attach=|map:&[u8]| {
            let mut fields=vec![0xa1,u8::try_from(name_len).unwrap_or_default()];
            fields.resize(name_len+2,b'D');
            fields.extend_from_slice(b"CB@P\x01@\0S)\xc0\x17\x05@@\xa3\x10connection-close@A");
            fields.extend_from_slice(map);
            fields.extend_from_slice(b"@p");
            fields.extend_from_slice(&count.to_be_bytes());
            packet(0x12,3,10,&fields)
        };
        prop_assert_eq!(c.link(&attach(b"@"),&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.assign_dynamic(1,2)?;
        link.attached(&sessions,Some(91),&mut out)?;
        let mut map=b"\xd1\0\0\x01\x1c\0\0\0\x10".to_vec();
        for i in 0u8..8 {
            let mut tag=vec![0xa0,32,i];
            tag.resize(34,tag_byte);
            map.extend_from_slice(&tag);
            map.push(0x40);
            let mut fields=vec![0x43,0x52,i];
            fields.extend_from_slice(&tag);
            fields.push(0x43);
            let f=transfer(4,&fields,b"\0Su\xa0\x01x")?;
            let a=c.link(&f,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert_eq!(a,Some(Action::Publish{index:0,length:1,properties:2}));
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            link.published(&sessions,Outcome::Accepted,&mut out)?;
            link.arm(10);
        }
        let end=packet(0x17,3,0,b"");
        c.link(&end,&mut sessions,&mut links,&mut pool,&mut out)?;
        c.receive(&end,&Login,&mut sessions,&mut out)?;
        c.receive(&begin,&Login,&mut sessions,&mut out)?;
        let Some(Action::Reply(n))=c.link(&attach(&map),&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing dynamic reattach"));
        };
        let next=size(&out[..n],false,512,0)?;
        let link=links[0].as_ref().ok_or(Error::Sequence)?;
        if name_len<=14 {
            prop_assert_eq!(next,498+name_len);
            prop_assert_eq!(out[next+10],0x13);
            prop_assert_eq!(link.target_id(),91);
            prop_assert!(link.owns_dynamic());
            prop_assert!(link.expired(30_000_000_010));
        } else {
            prop_assert_eq!(out[next+10],0x16);
            prop_assert!(out[..n].ends_with(b"amqp:resource-limit-exceeded"));
            prop_assert!(!link.owns_dynamic());
        }
    }

    #[test]
    fn publisher_recovery(
        handle in any::<u32>(), count in any::<u32>(), mode in 0u8..=2,
        second in any::<bool>(), pressure in any::<bool>(), end in any::<bool>(),
        policy in 0u8..3, map in 0u8..4, conflict in 0u8..4,
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let attach=|resume:bool| {
            let mut fields=b"\xa1\x01Pp".to_vec();
            fields.extend_from_slice(&if resume {handle}else{0}.to_be_bytes());
            let mode=if resume && conflict==1 {(mode+1)%3} else {mode};
            let second=second ^ (resume && conflict==2);
            fields.extend_from_slice(&[0x42,0x50,mode,0x50,u8::from(second),0x40]);
            let mut target=b"\xa1\x0c/queues/work".to_vec();
            if resume && conflict==3 {target[13]=b'x';}
            match policy {
                1=>target.extend_from_slice(b"@\xa3\x10connection-close"),
                2=>target.extend_from_slice(b"@\xa3\x0blink-detach"),
                _=>{}
            }
            fields.extend_from_slice(&[0,0x53,0x29,0xc0,u8::try_from(target.len()+1).unwrap_or_default(),if policy==0{1}else{3}]);
            fields.extend_from_slice(&target);
            fields.extend_from_slice(match if resume {map}else{0} {
                0=>b"@", 1=>b"\xc1\x01\0", 2=>b"\xd1\0\0\0\x04\0\0\0\0",
                _=>b"\xc1\x05\x02\xa0\x01t@",
            });
            fields.extend_from_slice(b"@p");
            fields.extend_from_slice(&if resume {count}else{0}.to_be_bytes());
            packet(0x12,3,10,&fields)
        };
        prop_assert_eq!(c.link(&attach(false),&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(0)));
        links[0].as_mut().ok_or(Error::Sequence)?.attached(&sessions,Some(91),&mut out)?;
        let result=c.link(&packet(0x16,3,2,b"CB"),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(result,Some(Action::Reply(20)));
        if policy==2 {
            prop_assert_eq!(out[19],0x41);
            prop_assert!(links[0].is_none());
            return Ok(());
        }
        prop_assert_eq!(out[19],0x42);
        links[0].as_mut().ok_or(Error::Sequence)?.arm(10);
        if end {
            let close=packet(0x17,3,0,b"");
            c.link(&close,&mut sessions,&mut links,&mut pool,&mut out)?;
            c.receive(&close,&Login,&mut sessions,&mut out)?;
            if policy==0 {
                prop_assert!(links[0].is_none());
                return Ok(());
            }
            c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        }
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.suspended());
        link.arm(20);
        prop_assert!(!link.expired(30_000_000_009));
        prop_assert!(link.expired(30_000_000_010));
        prop_assert_eq!(link.pressure(&sessions,pressure,20,&mut out)?,0);
        let Some(Action::Reply(n))=c.link(&attach(true),&mut sessions,&mut links,&mut pool,&mut out)? else {
            return Err(TestCaseError::fail("missing publisher reattach"));
        };
        let next=size(&out[..n],false,512,0)?;
        prop_assert_eq!(&out[18..22],&handle.to_be_bytes());
        if conflict!=0 || (map==3 && !second) {
            prop_assert_eq!(out[next+10],0x16);
            prop_assert!(out[..n].ends_with(b"amqp:precondition-failed"));
        } else {
            prop_assert_eq!(out[next+10],0x13);
            prop_assert_eq!(&out[n-6..n-2],&count.to_be_bytes());
            prop_assert_eq!(out[n-1],if pressure {0} else {8});
            let link=links[0].as_ref().ok_or(Error::Sequence)?;
            prop_assert!(!link.suspended());
            prop_assert_eq!(link.target_id(),91);
            prop_assert!(!link.expired(30_000_000_010));
        }
    }

    #[test]
    fn receiver_end_expiry(explicit in any::<bool>(), detach in any::<bool>(), presettled in any::<bool>(),
            remote in 0u16..4, timestamp in 0u64..=u64::MAX-30_000_000_000, error in any::<bool>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut fields=b"\xa1\x01RCA".to_vec();
        fields.extend_from_slice(if presettled {b"P\x01".as_slice()}else{b"@"});
        fields.extend_from_slice(b"@\0S(\xc0\x22\x03\xa1\x0c/queues/work@\xa3\x10connection-close");
        let mut c=receiver_at(&packet(0x12,0,6,&fields),&mut out,&mut sessions,&mut links,&mut pool)?;
        prop_assert!(out.windows(18).any(|s|s==b"\xa3\x10connection-close"));
        if detach {
            c.link(&packet(0x16,0,1,b"C"),&mut sessions,&mut links,&mut pool,&mut out)?;
            links[0].as_mut().ok_or(Error::Sequence)?.arm(timestamp);
        }
        let end=if error {packet(0x17,0,1,b"\0S\x1d\xc0\x04\x01\xa3\x01x")}else{packet(0x17,0,u8::from(explicit),if explicit{b"@"}else{b""})};
        prop_assert!(c.link(&end,&mut sessions,&mut links,&mut pool,&mut out)?.is_none());
        c.receive(&end,&Login,&mut sessions,&mut out)?;
        if error {
            prop_assert!(links[0].is_none());
            return Ok(());
        }
        let retained=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(retained.suspended());
        prop_assert_eq!(retained.channel(),u16::MAX);
        retained.arm(timestamp);
        prop_assert!(!retained.expired(timestamp+29_999_999_999));
        prop_assert!(retained.expired(timestamp+30_000_000_000));
        c.receive(&packet(0x11,remote,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let reply=c.link(&packet(0x12,remote,6,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        let Some(Action::Reply(n))=reply else {return Err(TestCaseError::fail("missing reattach"));};
        prop_assert_eq!(size(&out[..n],false,512,0)?,n);
        let link=links[0].as_ref().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.channel(),0);
        prop_assert!(!link.writable(&sessions));
        prop_assert!(!link.expired(u64::MAX));
    }
}

proptest! {
    #[test]
    fn transactional_outcome_window(count in 1u8..=8, retained in any::<u8>(), abort in any::<bool>(),
        start in any::<u32>(), txn in any::<u64>(), command in 0usize..32) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let fields=b"\xa1\x01pCB@P\x01@\0S)\xc0\x18\x03\xa1\x0c/queues/workR\x02\xa3\x05never@@C";
        let action=c.link(&packet(0x12,3,10,fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Lookup(0)));
        links[0].as_mut().ok_or(Error::Sequence)?.recover_target(&sessions,1,&[],512,None,&mut out)?;
        for i in 0..count{
            let mut fields=vec![0x43,0x70];
            fields.extend_from_slice(&start.wrapping_add(u32::from(i)).to_be_bytes());
            fields.extend_from_slice(&[0xa0,1,i]);
            fields.extend_from_slice(b"CBB@\0S4\xc0\x0b\x01\xa0\x08");
            fields.extend_from_slice(&txn.to_be_bytes());
            let frame=transfer(8,&fields,b"\0Su\xa0\x01x")?;
            let action=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?;
            let published=matches!(action,Some(Action::Publish{..}));
            prop_assert!(published);
            let link=links[0].as_mut().ok_or(Error::Sequence)?;
            link.discard(&mut pool);
            prop_assert_eq!(link.needs_outcome_command(),i==0);
            if i==0 {link.reserve_outcomes(command)?;}
            prop_assert!(link.reserve_outcomes(command).is_err());
            link.published(&sessions,Outcome::Accepted,&mut out)?;
            prop_assert!(link.checkpoint_due());
            link.checkpointed();
        }
        let mut released=Vec::new();
        let mut accepted=Vec::new();
        for i in 0..count{
            if retained&(1<<i)==0 {
                let mut fields=vec![0x42,0x70];
                fields.extend_from_slice(&start.wrapping_add(u32::from(i)).to_be_bytes());
                fields.extend_from_slice(b"@A");
                c.link(&packet(0x15,3,4,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
                links[0].as_mut().ok_or(Error::Sequence)?.checkpointed();
            }else{
                released.extend_from_slice(&[1,i,0x26]);
                accepted.extend_from_slice(&[1,i,0x24]);
            }
        }
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.outcome_command(),Some(command));
        let n=link.outcome_snapshot(false,&mut out)?;
        prop_assert_eq!(&out[..n],&released);
        let n=link.committed_outcomes(&mut out)?;
        prop_assert_eq!(&out[..n],&accepted);
        link.resolve_publications(abort);
        prop_assert_eq!(link.outcome_command(),None);
        prop_assert!(link.committed_outcomes(&mut out).is_err());
        let n=link.outcome_snapshot(false,&mut out)?;
        prop_assert_eq!(&out[..n],if abort {&released}else{&accepted});
    }

    #[test]
    fn durable_outcome_recovery(
        count in 1u8..=8, length in 0usize..=31, keep in any::<u8>(), accepted in any::<u8>(),
        damage in 0u8..6, start in any::<u32>()
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let mut fields=b"\xa1\x01pCB@P\x01@\0S)\xc0\x18\x03\xa1\x0c/queues/workR\x02\xa3\x05never".to_vec();
        let mut stored=Vec::new();
        let mut expected=Vec::new();
        let mut map=Vec::new();
        let tag=|i|{
            let mut t=vec![u8::try_from(length+1).unwrap_or_default()];
            t.extend_from_slice(&[0;31][..length]);
            t.push(i);
            t
        };
        let state=|i:u8| if accepted & (1<<i)!=0 {0x24}else{0x26};
        for i in 0..count {
            stored.extend_from_slice(&tag(i));
            stored.push(state(i));
        }
        let mut elements=0u32;
        for i in (0..count).rev().filter(|i|keep & (1<<i)!=0){
            elements+=2;
            map.push(0xa0);
            map.extend_from_slice(&tag(i));
            if damage==5 {
                map.extend_from_slice(b"\0S4\xc0\x0f\x02\xa0\x08abcdefgh\0S$E");
            }else{map.push(0x40);}
            expected.extend_from_slice(&tag(i));
            expected.push(state(i));
        }
        fields.push(0xd1);
        fields.extend_from_slice(&u32::try_from(map.len()+4)?.to_be_bytes());
        fields.extend_from_slice(&elements.to_be_bytes());
        fields.extend_from_slice(&map);
        fields.extend_from_slice(b"@C");
        let action=c.link(&packet(0x12,3,10,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Lookup(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.durable_outcomes());
        prop_assert_eq!(link.attached(&sessions,Some(1),&mut out),Err(Error::Sequence));
        match damage {
            1=>{stored.pop();},
            2=>stored[0]=33,
            3=>{stored.extend_from_slice(&tag(0));stored.push(0x24);},
            4=>stored[length+2]=0x34,
            _=>{}
        }
        let result=link.recover_target(&sessions,1,&stored,512,None,&mut out);
        if (1..=4).contains(&damage){
            prop_assert_eq!(result,Err(Error::Encoding));
            return Ok(());
        }
        let n=result?;
        prop_assert_eq!(link.recover_target(&sessions,1,&[],512,None,&mut out),Err(Error::Sequence));
        let next=size(&out[..n],false,512,0)?;
        prop_assert_eq!(out[next+10],0x13);
        prop_assert_eq!(link.checkpoint_due(),expected.len()!=stored.len());
        let mut records=[0;272];
        let size=link.outcome_snapshot(false,&mut records)?;
        prop_assert_eq!(&records[..size],&expected);
        if size!=0 {prop_assert!(link.outcome_snapshot(false,&mut records[..size-1]).is_err());}
        link.checkpointed();
        link.arm(1);
        prop_assert_eq!(link.expired(30_000_000_001),size!=0);
        for (seq,i) in (0..count).rev().filter(|i|keep & (1<<i)!=0).enumerate() {
            let mut fields=vec![0x43,0x70];
            fields.extend_from_slice(&start.wrapping_add(u32::try_from(seq)?).to_be_bytes());
            fields.push(0xa0);
            fields.extend_from_slice(&tag(i));
            fields.extend_from_slice(b"C@@@@A");
            let replay=transfer(9,&fields,b"ignored")?;
            let action=c.link(&replay,&mut sessions,&mut links,&mut pool,&mut out)?;
            prop_assert!(matches!(action,Some(Action::Reply(_))));
            prop_assert_eq!(out[10],0x15);
            prop_assert_eq!(out[24],state(i));
            prop_assert!(!pool.occupied);
        }
    }

    #[test]
    fn durable_target_configuration(
        target in 0u8..4, mode in 0u8..=2, rcv in 0u8..=1, map in 0u8..4,
        closed in any::<bool>(), name in "[a-z]{0,255}", handle in any::<u32>(),
        count in any::<u32>(), result in prop_oneof![Just(1i64),Just(0),Just(-403),Just(-405),Just(-406),Just(-506)],
    ) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let mut fields=vec![0xa1,u8::try_from(name.len())?];
        fields.extend_from_slice(name.as_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&handle.to_be_bytes());
        fields.extend_from_slice(&[0x42,0x50,mode,0x50,rcv,0x40]);
        let address:&[u8]=match target {
            0=>b"/queues/work",1=>b"/exchanges/e",2=>b"/exchanges/e/",_=>b"/exchanges/e/a%2Fb",
        };
        let len=u8::try_from(address.len())?;
        fields.extend_from_slice(&[0,0x53,0x29,0xc0,len+12,3,0xa1,len]);
        fields.extend_from_slice(address);
        fields.extend_from_slice(b"R\x01\xa3\x05never");
        fields.extend_from_slice(match map {
            0=>b"@", 1=>b"\xc1\x01\0", 2=>b"\xd1\0\0\0\x04\0\0\0\0", _=>b"\xc1\x05\x02\xa0\x01t@",
        });
        fields.extend_from_slice(b"@p");
        fields.extend_from_slice(&count.to_be_bytes());
        let action=c.link(&packet(0x12,3,10,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        if name.is_empty() || map==3 {
            prop_assert!(matches!(action,Some(Action::Reply(_))));
            return Ok(());
        }
        prop_assert_eq!(action,Some(Action::Lookup(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.durable_target());
        let mut expected=vec![1,mode,rcv];
        if target>0 {expected.push(u8::from(target!=1));}
        if target==3 {expected.extend_from_slice(b"a/b");}
        let mut settings=[0;259];
        prop_assert_eq!(link.target_settings(&mut settings)?,&expected[..]);
        prop_assert_eq!(link.target_settings(&mut settings[..expected.len()-1]),Err(Error::Capacity));
        prop_assert_eq!(link.link_name(),name.as_bytes());
        let n=link.attached(&sessions,Some(result),&mut out)?;
        let next=size(&out[..n],false,512,0)?;
        prop_assert_eq!(link.owns_target(),result>0);
        if result>0 {
            prop_assert_eq!(out[next+10],0x13);
            prop_assert!(out[..next].windows(9).any(|s|s==b"R\x01\xa3\x05never"));
            prop_assert_eq!(&out[n-6..n-2],&count.to_be_bytes());
        } else {
            prop_assert_eq!(out[next+10],0x16);
            prop_assert!(!out[..next].windows(9).any(|s|s==b"R\x01\xa3\x05never"));
        }
        let mut detach=vec![0x70];
        detach.extend_from_slice(&handle.to_be_bytes());
        detach.push(if closed {0x41}else{0x42});
        let action=c.link(&packet(0x16,3,2,&detach),&mut sessions,&mut links,&mut pool,&mut out)?;
        let forget=matches!(action,Some(Action::Forget{index:0,..}));
        prop_assert_eq!(forget,closed && result>0);
        prop_assert_eq!(links[0].is_none(),closed || result<=0);
    }

    #[test]
    fn stream_transactional_transfer(id in any::<u64>(), offset in 0i64..i64::MAX,
            limit in 56usize..=512, size in 0usize..=600) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let fields=b"\xa1\x01RCA@@\0S(\xc0\x18\x03\xa1\x0c/queues/workR\x02\xa3\x05never@@";
        let _c=receiver_at(&packet(0x12,0,8,fields),&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        link.acquire(id,false,&sessions,&mut out)?;
        link.delivery_metadata(None,None,Some(offset))?;
        let body=vec![42;size];
        let msg=Message{properties:&[0,0],body:&body};
        prop_assert!(link.send(&mut sessions,&msg,false,&mut out[..55]).is_err());
        prop_assert_eq!(link.starting_claim(),Some(0));
        let (n,done)=link.send(&mut sessions,&msg,false,&mut out[..limit])?;
        prop_assert!(n<=limit);
        prop_assert_eq!(&out[26..34],&offset.to_be_bytes());
        prop_assert_eq!(&out[37..46],b"@\0S4\xc0\x0b\x01\xa0\x08");
        prop_assert_eq!(&out[46..54],&id.to_be_bytes());
        prop_assert_eq!(out[54],0x42);
        link.clear_acquisition();
        let (_,discard)=link.rollback_acquisition(0,false,&mut sessions,&mut out)?;
        prop_assert_eq!(discard,!done);
        prop_assert_eq!(link.matching(0,u32::MAX).count(),0);
    }

    #[test]
    fn durable_stream_recovery(count in 1u8..=8, first in 0i64..i64::MAX-8,
        accepted in any::<bool>(), observed in any::<bool>(), bad in 0u8..4, work in any::<bool>()) {
        let first=first.max(i64::from(work));
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut fields=b"\xa1\x01RCA@@\0S(\xc0\x18\x03\xa1\x0c/queues/workR\x02\xa3\x05never@".to_vec();
        let mut map=Vec::new();
        let mut row=Vec::new();
        for i in 0..count {
            row.extend_from_slice(&(first+i64::from(i)).to_be_bytes());
            if observed {
                map.extend_from_slice(&[0xa0,8]);
                map.extend_from_slice(&(first+i64::from(count-1-i)).to_be_bytes());
                if accepted {map.extend_from_slice(b"\0S$E");}else{map.push(0x40);}
            }
        }
        fields.extend_from_slice(&[0xc1,u8::try_from(map.len()+1)?,if observed {2*count}else{0}]);
        fields.extend_from_slice(&map);
        let _c=receiver_at(&packet(0x12,0,8,&fields),&mut out,&mut sessions,&mut links,&mut pool)?;
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.stream_recovery());
        prop_assert_eq!(link.source_config(&mut [0;336])?[0],2);
        let mut corrupt=row.clone();
        match bad {
            0=>corrupt.push(1),
            1=>corrupt.extend_from_slice(&first.to_be_bytes()),
            2=>corrupt.extend_from_slice(&(-1i64).to_be_bytes()),
            _=>corrupt.resize(72,0)
        }
        prop_assert!(link.restore_window(&corrupt,work).is_err());
        if work {
            prop_assert!(link.restore_window(&[0;8],true).is_err());
        }
        let claims=link.restore_window(&row,work)?;
        prop_assert_eq!(link.work_window(),work);
        if work {
            prop_assert!(link.delivery_metadata(None,None,Some(0)).is_err());
            prop_assert!(link.delivery_metadata(None,None,None).is_err());
        }
        prop_assert_eq!(claims[0],Some(first));
        prop_assert_eq!(claims.iter().flatten().count(),usize::from(count));
        prop_assert_eq!(link.matching(0,u32::MAX).count(),0);
        let n=link.subscribed(None,&mut out)?;
        prop_assert!(out[..n].windows(3).any(|w|w==[0xc1,1+11*count,2*count]));
        if accepted && observed {
            prop_assert_eq!(link.resume_claim(),Some((0,false,false,false)));
            let n=link.resume_committed(&mut sessions,0,&mut out)?;
            prop_assert!(out[..n].ends_with(b"CAB@\0S$EA"));
        }else{
            let msg=Message{properties:&[0,0],body:b"body"};
            link.delivery_metadata(None,None,Some(first+1))?;
            prop_assert!(link.send(&mut sessions,&msg,false,&mut out).is_err());
            link.delivery_metadata(None,None,Some(first))?;
            let (n,done)=link.send(&mut sessions,&msg,false,&mut out)?;
            prop_assert!(done && out[..n].ends_with(b"body"));
            prop_assert_eq!(out[..n].windows(15).any(|w|w==b"x-stream-offset"),!work);
            prop_assert_eq!(out[39],if observed {0x41}else{0x42});
        }
        prop_assert_eq!(&out[26..34],&first.to_be_bytes());
    }

    #[test]
    fn durable_receiver_configuration(mode in 0u8..=2,rcv in 0u8..=1, map in 0u8..3,
            closed in any::<bool>(), name in "[a-z]{1,128}") {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const{None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let mut fields=vec![0xa1,u8::try_from(name.len())?];
        fields.extend_from_slice(name.as_bytes());
        fields.extend_from_slice(&[0x43,0x41,0x50,mode,0x50,rcv]);
        fields.extend_from_slice(b"\0S(\xc0\x18\x03\xa1\x0c/queues/workR\x01\xa3\x05never@");
        fields.extend_from_slice(match map {0=>b"@".as_slice(),1=>b"\xc1\x01\0",_=>b"\xd1\0\0\0\x04\0\0\0\0"});
        let c=receiver_at(&packet(0x12,0,8,&fields),&mut out,&mut sessions,&mut links,&mut pool)?;
        prop_assert_eq!(c.container_id(),b"x");
        let link=links[0].as_ref().ok_or(Error::Sequence)?;
        prop_assert!(link.durable_source());
        prop_assert_eq!(link.link_name(),name.as_bytes());
        let mut config=[0;336];
        let key=link.source_config(&mut config)?;
        prop_assert_eq!(key.len(),17);
        prop_assert_eq!(&key[..5],&[1,mode,rcv,0,0]);
        prop_assert!(matches!(link.source_config(&mut [0;16]),Err(Error::Capacity)));
        let action=c.link(&packet(0x16,0,2,if closed{b"CA"}else{b"CB"}),&mut sessions,&mut links,&mut pool,&mut out)?;
        let deleted=matches!(action,Some(Action::Forget{index:0,..}));
        prop_assert_eq!(deleted,closed);
        prop_assert_eq!(links[0].is_none(),closed);
    }
}

proptest! {
    #[test]
    fn early_terminal_outcome(id in any::<u32>(), outcome in 0x24u8..=0x27, settled in any::<bool>(),
                              first_len in 512usize..=900, span in 0..=i32::MAX as u32) {
        let mut out=[0;1024];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        sessions[0].next_send_id=id;
        sessions[0].incoming_window=2;
        let msg=Message{properties:&[0,0],body:&[1;1200]};
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.starting_claim(),Some(0));
        prop_assert_eq!(link.send(&mut sessions,&msg,false,&mut out[..first_len])?,(first_len,false));
        prop_assert_eq!(link.matching(id,id).count(),1);
        prop_assert_eq!(link.starting_claim(),None);
        let mut fields=b"Ap".to_vec();
        fields.extend_from_slice(&id.wrapping_sub(span).to_be_bytes());
        fields.push(0x70);
        fields.extend_from_slice(&id.to_be_bytes());
        fields.extend_from_slice(&[if settled{0x41}else{0x42},0,0x53,outcome,0x45]);
        let frame=packet(0x15,0,5,&fields);
        let action=c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?.ok_or(Error::Sequence)?;
        let result=Link::committed(&mut links,action,&mut out)?;
        prop_assert_eq!(result==Action::Reply(0),settled);
        prop_assert_eq!(sessions[0].incoming_window,1);
        prop_assert_eq!(c.link(&frame,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Reply(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert_eq!(link.starting_claim(),None);
        prop_assert_eq!(link.matching(id,id).count(),0);
        prop_assert!(link.send(&mut sessions,&msg,false,&mut out)?.1);
        prop_assert_eq!(sessions[0].incoming_window,0);
        prop_assert_eq!(sessions[0].next_send_id,id.wrapping_add(1));
        prop_assert_eq!(link.matching(id,id).count(),0);
        prop_assert_eq!(link.starting_claim(),Some(0));
    }
}

proptest! {
    #[test]
    fn acquisition_flow_and_rollback(id in any::<u64>(),wide in any::<bool>(),echo in any::<bool>(),
            window in 1u8..=3, partial in any::<bool>(),settled in any::<bool>()){
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut links=[const {None};1];
        let mut pool=payloads::Pool::<4096>::new();
        let c=ready_receiver(&mut out,&mut sessions,&mut links,&mut pool)?;
        let mut fields=vec![0x43,0x52,window,0x43,0x52,127,0x43,0x43,0x52,2,0x40,0x42,if echo{0x41}else{0x42}];
        let mut properties=b"\xa3\x06txn-id\xa0\x08".to_vec();
        properties.extend_from_slice(&id.to_be_bytes());
        if wide{
            fields.extend_from_slice(b"\xd1\0\0\0\x16\0\0\0\x02");
        }else{
            fields.extend_from_slice(b"\xc1\x13\x02");
        }
        fields.extend_from_slice(&properties);
        let action=c.link(&packet(0x13,0,11,&fields),&mut sessions,&mut links,&mut pool,&mut out)?;
        prop_assert_eq!(action,Some(Action::Acquire{index:0,id,echo}));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        let n=link.acquire(id,echo,&sessions,&mut out)?;
        prop_assert_eq!(n>0,echo);
        if echo{prop_assert!(out[..n].ends_with(&properties));}
        let n=link.activity(&sessions,Some(false),&mut out)?;
        prop_assert!(out[..n].windows(properties.len()).any(|p|p==properties));
        prop_assert!(out[..n].ends_with(b"rabbitmq:active\x42"));
        let msg=Message{properties:&[0,0],body:if partial{&[2;600]}else{b"held"}};
        let (n,done)=link.send(&mut sessions,&msg,false,&mut out)?;
        prop_assert_eq!(done,!partial);
        prop_assert_eq!(size(&out[..n],false,512,0)?,n);
        prop_assert_eq!(&out[33..42],b"@\0S4\xc0\x0b\x01\xa0\x08");
        prop_assert_eq!(&out[42..50],&id.to_be_bytes());
        link.clear_acquisition();
        let (len,discard)=link.rollback_acquisition(0,settled,&mut sessions,&mut out)?;
        prop_assert_eq!(discard,partial);
        if partial && window==1{
            prop_assert_eq!(out[10],0x16);
            prop_assert!(!link.subscribed_link());
        }else{
            prop_assert_eq!(link.matching(0,0).count(),0);
            if partial{
                prop_assert_eq!((out[10],out[13],out[len-1]),(0x14,10,0x41));
                prop_assert_eq!(sessions[0].incoming_window,u32::from(window)-2);
            }else if settled{
                prop_assert_eq!(len,0);
            }else{
                prop_assert!(out[..len].ends_with(b"\0S&E"));
            }
        }
    }
}

#[test]
fn acquisition_property_scope() -> Result<(), Error> {
    let mut out = [0; 512];
    let mut sessions = [Session::default(); 4];
    let mut links = [const { None }; 1];
    let mut pool = payloads::Pool::<4096>::new();
    let c = ready_receiver(&mut out, &mut sessions, &mut links, &mut pool)?;
    let mut fields =
        b"CR\x01CR\x7fCCR\x01@@@\xc1\x15\x04\xa3\x06txn-id\xa0\x00\xa3\x06txn-id\xa0\x00".to_vec();
    assert_eq!(
        c.link(
            &packet(0x13, 0, 11, &fields),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out
        ),
        Err(Error::Encoding)
    );
    fields.truncate(13);
    fields.extend_from_slice(b"\xc1\x11\x02\xa3\x01x\xc1\x0b\x02\xa3\x06txn-id\xa0\x00");
    assert_eq!(
        c.link(
            &packet(0x13, 0, 11, &fields),
            &mut sessions,
            &mut links,
            &mut pool,
            &mut out
        )?,
        Some(Action::Reply(0))
    );
    Ok(())
}

proptest! {
    #[test]
    fn relay_failure_keeps_binary_tag(tag in prop::collection::vec(any::<u8>(),0..=32), settled in any::<bool>(), second in any::<bool>()) {
        let mut out=[0;512];
        let mut sessions=[Session::default();4];
        let mut pool=payloads::Pool::<4096>::new();
        let mut links=[None];
        let mut c=authenticated(&mut out)?;
        c.receive(&packet(0x10,0,1,b"\xa1\x01x"),&Login,&mut sessions,&mut out)?;
        c.receive(&packet(0x11,3,4,b"@CR\x7fR\x7f"),&Login,&mut sessions,&mut out)?;
        let mut fields=b"\xa1\x01LCB@P".to_vec();
        fields.push(u8::from(second));
        fields.extend_from_slice(b"@\0S)E@@C");
        let attach=packet(0x12,3,10,&fields);
        prop_assert_eq!(c.link(&attach,&mut sessions,&mut links,&mut pool,&mut out)?,Some(Action::Lookup(0)));
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.relay());
        link.attached(&sessions,Some(1),&mut out)?;
        let mut f=vec![0x43,0x43,0xa0,u8::try_from(tag.len())?];
        f.extend_from_slice(&tag);
        f.extend_from_slice(&[0x43,if settled{0x41}else{0x42}]);
        let action=c.link(&transfer(5,&f,b"\0Su\xa0\x01x")?,&mut sessions,&mut links,&mut pool,&mut out)?;
        let publish=matches!(action,Some(Action::Publish{..}));
        prop_assert!(publish);
        let link=links[0].as_mut().ok_or(Error::Sequence)?;
        prop_assert!(link.node().is_empty());
        prop_assert!(link.resolve_relay(1).is_err());
        link.discard(&mut pool);
        prop_assert!(!pool.occupied);
        let n=link.deny_transfer(&sessions,&mut out)?;
        let first=size(&out[..n],false,512,3)?;
        let frame=if settled{
            prop_assert_eq!(out[10],0x13);
            prop_assert_eq!(size(&out[first..n],false,512,3)?,n-first);
            &out[first..n]
        }else{&out[..first]};
        prop_assert!(frame.windows(18).any(|s|s==b"amqp:invalid-field"));
        if settled {
            prop_assert_eq!(frame[10],0x16);
            let mut info=b"\xa3\x0cdelivery-tag\xa0".to_vec();
            info.push(u8::try_from(tag.len())?);
            info.extend_from_slice(&tag);
            prop_assert!(frame.ends_with(&info));
        }else{
            prop_assert_eq!(frame[10],0x15);
            let flag=if second{0x42}else{0x41};
            prop_assert!(frame.windows(4).any(|s|s==[flag,0,0x53,0x25]));
        }
    }
}
