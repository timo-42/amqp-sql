//! I1, I2, I4, V7 and B4. Test data may allocate.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::amqp091::{Content, Error, Frame, Kind, Message, PRE_TUNE_MAX};
use proptest::prelude::*;

fn header(len: u64) -> [u8; 14] {
    let mut bytes = [0; 14];
    bytes[1] = 60;
    bytes[4..12].copy_from_slice(&len.to_be_bytes());
    bytes
}

proptest! {
    #[test]
    fn channel_error(channel in 1..=u16::MAX, code in prop_oneof![Just(404u16), Just(406), any::<u16>()],
                     failed in any::<[u8;4]>()) {
        use amqp_sql_protocol::amqp091::queue;
        let mut out = [0; 38];
        let n = queue::close(channel, code, failed, &mut out)?;
        let (frame, tail) = Frame::decode(&out[..n], PRE_TUNE_MAX)?.ok_or(Error::InvalidLength)?;
        prop_assert!(tail.is_empty());
        prop_assert_eq!((frame.channel, frame.kind), (channel, Kind::Method));
        prop_assert_eq!(&frame.payload[..4], &[0,20,0,40]);
        prop_assert_eq!(&frame.payload[4..6], &code.to_be_bytes());
        let end = 7 + usize::from(frame.payload[6]);
        prop_assert_eq!(&frame.payload[end..], &failed);
        match code {
            404 => prop_assert_eq!(&frame.payload[7..end], b"NOT_FOUND"),
            406 => prop_assert_eq!(&frame.payload[7..end], b"PRECONDITION_FAILED"),
            _ => prop_assert!(frame.payload[7..end].is_ascii()),
        }
        prop_assert_eq!(queue::close(channel, code, failed, &mut out[..n-1]), Err(Error::OutputFull));
    }

    #[test]
    fn v7_frame_roundtrip(channel in 1..=u16::MAX, bytes in prop::collection::vec(any::<u8>(),14..=4088), tag in 0..4usize, cut in any::<usize>()) {
        let kind=[Kind::Method,Kind::Header,Kind::Body,Kind::Heartbeat][tag];
        let frame=if kind==Kind::Heartbeat { Frame {kind,channel:0,payload:&[]}} else { Frame{kind,channel,payload:&bytes}};
        let mut out=[0x55;4097];
        let len=frame.encode(&mut out,PRE_TUNE_MAX)?;
        prop_assert_eq!(Frame::decode(&out[..cut%len],PRE_TUNE_MAX),Ok(None));
        prop_assert_eq!(Frame::decode(&out,PRE_TUNE_MAX),Ok(Some((frame,&out[len..]))));
        prop_assert_eq!(out[len],0x55);
        let mut short=vec![42;len-1];
        prop_assert_eq!(frame.encode(&mut short,PRE_TUNE_MAX),Err(Error::OutputFull));
        prop_assert!(short.iter().all(|b|*b==42));
        out[len-1]=0;
        prop_assert_eq!(Frame::decode(&out,PRE_TUNE_MAX),Err(Error::InvalidEnd));
    }

    #[test]
    fn b4_content_sequence(expected in 0..64usize, steps in prop::collection::vec((0..4u8,0..16usize),1..80)) {
        let mut slot=[0;66];
        let mut content=Content::new(1,&mut slot)?;
        let mut model=None::<Vec<u8>>;
        let h=header(expected as u64);
        for (op,n) in steps {
            let bytes=[op;16];
            let frame=match op {
                0=>Frame{kind:Kind::Header,channel:1,payload:&h},
                1=>Frame{kind:Kind::Body,channel:2,payload:&bytes[..n]},
                _=>Frame{kind:Kind::Body,channel:1,payload:&bytes[..n]},
            };
            let valid=match (&mut model,op) {
                (None,0)=>{model=Some(Vec::new());true}
                (Some(body),2|3) if n>0 && body.len()+n<=expected=>{body.extend_from_slice(frame.payload);true}
                _=>false,
            };
            let result=content.push(frame);
            prop_assert_eq!(result.is_ok(),valid);
            let complete=model.as_deref().filter(|b| b.len()==expected);
            if valid {prop_assert_eq!(result,Ok(complete.is_some()));}
            prop_assert_eq!(content.message(),complete.map(|body|Message{properties:&[0,0],body}));
        }
    }
}

#[test]
fn i2_i4_reject_before_payload() {
    for len in [4089_u32, u32::MAX] {
        let [a, b, c, d] = len.to_be_bytes();
        assert_eq!(
            Frame::decode(&[3, 0, 1, a, b, c, d], PRE_TUNE_MAX),
            Err(Error::FrameTooLarge)
        );
    }
    assert_eq!(
        Frame::decode(&[8, 0, 1, 0, 0, 0, 0], 4096),
        Err(Error::InvalidChannel)
    );
    assert_eq!(
        Frame::decode(&[8, 0, 0, 0, 0, 0, 1], 4096),
        Err(Error::InvalidLength)
    );
    assert_eq!(
        Frame::decode(&[1, 0, 0, 0, 0, 0, 3], 4096),
        Err(Error::InvalidLength)
    );
    assert_eq!(
        Frame::decode(&[4, 0, 1, 0, 0, 0, 0], 4096),
        Err(Error::UnknownType)
    );
}

#[test]
fn b4_one_slot_per_publish() -> Result<(), Error> {
    let mut a = [0; 5];
    let mut b = [0; 2];
    let mut first = Content::new(1, &mut a)?;
    let mut second = Content::new(2, &mut b)?;
    for len in [4, u64::MAX] {
        assert_eq!(
            first.push(Frame {
                kind: Kind::Header,
                channel: 1,
                payload: &header(len)
            }),
            Err(Error::MessageTooLarge)
        );
    }
    assert!(!first.push(Frame {
        kind: Kind::Header,
        channel: 1,
        payload: &header(3)
    })?);
    assert!(!first.push(Frame {
        kind: Kind::Body,
        channel: 1,
        payload: b"ab"
    })?);
    assert!(second.push(Frame {
        kind: Kind::Header,
        channel: 2,
        payload: &header(0)
    })?);
    assert!(first.push(Frame {
        kind: Kind::Body,
        channel: 1,
        payload: b"c"
    })?);
    assert_eq!(first.message().map(|m| m.body), Some(b"abc".as_slice()));
    assert_eq!(second.message().map(|m| m.body), Some(b"".as_slice()));
    Ok(())
}
