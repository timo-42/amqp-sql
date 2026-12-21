#![no_main]
use amqp_sql_protocol::amqp091::{Content, Frame, PRE_TUNE_MAX};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| {
    let mut slot = [0; 4096];
    let mut out = [0; 4096];
    let mut content = Content::new(1, &mut slot).unwrap();
    if let Some((&[high, low, a, b, c, d], _)) = input.split_first_chunk::<6>() {
        let n = amqp_sql_protocol::amqp091::queue::close(
            1,
            u16::from_be_bytes([high, low]),
            [a, b, c, d],
            &mut out,
        )
        .unwrap();
        let (frame, []) = Frame::decode(&out[..n], PRE_TUNE_MAX).unwrap().unwrap() else {
            panic!("trailing bytes");
        };
        assert_eq!(
            &frame.payload[7 + usize::from(frame.payload[6])..],
            &[a, b, c, d]
        );
    }
    let mut rest = input;
    for _ in 0..64 {
        let Ok(Some((frame, tail))) = Frame::decode(rest, PRE_TUNE_MAX) else {
            break;
        };
        let n = frame.encode(&mut out, PRE_TUNE_MAX).unwrap();
        assert_eq!(&out[..n], &rest[..n]);
        if let Ok(done) = content.push(frame) {
            assert_eq!(done, content.message().is_some());
        }
        rest = tail;
    }
});
