#![no_main]
use amqp_sql_protocol::amqp091::{
    Frame,
    delivery::{Request, decode, empty, get_ok},
};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let mut out = [0; 544];
    match decode(input) {
        Ok(Request::Get { queue, auto }) => {
            assert!(core::str::from_utf8(queue).is_ok() && !queue.contains(&0));
            let n = get_ok(1, u64::MAX, auto, queue, queue, u32::MAX, &mut out).unwrap();
            let (f, tail) = Frame::decode(&out[..n], 4096).unwrap().unwrap();
            assert!(tail.is_empty());
            assert_eq!(&f.payload[14..14 + queue.len()], queue);
            assert!(get_ok(1, 1, false, queue, queue, 0, &mut out[..n - 1]).is_err());
        }
        Ok(Request::Settle { tag, multiple, .. }) => {
            assert!(input.len() == 13 || matches!(input, [0, 60, 0, 100 | 110, 1]));
            assert!(tag != 0 || multiple);
        }
        Err(_) => {}
    }
    let _ = empty(1, &mut out[..input.len().min(544)]);
    let _ = get_ok(1, 1, true, input, &[], 0, &mut out);
});
