#![no_main]
use amqp_sql_protocol::amqp10::management::{self, Operation};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    let mut scratch = [0; 4096];
    let mut out = [0; 4096];
    if let Ok(request) = management::decode(input, &mut scratch) {
        let status = match request.operation {
            Operation::Declare(d) => {
                assert!(!d.name.is_empty() && !d.no_wait);
                if d.quorum {
                    assert!(d.durable && !d.exclusive && !d.auto_delete);
                }
                200
            }
            Operation::Clear(c) => {
                assert!(!c.name.is_empty() && !c.no_wait());
                200
            }
            Operation::Topology(r) | Operation::Bindings(r) => {
                assert!(!r.exchange.is_empty() && !r.no_wait);
                200
            }
            Operation::Error(code) => code,
        };
        let n = request.response(status, u32::MAX, 0, 0, &mut out).unwrap();
        assert_eq!(&out[..3], b"\0Ss");
        assert!(
            request
                .response(status, 0, 0, 0, &mut out[..n - 1])
                .is_err()
        );
    }
    let mut lookup =
        management::decode(include_bytes!("../corpus/management/lookup"), &mut scratch).unwrap();
    lookup.bindings(input).unwrap();
    if let Ok(n) = lookup.response(200, 0, 0, 0, &mut out) {
        assert!(lookup.response(200, 0, 0, 0, &mut out[..n - 1]).is_err());
    }
    let start = management::stored_arguments(&[], false, 0, None, None, &mut out).unwrap();
    if let Ok(n) = management::append_metadata(&mut out, start, input) {
        let mut r =
            management::decode(include_bytes!("../corpus/management/get"), &mut scratch).unwrap();
        r.inspected(&out[..n]).unwrap();
        r.response(200, 0, 0, 0, &mut [0; 3800]).unwrap();
    }
    for quorum in [false, true] {
        if let Ok(n) =
            management::stored_arguments(input, quorum, 1, Some(b""), Some(b"dead"), &mut out)
        {
            let mut r =
                management::decode(include_bytes!("../corpus/management/get"), &mut scratch)
                    .unwrap();
            r.inspected(&out[..n]).unwrap();
        }
    }
});
