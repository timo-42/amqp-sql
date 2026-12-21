#![no_main]
use amqp_sql_protocol::amqp091::{
    Frame,
    connection::{Access, Phase, Session, Tune},
};
use libfuzzer_sys::fuzz_target;
struct Test;
impl Access for Test {
    fn authenticate(&self, _: &[u8], _: &[u8]) -> Option<u32> {
        Some(1)
    }
    fn authorize(&self, _: u32, _: &[u8]) -> bool {
        true
    }
}
fuzz_target!(|input: &[u8]| {
    let mut out = [0; 512];
    for anonymous in [None, core::num::NonZeroU32::new(1)] {
        let mut channels = [false; 2];
        let (mut session, _) = Session::start_with_anonymous(
            Tune {
                channels: 2,
                frame_max: 4096,
                heartbeat: 60,
            },
            anonymous,
            &mut out,
        )
        .unwrap();
        let mut rest = input;
        for _ in 0..64 {
            let (frame, tail) = match Frame::decode(rest, 4096) {
                Ok(Some(pair)) => pair,
                Ok(None) => break,
                Err(error) => {
                    let ready = session.phase() == Phase::Ready;
                    let reply = session.frame_error(error, &mut out);
                    assert_eq!(ready, reply.is_ok());
                    if let Ok(n) = reply {
                        assert_eq!(session.phase(), Phase::Done);
                        assert!(matches!(Frame::decode(&out[..n], 4096), Ok(Some((_, [])))));
                    }
                    break;
                }
            };
            let Ok(n) = session.receive(frame, &Test, &mut channels, &mut out) else {
                break;
            };
            if n > 0 {
                assert!(matches!(Frame::decode(&out[..n], 4096), Ok(Some((_, [])))));
            }
            if session.phase() == Phase::Ready {
                session.publishing();
                let mut now = 0u64;
                let mut db = false;
                for &op in input.iter().take(32) {
                    now = now.saturating_add(u64::from(op) * 100_000_000);
                    db = amqp_sql_protocol::amqp091::connection::database_pressure(
                        db,
                        u32::from(op >> 4),
                        u32::from(op & 15),
                    );
                    let n = session
                        .publisher_pressure(op & 1 != 0, db, now, &mut out)
                        .unwrap();
                    if n > 0 {
                        let (f, []) = Frame::decode(&out[..n], 4096).unwrap().unwrap() else {
                            panic!("missing pressure frame")
                        };
                        assert_eq!(f.channel, 0);
                        assert!(matches!(f.payload, [0, 10, 0, 50 | 60 | 61, ..]));
                    }
                }
            }
            if session.phase() == Phase::Done {
                break;
            }
            rest = tail;
        }
    }
});
