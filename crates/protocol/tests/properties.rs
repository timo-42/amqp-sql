//! Property tests for protocol detection (ADR 0015).
//!
//! Tests run before startup and may allocate; the hot-path lint rules do not
//! apply here.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]

use amqp_sql_protocol::{AMQP_0_9_1, AMQP_1_0, AMQP_1_0_SASL, AMQP_1_0_TLS, HEADER_LEN, Protocol};
use proptest::prelude::*;

const SUPPORTED: [[u8; HEADER_LEN]; 4] = [AMQP_0_9_1, AMQP_1_0, AMQP_1_0_SASL, AMQP_1_0_TLS];

/// Mostly arbitrary bytes, but often starting with `AMQP` so the interesting
/// branches are reached.
fn header() -> impl Strategy<Value = [u8; HEADER_LEN]> {
    prop_oneof![
        any::<[u8; HEADER_LEN]>(),
        any::<[u8; 4]>().prop_map(|tail| {
            let [a, b, c, d] = tail;
            [b'A', b'M', b'Q', b'P', a, b, c, d]
        }),
        any::<[u8; 2]>().prop_map(|[id, rev]| [b'A', b'M', b'Q', b'P', id, 1, 0, rev]),
    ]
}

proptest! {
    /// `detect` accepts exactly the four supported headers.
    #[test]
    fn detect_accepts_exactly_supported(h in header()) {
        prop_assert_eq!(Protocol::detect(&h).is_ok(), SUPPORTED.contains(&h));
    }

    /// The header sent back when rejecting is always one we support.
    #[test]
    fn preferred_header_is_supported(h in header()) {
        prop_assert!(Protocol::detect(&Protocol::preferred_header(&h)).is_ok());
    }

    /// A client asking for any AMQP 1.x gets the 1.0 SASL header back.
    #[test]
    fn amqp_1x_gets_1_0_sasl(id in any::<u8>(), rev in any::<u8>()) {
        let h = [b'A', b'M', b'Q', b'P', id, 1, 0, rev];
        prop_assert_eq!(Protocol::preferred_header(&h), AMQP_1_0_SASL);
    }
}
