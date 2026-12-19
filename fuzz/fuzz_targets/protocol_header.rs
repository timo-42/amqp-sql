//! Any 8 bytes: detection never panics, and the rejection reply is always a
//! header we support.
#![no_main]

use amqp_sql_protocol::{HEADER_LEN, Protocol};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|header: [u8; HEADER_LEN]| {
    let _ = Protocol::detect(&header);
    assert!(Protocol::detect(&Protocol::preferred_header(&header)).is_ok());
});
