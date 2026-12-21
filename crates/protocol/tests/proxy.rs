#![allow(
    clippy::indexing_slicing,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    clippy::disallowed_methods
)]
use amqp_sql_protocol::proxy::{PREFIX, source, target};
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use proptest::prelude::*;
const TLS: &[u8; 46] = include_bytes!("../../../fuzz/corpus/proxy/tls");

proptest! {
    #[test]
    fn exact_boundaries_and_address(v4: [u8;4],v6: [u8;16],ipv6:bool) {
        let mut header=TLS.to_vec();
        let ip = if ipv6 {
            header[13]=0x21;
            header[15]+=24;
            header.splice(16..28,v6.into_iter().chain([0;20]));
            IpAddr::V6(Ipv6Addr::from(v6))
        } else {
            header[16..20].copy_from_slice(&v4);
            IpAddr::V4(Ipv4Addr::from(v4))
        };
        prop_assert_eq!(target(&header[..PREFIX]),Some(header.len()));
        prop_assert_eq!(source(&header),Some(ip.to_canonical()));
        for i in 0..header.len(){prop_assert_eq!(source(&header[..i]),None);}
        header.extend_from_slice(b"AMQP");
        prop_assert_eq!(source(&header),None);
    }
}
#[test]
fn rejects_local_datagram_missing_duplicate_plaintext_and_legacy_tls() {
    for (index, value) in [
        (12, 0x20),
        (13, 0x12),
        (28, 0),
        (31, 6),
        (30, 14),
        (36, 0),
        (38, 8),
        (45, b'1'),
    ] {
        let mut bad = *TLS;
        bad[index] = value;
        assert_eq!(source(&bad), None);
    }
    let mut bad = TLS.to_vec();
    bad.extend_from_slice(&TLS[28..]);
    bad[15] += 18;
    assert_eq!(source(&bad), None);
}

const MUTUAL: &[u8; 62] = include_bytes!("../../../fuzz/corpus/proxy/mutual");
proptest! {
    #[test]
    fn certificate_requires_current_verified_handshake(flags:u8, status: u32, good:bool, name in "[a-z0-9]{1,255}") {
        let mut h=MUTUAL[..46].to_vec();
        h[31]=flags;
        let verify=if good {0} else {status};
        h[32..36].copy_from_slice(&verify.to_be_bytes());
        h.push(0xe0);
        h.extend_from_slice(&u16::try_from(name.len()+8).unwrap_or_default().to_be_bytes());
        h.extend_from_slice(b"account:");
        h.extend_from_slice(name.as_bytes());
        let len=u16::try_from(h.len()-16).unwrap_or_default();
        h[14..16].copy_from_slice(&len.to_be_bytes());
        let expected=(flags & 3 ==3 && verify==0).then_some(name.as_bytes());
        prop_assert_eq!(amqp_sql_protocol::proxy::mutual(&h).map(|p|p.1),expected);
    }
}
#[test]
fn rejects_missing_ambiguous_or_malformed_mapping() {
    use amqp_sql_protocol::proxy::mutual;
    assert!(mutual(TLS).is_none());
    for (index, value) in [
        (31, 5),
        (31, 1),
        (32, 1),
        (46, 0xe1),
        (49, b'-'),
        (57, 0),
        (58, 255),
    ] {
        let mut h = *MUTUAL;
        h[index] = value;
        assert!(mutual(&h).is_none());
    }
    let mut h = MUTUAL.to_vec();
    h.extend_from_slice(&MUTUAL[46..]);
    h[15] += 16;
    assert!(mutual(&h).is_none());
}
