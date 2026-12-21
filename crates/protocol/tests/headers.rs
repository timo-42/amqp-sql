//! Differential header matching against an allocating map model.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::amqp091::{
    Error,
    headers::{Index, MAX_ARGUMENTS, canonical},
};
use proptest::prelude::*;

fn props(table: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0xf0, 0, 1, b'a', 1, b'b'];
    bytes.extend_from_slice(&u32::try_from(table.len()).unwrap_or_default().to_be_bytes());
    bytes.extend_from_slice(table);
    bytes.push(2);
    bytes
}

fn append(table: &mut Vec<u8>, name: u8, value: Option<u8>) {
    if name.is_multiple_of(2) {
        table.extend_from_slice(&[1, b'a' + name]);
    } else {
        table.extend_from_slice(&[3, b'x', b'-', b'a' + name]);
    }
    if let Some(n) = value {
        table.extend_from_slice(&[b'B', n]);
    } else {
        table.push(b'V');
    }
}

proptest! {
    #[test]
    fn header_model(fields in prop::collection::btree_map(0u8..24,0u8..5,0..24),
        rules in prop::collection::btree_map(0u8..24,prop::option::of(0u8..5),0..24),
        any in any::<bool>(),with_x in any::<bool>()){
        let mut table=Vec::new();
        for (&key,&v) in fields.iter().rev(){append(&mut table,key,Some(v));}
        let mut args=b"\x07x-matchS\0\0\0".to_vec();
        let mode:&[u8]=match(any,with_x){
            (true,true)=>b"any-with-x",(true,false)=>b"any",
            (false,true)=>b"all-with-x",(false,false)=>b"all",
        };
        args.push(u8::try_from(mode.len())?);
        args.extend_from_slice(mode);
        let mut expected=!any;
        for (&key,&v) in rules.iter().rev(){
            append(&mut args,key,v);
            if with_x||key.is_multiple_of(2) {
                let hit=fields.get(&key).is_some_and(|got|v.is_none_or(|n|n==*got));
                if any {expected|=hit;} else {expected&=hit;}
            }
        }
        let mut sorted=[0;MAX_ARGUMENTS];
        prop_assert_eq!(canonical(&args,&mut sorted),Ok(args.len()));
        let mut again=[0;MAX_ARGUMENTS];
        prop_assert_eq!(canonical(&sorted[..args.len()],&mut again),Ok(args.len()));
        prop_assert_eq!(sorted,again);
        let properties=props(&table);
        let mut index=Index::default();
        prop_assert_eq!(index.prepare(&properties),Ok(()));
        prop_assert_eq!(index.matches(&properties,&sorted[..args.len()]),Ok(expected));
    }
}

#[test]
fn typed_values_and_presence() -> Result<(), Error> {
    let mut index = Index::default();
    let data = props(b"\x01nI\xff\xff\xff\xff\x01aS\0\0\0\x01x\x01vV");
    index.prepare(&data)?;
    for yes in [&b"\x01nb\xff"[..], b"\x01aV", b"\x01vV", b""] {
        assert!(index.matches(&data, yes)?);
    }
    for no in [&b"\x01nB\xff"[..], b"\x01ax\0\0\0\x01x", b"\x01xV"] {
        assert!(!index.matches(&data, no)?);
    }
    Ok(())
}

#[test]
fn reject_invalid_and_over_capacity() -> Result<(), Error> {
    let mut sorted = [0; MAX_ARGUMENTS];
    for invalid in [
        &b"\x01kV\x01kV"[..],
        b"\x07x-matchV",
        b"\x07x-matchS\0\0\0\x01x",
        b"\x01aF\0\0\0\x01X",
        b"\x01aA\0\0\0\x01I",
        b"\x01aS\xff\xff\xff\xff",
    ] {
        assert!(canonical(invalid, &mut sorted).is_err());
    }
    assert_eq!(canonical(b"\x01aV", &mut [0; 2]), Err(Error::OutputFull));
    assert_eq!(
        canonical(&[0; MAX_ARGUMENTS + 1], &mut sorted),
        Err(Error::MessageTooLarge)
    );
    let mut fields = Vec::new();
    for key in (0..=255u8).rev() {
        fields.extend_from_slice(&[1, key, b'V']);
    }
    let mut index = Index::default();
    let bytes = props(&fields);
    index.prepare(&bytes)?;
    assert!(index.matches(&bytes, b"\x01\0V\x01\xffV")?);
    fields.extend_from_slice(b"\x02aaV");
    assert_eq!(index.prepare(&props(&fields)), Err(Error::MessageTooLarge));
    assert_eq!(canonical(&fields, &mut sorted), Err(Error::MessageTooLarge));
    Ok(())
}

#[test]
fn signed_and_unsigned_header_limits() -> Result<(), Error> {
    let message = props(b"\x01kL\xff\xff\xff\xff\xff\xff\xff\xff");
    let mut index = Index::default();
    index.prepare(&message)?;
    assert!(index.matches(&message, b"\x01kb\xff")?);
    assert!(!index.matches(&message, b"\x01kl\xff\xff\xff\xff\xff\xff\xff\xff")?);
    Ok(())
}
