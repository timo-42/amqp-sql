//! SASL and account row properties for asynchronous password verification.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::{amqp10, amqp091::connection, postgres};
use proptest::prelude::*;

const FULL: &[u8] = &[0, 1, 1, 0, 1, 1, 0, 1, 1];
fn append(buf: &mut Vec<u8>, field: &[u8]) {
    buf.extend_from_slice(&u32::try_from(field.len()).unwrap_or_default().to_be_bytes());
    buf.extend_from_slice(field);
}
fn amqplain(response: &[u8]) -> Vec<u8> {
    let mut start = b"\0\x0a\0\x0b\0\0\0\0\x08AMQPLAIN".to_vec();
    append(&mut start, response);
    start.extend_from_slice(b"\x05en_US");
    let mut frame = vec![1, 0, 0];
    append(&mut frame, &start);
    frame.push(0xce);
    frame
}

proptest! {
    #[test]
    fn amqplain_fields(user in "[a-z0-9]{1,48}", pwd in "[A-Za-z0-9 :]{1,96}", reverse in any::<bool>()) {
        let mut login = b"\x05LOGINS".to_vec();
        append(&mut login, user.as_bytes());
        let mut password = b"\x08PASSWORDS".to_vec();
        append(&mut password, pwd.as_bytes());
        let mut response = if reverse { [&password[..], &login].concat() } else { [&login[..], &password].concat() };
        let valid = amqplain(&response);
        prop_assert_eq!(connection::credentials(&valid), Some((user.as_bytes(), pwd.as_bytes())));
        for cut in 0..response.len() {
            prop_assert!(connection::credentials(&amqplain(&response[..cut])).is_none());
        }
        response.push(0);
        prop_assert!(connection::credentials(&amqplain(&response)).is_none());
        for malformed in [login.clone(), password.clone(), b"\x05LOGINt\x01".to_vec(),
                          b"\x05LOGINS\0\0\0\0".to_vec(), b"\x05LOGINS\0\0\0\x01\0".to_vec(),
                          b"\x05LOGINS\0\0\0\x01\xff".to_vec()] {
            let other = if malformed == login { &login } else { &password };
            let invalid = amqplain(&[&malformed[..], other].concat());
            prop_assert!(connection::credentials(&invalid).is_none());
        }
    }

    #[test]
    fn both_protocols_extract_the_same_plain_bytes(user in "[a-z0-9]{1,48}",pwd in "[A-Za-z0-9 :]{1,96}"){
        let plain=format!("\0{user}\0{pwd}");
        let mut start=b"\0\x0a\0\x0b\0\0\0\0\x05PLAIN".to_vec();
        append(&mut start,plain.as_bytes());
        start.extend_from_slice(b"\x05en_US");
        let mut frame=vec![1,0,0];
        append(&mut frame,&start);
        frame.push(0xce);
        let mut init=vec![0,0,0,0,2,1,0,0,0,0x53,0x41,0xc0,0,2,0xa3,5];
        init.extend_from_slice(b"PLAIN\xa0");
        init.push(u8::try_from(plain.len())?);
        init.extend_from_slice(plain.as_bytes());
        init[3]=u8::try_from(init.len())?;
        init[12]=u8::try_from(init.len()-13)?;
        let expected=Some((user.as_bytes(),pwd.as_bytes()));
        prop_assert_eq!(connection::credentials(&frame),expected);
        prop_assert_eq!(amqp10::credentials(&init),expected);
        frame.push(0);
        init.push(0);
        prop_assert!(connection::credentials(&frame).is_none());
        prop_assert!(amqp10::credentials(&init).is_none());
    }
    #[test]
    fn account_row(id in 1u32..=u32::MAX,salt in any::<[u8;16]>(),hash in any::<[u8;32]>(),revision in 1i64..=i64::MAX,cut in 0usize..101){
        let mut row=vec![0,6];
        append(&mut row,&i64::from(id).to_be_bytes());
        append(&mut row,&salt);
        append(&mut row,&hash);append(&mut row,&revision.to_be_bytes());append(&mut row,FULL);append(&mut row,&[0,0]);
        prop_assert_eq!(postgres::account(&row),Ok((id,salt,hash,revision,FULL,&[0,0][..])));
        prop_assert!(postgres::account(&row[..cut]).is_err());
        row[6]=0xff;
        prop_assert!(postgres::account(&row).is_err());
        row[6..14].copy_from_slice(&(i64::from(u32::MAX)+1).to_be_bytes());
        prop_assert!(postgres::account(&row).is_err());
    }
}
#[test]
fn dummy_account_must_use_zero_fields() {
    let mut row = vec![0, 6];
    for size in [8, 16, 32, 8] {
        append(&mut row, &vec![0; size]);
    }
    append(&mut row, FULL);
    append(&mut row, &[0, 0]);
    assert_eq!(
        postgres::account(&row),
        Ok((0, [0; 16], [0; 32], 0, FULL, &[0, 0][..]))
    );
    row[69] = 1;
    assert!(postgres::account(&row).is_err());
}

proptest! {
    #[test]
    fn grant_bind_preserves_order_and_duplicates(
        owner in 1i64..=i64::MAX,
        items in prop::collection::vec((any::<u64>(),1i64..=i64::MAX),1..=postgres::GRANT_BATCH)
    ){
        let mut frame=[0;2048];
        let n=postgres::grant_query(owner,&items,&mut frame).map_err(|_|TestCaseError::fail("valid grants"))?;
        let mut param=vec![];
        for value in [1i32,0,20,i32::try_from(items.len()*2)?,1]{
            param.extend_from_slice(&value.to_be_bytes());
        }
        for (token,rev) in &items{
            append(&mut param,&token.to_be_bytes());
            append(&mut param,&rev.to_be_bytes());
        }
        let mut bind=vec![];
        append(&mut bind,&param);
        append(&mut bind,&owner.to_be_bytes());
        prop_assert!(frame[..n].windows(bind.len()).any(|w|w==bind));
        prop_assert!(postgres::grant_query(owner,&items,&mut frame[..n-1]).is_err());
    }
}

#[test]
fn grant_checks_reject_invalid_bindings() {
    let mut buf = [0; 2048];
    for input in [&[][..], &[(1, -1)], &[(1, 0)], &[(1, 1); 64]] {
        assert_eq!(
            postgres::grant_query(1, input, &mut buf),
            Err(postgres::Error::Invalid)
        );
    }
    assert!(postgres::grant_query(0, &[(0, 1)], &mut buf).is_err());
    assert!(postgres::grant_query(1, &[(0, 1)], &mut buf).is_ok());
    assert!(postgres::grant_query(1, &[(1, 1); 63], &mut buf).is_ok());
}

proptest! {
    #[test]
    fn external_cannot_switch_principal(account in "[a-z]{1,48}", response in "[a-z]{0,48}", same:bool) {
        let identity=if same {account.as_bytes()} else {response.as_bytes()};
        let mut start = amqplain(identity);
        start[16..24].copy_from_slice(b"EXTERNAL");
        let mut init = b"\0\0\0\0\x02\x01\0\0\0\x53\x41\xc0\0\x02\xa3\x08EXTERNAL\xa0\0".to_vec();
        init.extend_from_slice(identity);
        let len=u8::try_from(init.len()).unwrap_or_default();
        init[3]=len;
        init[12]=len-13;
        init[25]=len-26;
        let valid=identity.is_empty() || identity==account.as_bytes();
        prop_assert_eq!(connection::external(&start,account.as_bytes()),valid);
        prop_assert_eq!(amqp10::external(&init,account.as_bytes()),valid);
        prop_assert!(connection::credentials(&start).is_none());
        prop_assert!(amqp10::credentials(&init).is_none());
        for i in 0..start.len() {prop_assert!(!connection::external(&start[..i],account.as_bytes()));}
        for i in 0..init.len() {prop_assert!(!amqp10::external(&init[..i],account.as_bytes()));}
    }
}
