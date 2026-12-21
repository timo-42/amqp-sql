//! V7, I2, I3. Allocations here belong to the test input generator.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::amqp091::{
    Error, Frame, Kind, Message,
    publish::{Publish, confirm, validate_properties},
};
use proptest::prelude::*;

fn packet(bytes: &[u8]) -> Result<Frame<'_>, Error> {
    match Frame::decode(bytes, 4096)? {
        Some((frame, [])) => Ok(frame),
        _ => Err(Error::InvalidLength),
    }
}

proptest! {
    #[test]
    fn publisher_identity(flags in any::<u16>(), id in prop::collection::vec(any::<u8>(),0..=255)) {
        use amqp_sql_protocol::amqp091::publish::user_id;
        let flags = flags & !3;
        let mut bytes = flags.to_be_bytes().to_vec();
        for bit in (2..=15).rev() {
            if flags & (1 << bit) == 0 { continue; }
            match bit {
                13 => bytes.extend_from_slice(b"\0\0\0\x0a\x04userS\0\0\0\0"),
                12 | 11 => bytes.push(1),
                8 => bytes.extend_from_slice(b"\x013"),
                6 => bytes.extend_from_slice(&0u64.to_be_bytes()),
                4 => {
                    bytes.push(u8::try_from(id.len())?);
                    bytes.extend_from_slice(&id);
                }
                _ => bytes.extend_from_slice(b"\x01x"),
            }
        }
        let expected = (flags & 16 != 0).then_some(id.as_slice());
        prop_assert_eq!(user_id(&bytes)?, expected);
        for end in 0..bytes.len() {
            prop_assert!(user_id(&bytes[..end]).is_err());
        }
        bytes.push(0);
        prop_assert!(user_id(&bytes).is_err());
    }

    #[test]
    fn v7_content_and_return(exchange in "[a-z]{0,255}",key in prop::collection::vec(any::<u8>(),0..=255),
                            data in prop::collection::vec(any::<u8>(),0..=2048),
                            property in prop::collection::vec(any::<u8>(),0..=255),
                            chunk in 1..512usize){
        let mut method=vec![0,60,0,40,0,0,u8::try_from(exchange.len())?];
        method.extend_from_slice(exchange.as_bytes());
        method.push(u8::try_from(key.len())?);
        method.extend_from_slice(&key);
        method.push(1);
        let Ok(mut publish)=Publish::decode(1,&method) else {return Err(TestCaseError::fail("valid method rejected"));};
        let mut props=vec![128,0,u8::try_from(property.len())?];
        props.extend_from_slice(&property);
        let message=Message{properties:&props,body:&data};
        let mut out=[0;4096];
        let mut slot=[0;4096];
        let n=message.header(1,&mut out,4096)?;
        let header=packet(&out[..n])?;
        prop_assert_eq!(publish.push(header,&mut slot)?,data.is_empty());
        for body in data.chunks(chunk){
            publish.push(Frame{kind:Kind::Body,channel:1,payload:body},&mut slot)?;
        }
        prop_assert_eq!(publish.message(&slot),Some(message));
        let n=publish.returned(&mut out)?;
        let returned=packet(&out[..n])?;
        prop_assert_eq!(returned.payload[15],u8::try_from(exchange.len())?);
        prop_assert_eq!(&returned.payload[16..16+exchange.len()],exchange.as_bytes());
        prop_assert_eq!(returned.payload[16+exchange.len()],u8::try_from(key.len())?);
        prop_assert_eq!(&returned.payload[17+exchange.len()..],key.as_slice());
    }

    #[test]
    fn v7_confirm(tag in any::<u64>(),ack in any::<bool>(),channel in 1..=u16::MAX){
        let mut out=[0;21];
        let n=confirm(channel,tag,ack,&mut out)?;
        let frame=packet(&out[..n])?;
        prop_assert_eq!(frame.channel,channel);
        prop_assert_eq!(frame.payload[3],if ack {80} else {120});
        prop_assert_eq!(&frame.payload[4..12],&tag.to_be_bytes());
        prop_assert_eq!(frame.payload[12],0);
        let cumulative = amqp_sql_protocol::amqp091::publish::confirm_through(channel, tag, &mut out);
        if tag == 0 {
            prop_assert!(cumulative.is_err());
        } else {
            let frame = packet(&out[..cumulative?])?;
            prop_assert_eq!(frame.channel,channel);
            prop_assert_eq!(&frame.payload[..4], &[0,60,0,80]);
            prop_assert_eq!(&frame.payload[4..12], &tag.to_be_bytes());
            prop_assert_eq!(frame.payload[12],1);
        }
    }
}

#[test]
fn i2_i3_bounded_headers() -> Result<(), Error> {
    for bad in [
        &[0, 1][..],
        &[0, 2],
        &[0x20, 0, 255, 255, 255, 255],
        &[0x20, 0, 0, 0, 0, 2, 0, b'?'],
        &[0, 0, 0],
    ] {
        assert!(validate_properties(bad).is_err());
    }
    let mut fields = Vec::new();
    for depth in 1..=17 {
        let mut outer = vec![1, b'k', b'F'];
        outer.extend_from_slice(
            &u32::try_from(fields.len())
                .map_err(|_| Error::InvalidLength)?
                .to_be_bytes(),
        );
        outer.extend_from_slice(&fields);
        fields = outer;
        let mut property = vec![0x20, 0];
        property.extend_from_slice(
            &u32::try_from(fields.len())
                .map_err(|_| Error::InvalidLength)?
                .to_be_bytes(),
        );
        property.extend_from_slice(&fields);
        assert_eq!(validate_properties(&property).is_ok(), depth <= 16);
    }
    Ok(())
}

proptest! {
    #[test]
    fn get_round_trip(queue in "[a-z]{0,255}", auto in any::<bool>(), tag in 1..=u64::MAX,
                      redelivered in any::<bool>(),remaining in any::<u32>()){
        use amqp_sql_protocol::amqp091::delivery::{Request,decode,get_ok};
        let mut method=vec![0,60,0,70,0,0,u8::try_from(queue.len())?];
        method.extend_from_slice(queue.as_bytes());
        method.push(u8::from(auto));
        prop_assert_eq!(decode(&method),Ok(Request::Get{queue:queue.as_bytes(),auto}));
        for end in 0..method.len(){prop_assert!(decode(&method[..end]).is_err());}
        let mut out=[0;544];
        let n=get_ok(1,tag,redelivered,queue.as_bytes(),queue.as_bytes(),remaining,&mut out)?;
        let frame=packet(&out[..n])?;
        let mut expected=vec![0,60,0,71];
        expected.extend_from_slice(&tag.to_be_bytes());
        expected.push(u8::from(redelivered));
        for _ in 0..2{
            expected.push(u8::try_from(queue.len())?);
            expected.extend_from_slice(queue.as_bytes());
        }
        expected.extend_from_slice(&remaining.to_be_bytes());
        prop_assert_eq!(frame.payload,expected);
    }

    #[test]
    fn settlement_bits(method in prop::sample::select(vec![80u8,90,120]),
                       tag in prop_oneof![Just(0u64),any::<u64>()],flags in 0u8..8){
        use amqp_sql_protocol::amqp091::delivery::{Request,decode};
        let mut bytes=vec![0,60,0,method];
        bytes.extend_from_slice(&tag.to_be_bytes());
        bytes.push(flags);
        let multiple=matches!(method,80|120)&&flags%2==1;
        let requeue=(method==90 && flags==1)||(method==120 && flags>=2);
        if flags>=4 || (method!=120 && flags>=2) || (tag==0 && !multiple){
            prop_assert!(decode(&bytes).is_err());
        }else{
            prop_assert_eq!(decode(&bytes),Ok(Request::Settle{tag,multiple,requeue,failed:method==90||(method==120&&!requeue)}));
        }
        bytes.push(0);
        prop_assert!(decode(&bytes).is_err());
    }
}

proptest! {
    #[test]
    fn consume_deliver_and_cancel(tag in prop::collection::vec(any::<u8>(),0..=255),
                                queue in "[a-z]{0,255}", auto in any::<bool>(),exclusive in any::<bool>(), no_wait in any::<bool>(), seq in any::<u64>()){
        use amqp_sql_protocol::amqp091::delivery::{deliver,subscription,subscription_ok,Subscription};
        let mut method=vec![0,60,0,20,0,0,u8::try_from(queue.len())?];
        method.extend_from_slice(queue.as_bytes());
        method.push(u8::try_from(tag.len())?);
        method.extend_from_slice(&tag);
        method.extend_from_slice(&[u8::from(auto)*2+u8::from(exclusive)*4+u8::from(no_wait)*8,0,0,0,0]);
        prop_assert_eq!(subscription(&method),Ok(Subscription::Consume{queue:queue.as_bytes(),tag:&tag,auto,exclusive,priority:0,offset:None,no_wait}));
        for end in 0..method.len(){prop_assert!(subscription(&method[..end]).is_err());}
        let mut out=[0;800];
        let n=deliver(1,&tag,seq,true,queue.as_bytes(),&tag,&mut out)?;
        let frame=packet(&out[..n])?;
        let mut expected=vec![0,60,0,60,u8::try_from(tag.len())?];
        expected.extend_from_slice(&tag);
        expected.extend_from_slice(&seq.to_be_bytes());
        expected.extend_from_slice(&[1,u8::try_from(queue.len())?]);
        expected.extend_from_slice(queue.as_bytes());
        expected.push(u8::try_from(tag.len())?);
        expected.extend_from_slice(&tag);
        prop_assert_eq!(frame.payload,expected);
        let mut cancel=vec![0,60,0,30,u8::try_from(tag.len())?];
        cancel.extend_from_slice(&tag);
        cancel.push(u8::from(no_wait));
        prop_assert_eq!(subscription(&cancel),Ok(Subscription::Cancel{tag:&tag,no_wait}));
        for reply in [21,31]{
            let n=subscription_ok(1,reply,&tag,&mut out)?;
            prop_assert_eq!(&packet(&out[..n])?.payload[5..],tag.as_slice());
        }
    }
}

#[test]
fn recover_requeues_every_outstanding_delivery() {
    use amqp_sql_protocol::amqp091::delivery::{Request, decode};
    for method in [100, 110] {
        assert_eq!(
            decode(&[0, 60, 0, method, 1]),
            Ok(Request::Settle {
                tag: 0,
                multiple: true,
                requeue: true,
                failed: false
            })
        );
        assert_eq!(decode(&[0, 60, 0, method, 0]), Err(540));
        assert_eq!(decode(&[0, 60, 0, method, 1, 1]), Err(502));
    }
}

use amqp_sql_protocol::amqp091::publish::{MAX_TTL_MS, expiration, scheduling};

proptest! {
    #[test]
    fn decimal_expiration(ms in 0i64..=MAX_TTL_MS, zeros in 0..=238usize) {
        let digits=format!("{}{ms}","0".repeat(zeros));
        let mut props=vec![1,0,u8::try_from(digits.len())?];
        props.extend_from_slice(digits.as_bytes());
        prop_assert_eq!(expiration(&props),Ok(Some(ms)));
        props[3]=b'-';
        prop_assert_eq!(validate_properties(&props),Err(Error::InvalidExpiration));
    }
}

#[test]
fn expiration_limits() {
    use amqp_sql_protocol::amqp091::publish::validate_legacy_properties;
    for data in [
        b"\x01\0\0".as_slice(),
        b"\x01\0\x109007199254740992",
        b"\x01\0\x031.0",
    ] {
        assert_eq!(expiration(data), Err(Error::InvalidExpiration));

        assert_eq!(validate_legacy_properties(data), Ok(()));
        assert!(validate_legacy_properties(&data[..data.len() - 1]).is_err());
    }
}

fn recipients(name: &[u8], keys: &[Vec<u8>]) -> Result<Vec<u8>, Error> {
    let mut field = vec![u8::try_from(name.len()).map_err(|_| Error::InvalidLength)?];
    field.extend_from_slice(name);
    field.push(b'A');
    let mut values = Vec::new();
    for key in keys {
        values.push(b'S');
        values.extend_from_slice(
            &u32::try_from(key.len())
                .map_err(|_| Error::InvalidLength)?
                .to_be_bytes(),
        );
        values.extend_from_slice(key);
    }
    field.extend_from_slice(
        &u32::try_from(values.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    field.extend_from_slice(&values);
    Ok(field)
}

fn header(fields: &[u8]) -> Result<Vec<u8>, Error> {
    // Content type before the table, correlation ID and expiration after it.
    let mut bytes = b"\xa5\0\x01t".to_vec();
    bytes.extend_from_slice(
        &u32::try_from(fields.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    bytes.extend_from_slice(fields);
    bytes.extend_from_slice(b"\x01c\x0210");
    Ok(bytes)
}

proptest! {
    #[test]
    fn distribution_model(cc in prop::collection::vec(prop::collection::vec(any::<u8>(),0..=255),0..=8),
        bcc in prop::collection::vec(prop::collection::vec(any::<u8>(),0..=255),0..=8),
        reverse in any::<bool>(),body in prop::collection::vec(any::<u8>(),0..=64)) {
        use amqp_sql_protocol::postgres as pg;
        let public=recipients(b"CC",&cc)?;
        let private=recipients(b"BCC",&bcc)?;
        let mut fields=[public.as_slice(),b"\x01xB\x01",private.as_slice()];
        if reverse {fields.reverse();}
        let props=header(&fields.concat())?;
        let expected=header(&fields.iter().copied().filter(|x|*x!=private.as_slice()).collect::<Vec<_>>().concat())?;
        let mut slot=[0;5000];
        let mut out=[0;5000];
        let mut publish=Publish::decode(1,b"\0\x3c\0\x28\0\0\0\x01p\0").map_err(|_|TestCaseError::fail("basic publish"))?;
        let n=Message{properties:&props,body:&body}.header(1,&mut out,5000)?;
        let (frame,_)=Frame::decode(&out[..n],5000)?.ok_or(Error::InvalidLength)?;
        prop_assert_eq!(publish.push(frame,&mut slot)?,body.is_empty());
        if !body.is_empty(){
            let frame=Frame{kind:Kind::Body,channel:1,payload:&body};
            prop_assert!(publish.push(frame,&mut slot)?);
        }
        prop_assert_eq!(publish.message(&slot),Some(Message{properties:&expected,body:&body}));
        let mut keys=vec![b"p".to_vec()];
        if reverse {keys.extend(bcc);keys.extend(cc);} else {keys.extend(cc);keys.extend(bcc);}
        let got=publish.keys(&slot)?;
        prop_assert_eq!(got.clone().collect::<Vec<_>>(),keys);
        for names in [false,true] {
            let encoded=pg::routing_keys(got.clone(),names,&mut out).map_err(|_|TestCaseError::fail("array encoding"))?;
            let mut reference=Vec::new();
            for n in [1i32,0,if names {25}else{17},i32::try_from(got.len())?,1] {reference.extend_from_slice(&n.to_be_bytes());}
            for key in got.clone(){
                let item=if names && (key.contains(&0)||core::str::from_utf8(key).is_err()){&[][..]}else{key};
                reference.extend_from_slice(&u32::try_from(item.len())?.to_be_bytes());
                reference.extend_from_slice(item);
            }
            prop_assert_eq!(encoded,reference.as_slice());
            prop_assert!(pg::routing_keys(got.clone(),names,&mut out[..reference.len()-1]).is_err());
        }
    }
}

#[test]
fn distribution_duplicates_and_capacity() -> Result<(), Error> {
    let mut slot = [0; 5000];
    for values in [
        [recipients(b"CC", &[])?, recipients(b"CC", &[])?].concat(),
        [recipients(b"BCC", &[])?, recipients(b"BCC", &[])?].concat(),
        recipients(b"CC", &[vec![1; 256]])?,
        recipients(b"BCC", &vec![Vec::new(); 17])?,
        b"\x02CCV".to_vec(),
    ] {
        let mut payload = b"\0\x3c\0\0\0\0\0\0\0\0\0\0".to_vec();
        payload.extend_from_slice(&header(&values)?);
        let mut p =
            Publish::decode(1, b"\0\x3c\0\x28\0\0\0\x01p\0").map_err(|_| Error::InvalidLength)?;
        assert_eq!(
            p.push(
                Frame {
                    kind: Kind::Header,
                    channel: 1,
                    payload: &payload
                },
                &mut slot
            ),
            Err(Error::InvalidDistribution)
        );
        assert!(p.message(&slot).is_none());
    }
    Ok(())
}

fn consume_priority(args: &[u8]) -> Result<i64, u16> {
    use amqp_sql_protocol::amqp091::delivery::{Subscription, subscription};
    let mut method = b"\0\x3c\0\x14\0\0\x01q\0\0".to_vec();
    method.extend_from_slice(&u32::try_from(args.len()).map_err(|_| 406u16)?.to_be_bytes());
    method.extend_from_slice(args);
    let Subscription::Consume { priority, .. } = subscription(&method)? else {
        return Err(502);
    };
    Ok(priority)
}

proptest! {
    #[test]
    fn priority_domains(value in any::<i64>(),width in 0..4usize,signed in any::<bool>()){
        let mut field=b"\x0ax-priority".to_vec();
        let tags=if signed {b"bsIL"} else {b"Buil"};
        field.push(tags[width]);
        let len=1usize<<width;
        field.extend_from_slice(&value.to_be_bytes()[8-len..]);
        let shift=64-8*len;
        let expected=if signed {Ok((value<<shift)>>shift)} else {
            i64::try_from(u64::from_be_bytes(value.to_be_bytes()) & (u64::MAX>>shift)).map_err(|_|406u16)
        };
        prop_assert_eq!(consume_priority(&field),expected);
        prop_assert_eq!(consume_priority(&[field.as_slice(),field.as_slice()].concat()),Err(406));
        for n in 1..field.len() {
            prop_assert!(consume_priority(&field[..n]).is_err());
        }
    }
}

#[test]
fn priority_boundaries() {
    assert_eq!(consume_priority(&[]), Ok(0));
    assert_eq!(
        consume_priority(b"\x0ax-priorityL\x80\0\0\0\0\0\0\0"),
        Ok(i64::MIN)
    );
    assert_eq!(
        consume_priority(b"\x0ax-priorityl\x80\0\0\0\0\0\0\0"),
        Err(406)
    );
    assert_eq!(
        consume_priority(b"\x0ax-priorityl\x7f\xff\xff\xff\xff\xff\xff\xff"),
        Ok(i64::MAX)
    );
    assert_eq!(consume_priority(b"\x0ax-priorityf\0\0\0\0"), Err(406));
}

proptest! {
    #[test]
    fn ranked_scheduling(ms in 0i64..=MAX_TTL_MS, level in any::<u8>(), mode in 1u8..=2) {
        let mut props=b"\xf9\0\x01a\x01b\0\0\0\x04\x01kB\x03".to_vec();
        let digits=format!("{ms}");
        props.extend_from_slice(&[mode,level,u8::try_from(digits.len())?]);
        props.extend_from_slice(digits.as_bytes());
        prop_assert_eq!(scheduling(&props),Ok((Some(ms),level)));
        for end in 0..props.len() {
            prop_assert!(scheduling(&props[..end]).is_err());
        }
        prop_assert_eq!(scheduling(&[0,0]),Ok((None,0)));
    }
}

proptest! {
    #[test]
    fn stream_offsets(pos in 0i64..=i64::MAX) {
        use amqp_sql_protocol::amqp091::delivery::{Subscription, subscription};
        let mut method=b"\0\x3c\0\x14\0\0\x01q\0\0\0\0\0\x19\x0fx-stream-offsetl".to_vec();
        method.extend_from_slice(&pos.to_be_bytes());
        let Subscription::Consume {offset,..}=subscription(&method).map_err(|_|TestCaseError::fail("offset"))? else {
            return Err(TestCaseError::fail("consumer"));
        };
        prop_assert_eq!(offset,Some(("offset",pos)));
        for end in 0..method.len(){prop_assert!(subscription(&method[..end]).is_err());}
        let message=Message{properties:b"\x20\0\0\0\0\x11\x0fx-stream-offsetV",body:b"x"};
        let mut out=[0;80];
        let size=message.stream_header(1,&mut out,4096,pos)?;
        let frame=packet(&out[..size])?;
        let props=&frame.payload[12..];
        validate_properties(props)?;
        prop_assert_eq!(&props[2..],&method[10..]);
        prop_assert!(message.stream_header(1,&mut out[..size-1],4096,pos).is_err());
    }

    #[test]
    fn retry_headers(prior in any::<u32>(),n in any::<u32>(), extra in prop::collection::vec(any::<u8>(),0..=255), table in any::<bool>()){
        let failed=n.min(prior);
        let mut props=vec![if table{0xe8}else{0xc8},0,1,b'a',1,b'b'];
        let mut retained=b"\x01kS".to_vec();
        retained.extend_from_slice(&u32::try_from(extra.len())?.to_be_bytes());
        retained.extend_from_slice(&extra);
        if table {
            let mut fields=b"\x10x-delivery-countV\x10x-acquired-countB\x03".to_vec();
            fields.extend_from_slice(&retained);
            fields.extend_from_slice(b"\x10x-delivery-countV");
            props.extend_from_slice(&u32::try_from(fields.len())?.to_be_bytes());
            props.extend_from_slice(&fields);
        }
        props.push(4);
        let message=Message{properties:&props,body:b"x"};
        let mut out=[0;512];
        let size=message.delivery_header(1,&mut out,4096,Some((prior,failed)))?;
        let frame=packet(&out[..size])?;
        let actual=&frame.payload[12..];
        validate_properties(actual)?;
        let mut expected=b"\xe8\0\x01a\x01b".to_vec();
        let mut fields=if table{retained}else{Vec::new()};
        fields.extend_from_slice(b"\x10x-delivery-countl");
        fields.extend_from_slice(&i64::from(failed).to_be_bytes());
        fields.extend_from_slice(b"\x10x-acquired-countl");
        fields.extend_from_slice(&i64::from(prior).to_be_bytes());
        expected.extend_from_slice(&u32::try_from(fields.len())?.to_be_bytes());
        expected.extend_from_slice(&fields);
        expected.push(4);
        prop_assert_eq!(actual,expected);
        prop_assert!(size<=props.len()+20+56);
        prop_assert!(message.delivery_header(1,&mut out[..size-1],4096,Some((prior,failed))).is_err());
        prop_assert!(message.delivery_header(1,&mut out,4096,Some((0,1))).is_err());
    }
}

proptest! {
    #[test]
    fn death_history_is_bounded(key in prop::collection::vec(32u8..=126,0..=255),
                                ttl in 0..=u32::MAX, priority in any::<u8>(), hops in 1..36usize) {
        use amqp_sql_protocol::amqp091::{death::{Death,HISTORY},publish::scheduling};
        let expiration=format!("{ttl}");
        let mut props=vec![9,0,priority,u8::try_from(expiration.len())?];
        props.extend_from_slice(expiration.as_bytes());
        let mut out=[0;16384];
        for i in 0..hops {
            let name=format!("q{}",i%20);
            let d=Death{source:name.as_bytes(), reason:b"expired",time:i as u64,exchange:b"x",
                        key:&key,target:b"dead",override_key:None,trusted:i!=0};
            let p=d.prepare(&props,&mut out)?;
            prop_assert_eq!(p.key(),key.as_slice());
            prop_assert_eq!(p.exchange(),b"dead");
            let msg=p.message(&out).ok_or(TestCaseError::fail("missing metadata"))?;
            prop_assert_eq!(scheduling(msg.properties)?,(None,priority));
            let count=msg.properties.windows(7).filter(|w|*w==b"\x05countL").count();
            prop_assert_eq!(count,(i+1).min(HISTORY));
            let len=msg.properties.len();
            let next=msg.properties.to_vec();
            prop_assert_eq!(d.prepare(&props,&mut out[..len-1]).err(),Some(Error::OutputFull));
            props=next;
        }
    }
}

proptest! {
    #[test]
    fn direct_reply_preserves_content(id in prop::collection::vec(any::<u8>(),0..=255),
        body in prop::collection::vec(any::<u8>(),0..=512),reply in any::<bool>()){
        use amqp_sql_protocol::amqp091::publish::{DIRECT,DIRECT_SIZE};
        let address=b"amq.rabbitmq.reply-to.00000000-0000-0000-0000-000000000001";
        let value=if reply{DIRECT}else{b"normal"};
        let mut props=vec![0xde,0x80,1,b'x',1,b'y',2,1,u8::try_from(id.len())?];
        props.extend_from_slice(&id);
        let prefix=props.len();
        props.push(u8::try_from(value.len())?);
        props.extend_from_slice(value);
        props.extend_from_slice(b"\x03end");
        let mut wire=[0;1024];
        let msg=Message{properties:&props,body:&body};
        let n=msg.header(1,&mut wire,1024)?;
        let header=packet(&wire[..n])?;
        let mut slot=[0;1024];
        let mut p=Publish::decode(1,b"\0\x3c\0\x28\0\0\0\x01q\0").map_err(|_|TestCaseError::fail("publish"))?;
        p.push(header,&mut slot)?;
        if reply{
            prop_assert_eq!(p.expand_reply(&mut slot,None),Err(406));
            let small=props.len()+body.len()+DIRECT_SIZE-DIRECT.len()-1;
            prop_assert_eq!(p.expand_reply(&mut slot[..small],Some(address)),Err(311));
        }
        prop_assert_eq!(p.expand_reply(&mut slot,Some(address)),Ok(()));
        if !body.is_empty(){p.push(Frame{kind:Kind::Body,channel:1,payload:&body},&mut slot)?;}
        let result=p.message(&slot).ok_or(TestCaseError::fail("missing message"))?;
        validate_properties(result.properties)?;
        prop_assert_eq!(result.body,body.as_slice());
        prop_assert_eq!(&result.properties[..prefix],&props[..prefix]);
        let expected=if reply{address.as_slice()}else{value};
        prop_assert_eq!(&result.properties[prefix+1..prefix+1+expected.len()],expected);
        prop_assert!(result.properties.ends_with(b"\x03end"));
    }
}

proptest! {
    #[test]
    fn channel_flow_flags_and_reply(channel in 1..=u16::MAX,active in any::<bool>(),bad in 2u8..=255){
        use amqp_sql_protocol::amqp091::delivery::{subscription,Subscription,flow_ok};
        let method=[0,20,0,20,u8::from(active)];
        prop_assert_eq!(subscription(&method),Ok(Subscription::Flow{active}));
        prop_assert_eq!(subscription(&method[..4]),Err(502));
        let invalid=[0,20,0,20,bad];
        prop_assert_eq!(subscription(&invalid),Err(502));
        let mut out=[0;13];
        prop_assert!(flow_ok(channel,active,&mut out[..12]).is_err());
        prop_assert_eq!(flow_ok(channel,active,&mut out),Ok(13));
        prop_assert_eq!(packet(&out),Ok(Frame{kind:Kind::Method,channel,payload:&[0,20,0,21,u8::from(active)]}));
    }
}

proptest! {
    #[test]
    fn delivery_long_long_dialects(value in any::<i64>(), opaque in any::<[u8;8]>()){
        let mut fields=b"\x01nL".to_vec();
        fields.extend_from_slice(&value.to_be_bytes());
        fields.extend_from_slice(b"\x01xx\0\0\0\x08");
        fields.extend_from_slice(&opaque);
        let props=header(&fields)?;
        let mut wire=[0;512];
        let n=Message{properties:&props,body:&[]}.header(1,&mut wire,4096)?;
        let actual=packet(&wire[..n])?;
        if value>=0 {fields[2]=b'l';}
        let expected=header(&fields)?;
        prop_assert_eq!(&actual.payload[12..],expected.as_slice());
        prop_assert_eq!(props[10],b'L');
    }
}

proptest! {
    #[test]
    fn death_count_wire_dialect(first in any::<i64>(), second in any::<i64>()) {
        let seed=include_bytes!("../../../fuzz/corpus/publish/death_counts");
        let mut stored=seed.to_vec();
        let mut expected=seed.to_vec();
        for (offset,value) in [(30,first),(50,second)] {
            stored[offset+1..offset+9].copy_from_slice(&value.to_be_bytes());
            expected[offset+1..offset+9].copy_from_slice(&value.to_be_bytes());
            if value>=0 {expected[offset]=b'l';}
        }
        let mut wire=[0;512];
        let n=Message{properties:&stored,body:&[]}.header(1,&mut wire,4096)?;
        prop_assert_eq!(&packet(&wire[..n])?.payload[12..],expected.as_slice());
    }
}

fn legacy_properties(records: &[(u8, Option<i64>)]) -> Result<Vec<u8>, Error> {
    let mut list = Vec::new();
    for &(id, count) in records {
        let mut table = b"\x06reasonS\0\0\0\x07expired\x05queueS\0\0\0\x01".to_vec();
        table.push(b'a' + id);
        table.extend_from_slice(b"\x08exchangeS\0\0\0\0\x0crouting-keysA\0\0\0\x06S\0\0\0\x01k");
        if let Some(n) = count {
            table.extend_from_slice(b"\x05countl");
            table.extend_from_slice(&n.to_be_bytes());
        }
        list.push(b'F');
        list.extend_from_slice(
            &u32::try_from(table.len())
                .map_err(|_| Error::InvalidLength)?
                .to_be_bytes(),
        );
        list.extend_from_slice(&table);
    }
    let mut field = b"\x07x-deathA".to_vec();
    field.extend_from_slice(
        &u32::try_from(list.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    field.extend_from_slice(&list);
    header(&field)
}

proptest! {
    #[test]
    fn legacy_histories_collapse_by_queue_and_saturate(
        records in prop::collection::vec((0u8..24,prop::option::of(prop_oneof![1i64..100,Just(i64::MAX)])),0..68)
    ) {
        use amqp_sql_protocol::amqp091::death::{Death,HISTORY};
        let props=legacy_properties(&records)?;
        let mut model=vec![(0u8,1i64)];
        if records.len()<=64 {
            for &(id,n) in &records {
                let amount=n.unwrap_or(1);
                if let Some((_,count))=model.iter_mut().find(|r| r.0==id) {
                    *count=count.saturating_add(amount);
                } else if model.len()<HISTORY {
                    model.push((id,amount));
                }
            }
        }
        let d=Death{source:b"a",reason:b"expired",time:5,exchange:b"x",key:b"k",
                    target:b"dst",override_key:Some(b"only"),trusted:false};
        let mut out=[0;8192];
        let publication=d.prepare(&props,&mut out)?;
        prop_assert_eq!(publication.key(),b"only");
        let p=publication.message(&out).ok_or(TestCaseError::fail("missing publish"))?.properties;
        validate_properties(p)?;
        let tag=b"\x05queueS\0\0\0\x01";
        let entries:Vec<_>=p.windows(tag.len()).enumerate().filter(|(_,v)|v==tag).map(|(i,_)|p[i+tag.len()]-b'a').collect();
        let mut counts=Vec::new();
        for field in p.windows(15).filter(|v|v.starts_with(b"\x05countL")) {
            counts.push(i64::from_be_bytes(field[7..].try_into()?));
        }
        prop_assert_eq!(entries.len(), counts.len());
        prop_assert_eq!(entries.into_iter().zip(counts).collect::<Vec<_>>(),model);
        let mut next=[0;8192];
        let again=Death{source:b"b",trusted:true,..d}.prepare(p,&mut next)?;
        validate_properties(again.message(&next).ok_or(TestCaseError::fail("missing next hop"))?.properties)?;
    }
}

#[test]
fn legacy_death_observed_again_has_real_timestamps() -> Result<(), Error> {
    use amqp_sql_protocol::amqp091::death::Death;
    let input = include_bytes!("../../../fuzz/corpus/publish/legacy_death");
    let first = Death {
        source: b"current",
        reason: b"expired",
        time: 23,
        exchange: b"",
        key: b"key",
        target: b"dead",
        override_key: None,
        trusted: false,
    };
    let mut leader = [0; 1024];
    let published = first.prepare(input, &mut leader)?;
    let props = published
        .message(&leader)
        .ok_or(Error::InvalidLength)?
        .properties;
    assert!(!props.windows(6).any(|s| s == b"random"));
    let second = Death {
        source: b"qA",
        time: 67,
        trusted: true,
        ..first
    };
    let mut out = [0; 1024];
    let p = second.prepare(props, &mut out)?;
    let next = p.message(&out).ok_or(Error::InvalidLength)?.properties;
    let expected = b"\x05queueS\0\0\0\x02qA\x06reasonS\0\0\0\x07expired\x05countL\0\0\0\0\0\0\0\x02\x09last-timeT\0\0\0\0\0\0\0C\x04timeT\0\0\0\0\0\0\0C";
    assert!(next.windows(expected.len()).any(|s| s == expected));
    let n = next.len();
    assert_eq!(
        second.prepare(props, &mut out[..n - 1]).err(),
        Some(Error::OutputFull)
    );
    Ok(())
}

#[test]
fn bcc_does_not_bypass_amqp10_typed_body_validation() -> Result<(), Error> {
    let mut publish =
        Publish::decode(1, b"\0\x3c\0\x28\0\0\0\x01q\0").map_err(|_| Error::InvalidLength)?;
    // Headers (0x2000) + type (0x0020): BCC=["x"] + type="amqp-1.0", body=invalid AMQP 1.0 section.
    let mut header = [0u8; 64];
    let mut n = 0;
    header[n..n + 4].copy_from_slice(&[0, 60, 0, 0]);
    n += 4;
    header[n..n + 8].copy_from_slice(&1u64.to_be_bytes());
    n += 8;
    header[n..n + 2].copy_from_slice(&0x2020u16.to_be_bytes());
    n += 2;
    let bcc = b"\x03BCCA\0\0\0\x06S\0\0\0\x01x";
    header[n..n + 4].copy_from_slice(
        &u32::try_from(bcc.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    n += 4;
    header[n..n + bcc.len()].copy_from_slice(bcc);
    n += bcc.len();
    let ty = b"\x08amqp-1.0";
    header[n..n + ty.len()].copy_from_slice(ty);
    n += ty.len();
    let mut slot = [0u8; 256];
    let done = publish.push(
        Frame {
            kind: Kind::Header,
            channel: 1,
            payload: &header[..n],
        },
        &mut slot,
    )?;
    assert!(!done);
    let result = publish.push(
        Frame {
            kind: Kind::Body,
            channel: 1,
            payload: &[0xff],
        },
        &mut slot,
    );
    assert!(result.is_err());
    Ok(())
}

#[test]
fn death_enforces_256_header_ceiling() -> Result<(), Error> {
    use amqp_sql_protocol::amqp091::death::Death;
    // Build a Basic properties block with 250 short headers (a0..a249).
    let mut props = Vec::new();
    props.extend_from_slice(&0x2000u16.to_be_bytes());
    let mut table = Vec::new();
    for i in 0u16..250 {
        let name = format!("h{i}");
        table.push(u8::try_from(name.len()).map_err(|_| Error::InvalidLength)?);
        table.extend_from_slice(name.as_bytes());
        table.push(b'V');
    }
    props.extend_from_slice(
        &u32::try_from(table.len())
            .map_err(|_| Error::InvalidLength)?
            .to_be_bytes(),
    );
    props.extend_from_slice(&table);
    let death = Death {
        source: b"q",
        reason: b"rejected",
        time: 1,
        exchange: b"",
        key: b"k",
        target: b"dlx",
        override_key: None,
        trusted: false,
    };
    let mut out = [0u8; 4096];
    assert_eq!(
        death.prepare(&props, &mut out).err(),
        Some(Error::MessageTooLarge)
    );
    Ok(())
}
