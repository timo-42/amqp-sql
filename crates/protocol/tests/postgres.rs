//! I1, I2, V7, P16. Reference encodings allocate only in tests.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_protocol::{
    amqp091::{Frame, queue},
    postgres::{self as pg, Event, Response},
};
use proptest::prelude::*;

const SEQUENCE: [&[u8]; 5] = [
    b"1\0\0\0\x04",
    b"2\0\0\0\x04",
    b"D\0\0\0\x06\0\0",
    b"C\0\0\0\x0dSELECT 1\0",
    b"Z\0\0\0\x05I",
];

proptest! {
    #[test]
    fn snapshot_lease(guarded in any::<bool>(), xid in prop_oneof![0u64..=3,any::<u64>()],
        width in 0usize..=8, payload in prop::collection::vec(any::<u8>(),0..=512)) {
        let mut row=vec![0,if guarded {7}else{6}];
        for _ in 0..6 {
            row.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
            row.extend_from_slice(&payload);
        }
        if guarded{
            row.extend_from_slice(&u32::try_from(width)?.to_be_bytes());
            row.extend_from_slice(&xid.to_be_bytes()[..width]);
        }
        prop_assert!(pg::target_snapshot(&row,!guarded).is_err());
        let result=pg::target_snapshot(&row,guarded);
        if guarded && (width!=8 || xid<3) {
            prop_assert!(result.is_err());
        } else {
            prop_assert_eq!(result,Ok(([payload.as_slice();6],guarded.then_some(xid))));
        }
        row.pop();
        prop_assert!(pg::target_snapshot(&row,guarded).is_err());
    }

    #[test]
    fn transaction_queue_identity(
        ids in prop::collection::btree_set(1i64..=i64::MAX,0..=18),
        direct in any::<bool>(), generation in prop_oneof![0u64..=3,any::<u64>()],
        guarded in any::<bool>(), absent in any::<bool>(),
    ) {
        let mut array=vec![0,0,0,u8::from(!ids.is_empty()),0,0,0,0,0,0,0,20];
        if !ids.is_empty(){
            array.extend_from_slice(&u32::try_from(ids.len())?.to_be_bytes());
            array.extend_from_slice(&1u32.to_be_bytes());
        }
        for id in &ids {
            array.extend_from_slice(&8u32.to_be_bytes());
            array.extend_from_slice(&id.to_be_bytes());
        }
        let mut row=vec![0,if guarded {3}else{2}];
        row.extend_from_slice(&u32::try_from(array.len())?.to_be_bytes());
        row.extend_from_slice(&array);
        row.extend_from_slice(&[0,0,0,1,u8::from(direct)]);
        if guarded {
            row.extend_from_slice(&8u32.to_be_bytes());
            row.extend_from_slice(&generation.to_be_bytes());
        }
        let pinned=guarded.then(||if absent {0}else{ids.last().copied().unwrap_or(0)});
        let ok=ids.len()<=17 && (!guarded || (!absent && !ids.is_empty() && generation>=3));
        let result=pg::transaction_targets(&row,pinned);
        prop_assert_eq!(result.is_ok(),ok);
        if ok {
            prop_assert_eq!(result,Ok((array.as_slice(),direct,guarded.then_some(generation))));
        }
        prop_assert!(pg::transaction_targets(&row[1..],pinned).is_err());
        row[17]=0;
        prop_assert!(pg::transaction_targets(&row,pinned).is_err());
    }

    #[test]
    fn retained_delivery_parameters(
        data in any::<[[u8;8];18]>(), count in 1usize..=18,
        space in 0usize..=3900, capacity in 0usize..=4096,
    ) {
        const SQL: &str = "SELECT $1::bigint";
        let fields = data.each_ref().map(|n| &n[..]);
        let params=&fields[..count];
        let mut fresh=[0;4096];
        let n=pg::query(SQL,params,&mut fresh).map_err(|_| TestCaseError::fail("fresh query"))?;
        let mut out=[0;4096];
        let result=pg::repeated_query(SQL,params,space,&mut out[..capacity]);
        if capacity<n {
            prop_assert_eq!(result,Err(pg::Error::Capacity));
        } else {
            let wire=result.map_err(|_| TestCaseError::fail("query should fit"))?;
            let start=if wire.start==0 {
                prop_assert!(space.saturating_sub(SQL.len()+9)+n>capacity);
                0
            } else {
                prop_assert!(wire.start>=space);
                out[..wire.start].fill(0xff);
                pg::prepend_parse(SQL,&mut out[..wire.start]).map_err(|_|TestCaseError::fail("retry Parse"))?
            };
            prop_assert_eq!(&out[start..wire.end],&fresh[..n]);
        }
    }

    #[test]
    fn v7_bind_fields(data in prop::collection::vec(any::<u8>(),0..=1024)){
        let mut buf=[0;1200];
        let Ok(n)=pg::query("SELECT $1::bytea",&[&data],&mut buf) else {
            return Err(TestCaseError::fail("valid query rejected"));
        };
        let parse_len=pg::packet_size(&buf[..n],n).map_err(|_|TestCaseError::fail("Parse size"))?;
        let mut reused=[0;1200];
        let m=pg::rebind(&[&data],&mut reused).map_err(|_|TestCaseError::fail("Bind rejected"))?;
        prop_assert_eq!(&reused[..m],&buf[parse_len..n]);
        let mut prefix=[0;64];
        let start=pg::prepend_parse("SELECT $1::bytea",&mut prefix).map_err(|_|TestCaseError::fail("Parse rejected"))?;
        prop_assert_eq!(&prefix[start..],&buf[..parse_len]);
        prop_assert_eq!(pg::prepend_parse("SELECT $1::bytea",&mut prefix[..parse_len-1]),Err(pg::Error::Capacity));
        prop_assert_eq!(pg::rebind(&[&data],&mut reused[..m-1]),Err(pg::Error::Capacity));
        let mut bytes=&buf[..n];
        for tag in b"PBES"{
            prop_assert_eq!(bytes.first(),Some(tag));
            let Ok(size)=pg::packet_size(bytes,bytes.len()) else {
                return Err(TestCaseError::fail("invalid packet size"));
            };
            if *tag==b'B' {
                // Strip tag, length, unnamed portal/statement, parameter format
                // and result format. Bind values have DataRow's length layout.
                prop_assert_eq!(pg::fields::<1>(&bytes[11..size-4]),Ok([data.as_slice()]));
            }
            bytes=&bytes[size..];
        }
        prop_assert!(bytes.is_empty());
        prop_assert_eq!(pg::query("SELECT $1::bytea",&[&data],&mut buf[..n-1]),Err(pg::Error::Capacity));
    }

    #[test]
    fn p16_only_sync_commits(events in prop::collection::vec(0..8usize,0..24),reuse in any::<bool>()){
        let mut state=if reuse {Response::Bind} else {Response::Parse};
        let mut valid=usize::from(reuse);
        let mut failed=false;
        for i in events{
            let packet=match i { 5=>b"E\0\0\0\x05\0".as_slice(),6=>b"N\0\0\0\x05\0",7=>b"Z\0\0\0\x05T",_=>SEQUENCE[i]};
            let result=state.accept(packet);
            if i==5 {failed=true;}
            if i==6 || i==5 {prop_assert_eq!(result,Ok(Event::More));continue;}
            if failed && i==4 {prop_assert_eq!(result,Ok(Event::Aborted));break;}
            if failed || i!=valid {prop_assert!(result.is_err());break;}
            if i==4 {prop_assert_eq!(result,Ok(Event::Committed));break;}
            prop_assert!(matches!(result,Ok(Event::More|Event::Row(_))));
            valid+=1;
        }
    }

    #[test]
    fn declare_name_and_count(name in "[a-zA-Z0-9_]{0,255}",ready in any::<u32>(),flags in 0u8..32){
        let size=u8::try_from(name.len())?;
        let mut method=vec![0,50,0,10,0,0,size];
        method.extend_from_slice(name.as_bytes());
        method.extend_from_slice(&[flags,0,0,0,0]);
        let Ok(request)=queue::decode(&method) else {return Err(TestCaseError::fail("valid declare rejected"));};
        prop_assert_eq!(request.name,name.as_bytes());
        prop_assert_eq!(request.exclusive,flags&4!=0);
        prop_assert_eq!(request.no_wait,flags&16!=0);
        let mut out=[0;300];
        let n=queue::declare_ok(1,request.name,ready,&mut out)?;
        let Some((frame,[]))=Frame::decode(&out[..n],4096)? else{return Err(TestCaseError::fail("invalid declare-ok"));};
        prop_assert_eq!(&frame.payload[..5],&[0,50,0,11,size]);
        prop_assert_eq!(&frame.payload[5..5+name.len()],name.as_bytes());
        prop_assert_eq!(&frame.payload[5+name.len()..9+name.len()],&ready.to_be_bytes());
    }
}

#[test]
fn p16_deferred_error_overrides_command_complete() {
    let mut response = Response::Parse;
    for packet in &SEQUENCE[..4] {
        assert!(matches!(
            response.accept(packet),
            Ok(Event::More | Event::Row(_))
        ));
    }
    assert_eq!(response.accept(b"E\0\0\0\x05\0"), Ok(Event::More));
    assert_eq!(response.accept(SEQUENCE[4]), Ok(Event::Aborted));
    assert!(response.accept(SEQUENCE[4]).is_err());
}

#[test]
fn i2_invalid_lengths() {
    assert!(pg::packet_size(b"D\xff\xff\xff\xff", 4096).is_err());
    assert!(pg::fields::<1>(b"\0\x01\xff\xff\xff\xff").is_err());
    assert!(pg::fields::<1>(b"\0\x01\0\0\0\x02A").is_err());
}

proptest! {
    #[test]
    fn bounded_targets(entries in prop::collection::vec((1u8..=30,any::<bool>()),0..=96)){
        let mut entries=entries;
        entries.sort_unstable();
        let mut rows=Vec::new();
        let mut expected=Vec::new();
        for (q,yes) in entries{
            let id=i64::from(q);
            rows.extend_from_slice(&id.to_be_bytes());
            rows.extend_from_slice(&[0,1,u8::from(yes)]);
            if yes&&expected.last()!=Some(&id){expected.push(id);}
        }
        let mut out=[0;512];
        let mut selection=pg::Targets::default();
        let mut size=None;
        for _ in 0..12{
            size=selection.step(&rows,96,&mut out,|key|key==[1]).ok().flatten();
            if size.is_some(){break}
        }
        prop_assert_eq!(size,Some(20+12*expected.len()));
        prop_assert_eq!(&out[12..16],&i32::try_from(expected.len())?.to_be_bytes());
        for (slot,id) in out[20..].chunks_exact(12).zip(expected){
            prop_assert_eq!(&slot[..4],&8i32.to_be_bytes());
            prop_assert_eq!(&slot[4..],&id.to_be_bytes());
        }
    }

    #[test]
    fn binding_round_trip(exchange in "[a-z]{1,255}",name in "[a-z]{0,255}",
                          key in prop::collection::vec(any::<u8>(),0..=255),bind in any::<bool>()){
        use amqp_sql_protocol::amqp091::topology;
        let mut payload=vec![0,50,0,if bind{20}else{50},0,0];
        for field in [name.as_bytes(),exchange.as_bytes(),&key]{
            payload.push(u8::try_from(field.len())?);
            payload.extend_from_slice(field);
        }
        if bind{payload.push(1);}
        payload.extend_from_slice(&[0;4]);
        let Some(req)=topology::decode(&payload).ok() else{return Err(TestCaseError::fail("valid binding rejected"))};
        prop_assert_eq!(req.exchange,exchange.as_bytes());
        prop_assert_eq!(req.queue,name.as_bytes());
        prop_assert_eq!(req.key,key);
        prop_assert_eq!(req.no_wait,bind);
        prop_assert_eq!(req.reply,[0,50,0,if bind{21}else{51}]);
        payload.pop();
        prop_assert!(topology::decode(&payload).is_err());
    }
}

#[test]
fn targets_fail_closed() {
    let rows = [0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 42];
    let mut out = [0; 32];
    for n in 1..rows.len() {
        assert_eq!(
            pg::Targets::default().step(&rows[..n], 1, &mut out, |_| true),
            Err(pg::Error::Invalid)
        );
    }
    assert_eq!(
        pg::Targets::default().step(&rows, 0, &mut out, |_| true),
        Err(pg::Error::Capacity)
    );
    assert_eq!(
        pg::Targets::default().step(&rows, 1, &mut out[..31], |_| true),
        Err(pg::Error::Capacity)
    );
}

proptest! {
    #[test]
    fn purge_delete_wire(name in "[a-z]{0,255}",delete in any::<bool>(),flags in 0u8..16,count in any::<u32>()){
        let mut payload=vec![0,50,0,if delete{40}else{30},0,0,u8::try_from(name.len())?];
        payload.extend_from_slice(name.as_bytes());
        payload.push(flags);
        for end in 0..payload.len(){prop_assert!(queue::clear(&payload[..end]).is_err());}
        let request=queue::clear(&payload);
        if flags>if delete{7}else{1}{prop_assert_eq!(request,Err(502));return Ok(())}
        let Ok(request)=request else{return Err(TestCaseError::fail("valid clear request rejected"))};
        prop_assert_eq!(request.name,name.as_bytes());
        prop_assert_eq!(request.delete,delete);
        prop_assert_eq!(request.no_wait(),flags & if delete{4}else{1} != 0);
        let mut out=[0;16];
        let n=queue::cleared(1,delete,count,&mut out)?;
        let Some((frame,[]))=Frame::decode(&out[..n],4096)? else{return Err(TestCaseError::fail("missing reply"))};
        prop_assert_eq!(&frame.payload[..4],&[0,50,0,if delete{41}else{31}]);
        prop_assert_eq!(&frame.payload[4..],&count.to_be_bytes());
    }
}

proptest! {
    #[test]
    fn exchange_binding_wire(dest in "[a-z]{1,255}",src in "[a-z]{1,255}",
        key in prop::collection::vec(any::<u8>(),0..=255),bind in any::<bool>(),nowait in any::<bool>()){
        use amqp_sql_protocol::amqp091::topology;
        let mut payload=vec![0,40,0,if bind{30}else{40},0,0];
        for field in [dest.as_bytes(),src.as_bytes(),&key]{
            payload.push(u8::try_from(field.len())?);
            payload.extend_from_slice(field);
        }
        payload.extend_from_slice(&[u8::from(nowait),0,0,0,0]);
        let request=topology::decode(&payload).map_err(|_|TestCaseError::fail("exchange binding"))?;
        prop_assert_eq!(request.reply,[0,40,0,if bind{31}else{51}]);
        prop_assert_eq!(request.no_wait,nowait);
        prop_assert_eq!(request.exchange,src.as_bytes());
        prop_assert_eq!(request.queue,dest.as_bytes());
        prop_assert_eq!(request.key,key);
        payload.pop();
        prop_assert!(topology::decode(&payload).is_err());
    }

    #[test]
    fn graph_matches_transitive_closure(edges in prop::collection::vec((0usize..8,0usize..8,any::<bool>()),0..96), alternates in prop::array::uniform8(0usize..9), queues in any::<[bool;8]>()){
        let mut reachable=[false;8];
        reachable[0]=true;
        let mut effective=edges.clone();
        for (src,&target) in alternates.iter().enumerate(){
            if target>0 && !queues[src] && !edges.iter().any(|&(from,_,enabled)|from==src && enabled){
                effective.push((src,target-1,true));
            }
        }
        for _ in 0..8 {
            for &(a,b,enabled) in &effective {
                reachable[b] |= reachable[a] && enabled;
            }
        }
        let mut rows=vec![Vec::new();8];
        for (src,row) in rows.iter_mut().enumerate(){
            for dest in (0..8).rev(){
                for &(_,_,enabled) in edges.iter().filter(|(a,b,_)|*a==src && *b==dest) {
                    row.extend_from_slice(&(-i64::try_from(dest+1)?).to_be_bytes());
                    row.extend_from_slice(&[0,1,u8::from(enabled)]);
                }
            }
            row.extend_from_slice(&i64::try_from(src+1)?.to_be_bytes());
            row.extend_from_slice(&[0,1,u8::from(queues[src])]);
        }
        let mut graph=pg::Graph::default();
        let mut fifo=[0;20+24*8];
        let mut out=[0;20+12*8];
        let mut id=1i64;
        let mut visited=[false;8];
        for _ in 0..24 {
            let src=usize::try_from(id-1)?;
            graph.alternate(i64::try_from(alternates[src])?).map_err(|_|TestCaseError::fail("alternate"))?;
            let step=graph.step((id,77),&rows[src],104,&mut out,&mut fifo,|key|key==[1])
                .map_err(|_|TestCaseError::fail("graph rejected"))?;
            if step==pg::Progress::More { continue; }
            prop_assert!(!visited[src]);
            visited[src]=true;
            match step {
                pg::Progress::Lookup(next)=>id=next,
                pg::Progress::Done{queues:n,versions}=>{
                    prop_assert_eq!(reachable,visited);
                    let count=visited.iter().filter(|v|**v).count();
                    prop_assert_eq!(n,20+12*visited.iter().zip(queues).filter(|(seen,bound)| **seen && *bound).count());
                    prop_assert_eq!(versions,20+24*count);
                    let mut output=out[20..n].chunks_exact(12);
                    for v in fifo[20..versions].chunks_exact(24){
                        if queues[usize::from(v[11])-1]{
                            prop_assert_eq!(output.next(),Some(&v[..12]));
                        }
                        prop_assert_eq!(&v[16..],&77i64.to_be_bytes());
                    }
                    return Ok(());
                }
                pg::Progress::More=>return Err(TestCaseError::fail("unexpected step")),
            }
        }
        prop_assert!(false, "walk exceeded bound");
    }
}

#[test]
fn graph_rejects_truncation_overflow_and_wrong_source() {
    let mut fifo = [0; 68];
    let mut queues = [0; 32];
    let mut edge = [0; 10];
    edge[..8].copy_from_slice(&(-2i64).to_be_bytes());
    for end in 1..10 {
        assert_eq!(
            pg::Graph::default().step((1, 1), &edge[..end], 2, &mut queues, &mut fifo, |_| true),
            Err(pg::Error::Invalid)
        );
    }
    assert_eq!(
        pg::Graph::default().step((1, 1), &edge, 2, &mut queues, &mut fifo[..67], |_| true),
        Err(pg::Error::Capacity)
    );
    let mut graph = pg::Graph::default();
    assert_eq!(
        graph.step((1, 1), &edge, 2, &mut queues, &mut fifo, |_| true),
        Ok(pg::Progress::Lookup(2))
    );
    assert_eq!(
        graph.step((3, 1), &[], 2, &mut queues, &mut fifo, |_| true),
        Err(pg::Error::Invalid)
    );
}

#[test]
fn graph_depth_and_batch_budget() -> Result<(), pg::Error> {
    // At full capacity every exchange has eight parallel edges to the next
    // exchange. Closing the cycle requires no extra lookup or FIFO entry.
    const N: usize = 1024;
    let mut fifo = vec![0; 20 + 24 * N];
    let mut queues = [0; 20];
    let mut graph = pg::Graph::default();
    for id in 1i64..=1024 {
        let next = id % 1024 + 1;
        let mut rows = [0; 80];
        for row in rows.chunks_exact_mut(10) {
            row[..8].copy_from_slice(&(-next).to_be_bytes());
        }
        let step = graph.step((id, 1), &rows, 8192, &mut queues, &mut fifo, |_| true)?;
        if id == 1024 {
            assert_eq!(
                step,
                pg::Progress::Done {
                    queues: 20,
                    versions: fifo.len()
                }
            );
        } else {
            assert_eq!(step, pg::Progress::Lookup(next));
        }
    }
    Ok(())
}

fn declaration(args: &[u8]) -> Vec<u8> {
    let mut method = b"\0\x32\0\x0a\0\0\x01q\x02".to_vec();
    method.extend_from_slice(&u32::try_from(args.len()).unwrap_or_default().to_be_bytes());
    method.extend_from_slice(args);
    method
}

proptest! {
    #[test]
    fn stream_retention(n in 0u64..=10_000_000_000_000, unit in prop::sample::select(vec![b's',b'm',b'h',b'D',b'M',b'Y',b'x']), flags in 0u8..32) {
        let scale = match unit { b's'=>1,b'm'=>60,b'h'=>3600,b'D'=>86400,b'M'=>2_592_000,b'Y'=>31_536_000,_=>0 };
        let duration = format!("{n}");
        let mut args=b"\x0cx-queue-typeS\0\0\0\x06stream\x09x-max-ageS".to_vec();
        args.extend(u32::try_from(duration.len()+1).unwrap_or_default().to_be_bytes());
        args.extend(duration.as_bytes());
        args.push(unit);
        let mut method=declaration(&args);
        method[8]=flags;
        let ms=u128::from(n)*scale*1000;
        let valid=(1..(1u128<<53)).contains(&ms) && (flags&1!=0 || flags&0b1110==2);
        let parsed=queue::decode(&method);
        prop_assert_eq!(parsed.is_ok(),valid);
        if let Ok(d)=parsed {
            prop_assert!(d.stream && !d.quorum && d.explicit_type);
            prop_assert_eq!(d.max_age_ms,i64::try_from(ms).ok());
        }
    }

    #[test]
    fn queue_type_and_durability(flags in 0u8..32) {
        let mut method=declaration(b"\x0cx-queue-typeS\0\0\0\x06quorum");
        method[8]=flags;
        let expected=if flags&1!=0 || flags&0b1110==2 {Ok(true)}else{Err(406)};
        prop_assert_eq!(queue::decode(&method).map(|d| d.quorum),expected);
    }

    #[test]
    fn queue_limit_arguments(expires in 1i64..=amqp_sql_protocol::amqp091::publish::MAX_TTL_MS,ttl in 0i64..=amqp_sql_protocol::amqp091::publish::MAX_TTL_MS,count in any::<u32>(),bytes in 0i64..=i64::MAX,priority in 1u8..=255,retries in -1i32..=i32::MAX,single in any::<bool>(),reject in any::<bool>(),reverse in any::<bool>()){
        let mut length=b"\x0cx-max-lengthi".to_vec();
        length.extend_from_slice(&count.to_be_bytes());
        let mut size=b"\x12x-max-length-bytesL".to_vec();
        size.extend_from_slice(&bytes.to_be_bytes());
        let overflow:&[u8]=if reject{b"\x0ax-overflowS\0\0\0\x0ereject-publish"}else{b"\x0ax-overflowS\0\0\0\x09drop-head"};
        let mut lifetime=b"\x0dx-message-ttlL".to_vec();
        lifetime.extend_from_slice(&ttl.to_be_bytes());
        let mut idle=b"\x09x-expiresL".to_vec();
        idle.extend_from_slice(&expires.to_be_bytes());
        let mut active=b"\x18x-single-active-consumert".to_vec();
        active.push(u8::from(single));
        let mut rank=b"\x0ex-max-priorityB".to_vec();
        rank.push(priority);
        let mut limit=b"\x10x-delivery-limitI".to_vec();
        limit.extend_from_slice(&retries.to_be_bytes());
        let dlx=b"\x16x-dead-letter-exchangeS\0\0\0\0";
        let key=b"\x19x-dead-letter-routing-keyS\0\0\0\x04sink";
        let mut timeout=b"\x12x-consumer-timeouti".to_vec();
        let ms=count.max(1);
        timeout.extend_from_slice(&ms.to_be_bytes());
        let kind=b"\x0cx-queue-typeS\0\0\0\x06quorum";
        let mut fields=[kind.as_slice(),timeout.as_slice(),dlx.as_slice(),key.as_slice(),length.as_slice(),size.as_slice(),overflow,lifetime.as_slice(),idle.as_slice(),active.as_slice(),rank.as_slice(),limit.as_slice()];
        if reverse{fields.reverse()}
        let method=declaration(&fields.concat());
        let Ok(d)=queue::decode(&method) else{return Err(TestCaseError::fail("valid queue limits rejected"))};
        prop_assert!(d.quorum);
        prop_assert_eq!(d.consumer_timeout,Some(ms));
        prop_assert_eq!(d.dead_exchange,Some(b"".as_slice()));
        prop_assert_eq!(d.dead_key,Some(b"sink".as_slice()));
        prop_assert_eq!(queue::decode(&declaration(key)).err(),Some(406));
        prop_assert_eq!(queue::decode(&declaration(&[dlx.as_slice(),dlx.as_slice()].concat())).err(),Some(406));
        prop_assert_eq!(d.max_length,Some(i64::from(count)));
        prop_assert_eq!(d.max_bytes,Some(bytes));
        prop_assert_eq!(d.message_ttl,Some(ttl));
        prop_assert_eq!(d.delivery_limit,Some(retries));
        let duplicate=declaration(&[limit.as_slice(),limit.as_slice()].concat());
        prop_assert_eq!(queue::decode(&duplicate),Err(406));
        prop_assert_eq!(d.max_priority,Some(priority));
        let duplicate=declaration(&[rank.as_slice(),rank.as_slice()].concat());
        prop_assert_eq!(queue::decode(&duplicate),Err(406));
        prop_assert_eq!(d.single_active,Some(single));
        prop_assert_eq!(d.expires,Some(expires));
        prop_assert_eq!(d.reject_publish,Some(reject));
        for n in 0..method.len(){
            prop_assert!(queue::decode(&method[..n]).is_err());
        }
        let both=declaration(&[active.as_slice(),active.as_slice()].concat());
        prop_assert_eq!(queue::decode(&both),Err(406));
        let repeated=declaration(&[idle.as_slice(),idle.as_slice()].concat());
        prop_assert_eq!(queue::decode(&repeated),Err(406));
        let duplicate=declaration(&[length.as_slice(),length.as_slice()].concat());
        prop_assert_eq!(queue::decode(&duplicate),Err(406));
    }
}

#[test]
fn single_active_boolean_domain() {
    for value in 0..=u8::MAX {
        let mut arg = b"\x18x-single-active-consumert".to_vec();
        arg.push(value);
        let expected = match value {
            0 | 1 => Ok(Some(value == 1)),
            _ => Err(406),
        };
        assert_eq!(
            queue::decode(&declaration(&arg)).map(|d| d.single_active),
            expected
        );
    }
    assert_eq!(
        queue::decode(&declaration(&[])).map(|d| d.single_active),
        Ok(None)
    );
}

#[test]
fn declare_integer_domains() {
    for (wire, expected) in [
        (&b"b\x7f"[..], Some(127)),
        (b"b\x80", None),
        (b"B\xff", Some(255)),
        (b"s\x7f\xff", Some(32767)),
        (b"s\x80\0", None),
        (b"u\xff\xff", Some(65535)),
        (b"I\x7f\xff\xff\xff", Some(i64::from(i32::MAX))),
        (b"I\xff\xff\xff\xff", None),
        (b"i\xff\xff\xff\xff", Some(i64::from(u32::MAX))),
        (b"l\x80\0\0\0\0\0\0\0", None),
        (b"L\x7f\xff\xff\xff\xff\xff\xff\xff", Some(i64::MAX)),
        (b"t\x01", None),
        (b"S\0\0\0\x011", None),
        (b"V", None),
    ] {
        let method = declaration(&[&b"\x0cx-max-length"[..], wire].concat());
        assert_eq!(
            queue::decode(&method).map(|d| d.max_length),
            expected.map(Some).ok_or(406)
        );
    }
}

#[test]
fn idle_duration_domain() {
    for ms in [-1, 0, 1, (1i64 << 53) - 1, 1i64 << 53, i64::MAX] {
        let mut arg = b"\x09x-expiresL".to_vec();
        arg.extend_from_slice(&ms.to_be_bytes());
        let expected = if (1..(1i64 << 53)).contains(&ms) {
            Ok(Some(ms))
        } else {
            Err(406)
        };
        assert_eq!(
            queue::decode(&declaration(&arg)).map(|d| d.expires),
            expected
        );
    }
}

#[test]
fn multi_key_graph_yields_and_resumes() -> Result<(), pg::Error> {
    let mut rows = [0; 80];
    for (id, row) in (1i64..=8).zip(rows.chunks_exact_mut(10)) {
        row[..8].copy_from_slice(&id.to_be_bytes());
    }
    for (keys, turns) in [(1, 1), (2, 2), (4, 4), (8, 8), (17, 8)] {
        let mut fifo = [0; 44];
        let mut queues = [0; 116];
        let mut graph = pg::Graph::default();
        graph.key_count(keys);
        for turn in 1..=turns {
            let step = graph.step((1, 1), &rows, 8, &mut queues, &mut fifo, |_| true)?;
            if turn == turns {
                assert_eq!(
                    step,
                    pg::Progress::Done {
                        queues: 116,
                        versions: 44
                    }
                );
            } else {
                assert_eq!(step, pg::Progress::More);
            }
        }
        for (id, record) in (1i64..=8).zip(queues[20..].chunks_exact(12)) {
            assert_eq!(record[4..], id.to_be_bytes());
        }
    }
    Ok(())
}

#[test]
fn routing_key_array_capacity() -> Result<(), pg::Error> {
    let mut out = vec![0; pg::KEY_BYTES];
    let key = &[b'x'; 255][..];
    assert_eq!(
        pg::routing_keys(core::iter::repeat_n(key, 17), true, &mut out)?.len(),
        pg::KEY_BYTES
    );
    for keys in [0, 18] {
        assert_eq!(
            pg::routing_keys(core::iter::repeat_n(key, keys), false, &mut out),
            Err(pg::Error::Invalid)
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn unknown_exchange_kind(kind in "unknown-[a-z]{0,247}", passive in any::<bool>()) {
        use amqp_sql_protocol::amqp091::topology;
        let mut method = b"\0(\0\n\0\0\x01x".to_vec();
        method.push(u8::try_from(kind.len())?);
        method.extend_from_slice(kind.as_bytes());
        method.extend_from_slice(&[u8::from(passive), 0, 0, 0, 0]);
        let result = topology::decode(&method);
        if passive {
            prop_assert_eq!(result.map(|req| req.kind), Ok(kind.as_bytes()));
        } else {
            prop_assert_eq!(result, Err(406));
        }
    }

    #[test]
    fn alternate_argument(target in prop::collection::vec(1u8..=127,0..260), repeat in any::<bool>()) {
        use amqp_sql_protocol::amqp091::topology;
        let mut field = b"\x12alternate-exchangeS".to_vec();
        field.extend_from_slice(&u32::try_from(target.len())?.to_be_bytes());
        field.extend_from_slice(&target);
        if repeat { field.extend_from_within(..); }
        let mut method = b"\0(\0\n\0\0\x01x\x06direct\x02".to_vec();
        method.extend_from_slice(&u32::try_from(field.len())?.to_be_bytes());
        method.extend_from_slice(&field);
        if repeat || !(1..=255).contains(&target.len()) {
            prop_assert_eq!(topology::decode(&method),Err(406));
        } else {
            let req = topology::decode(&method).map_err(|_|TestCaseError::fail("valid alternate"))?;
            prop_assert_eq!(req.arguments, target);
            for end in 0..method.len() {
                prop_assert!(topology::decode(&method[..end]).is_err());
            }
        }
    }
}

#[test]
fn alternate_continuation_and_capacity() -> Result<(), pg::Error> {
    let mut fifo = [0; 44];
    let mut out = [0; 20];
    let mut graph = pg::Graph::default();
    assert_eq!(graph.alternate(-1), Err(pg::Error::Invalid));
    graph.alternate(2)?;
    let mut edge = [0; 10];
    edge[7] = 1;
    let rows = edge.repeat(9);
    assert_eq!(
        graph.step((1, 1), &rows, 9, &mut out, &mut fifo, |_| false)?,
        pg::Progress::More
    );
    assert_eq!(graph.alternate(3), Err(pg::Error::Invalid));
    graph.alternate(2)?;
    assert_eq!(
        graph.step((1, 1), &rows, 9, &mut out, &mut fifo, |_| false),
        Err(pg::Error::Capacity)
    );
    Ok(())
}

#[test]
fn ranked_integer_domain() {
    for number in -1i32..=256 {
        let mut field = b"\x0ex-max-priorityI".to_vec();
        field.extend_from_slice(&number.to_be_bytes());
        let expected = u8::try_from(number)
            .ok()
            .filter(|n| *n > 0)
            .map(Some)
            .ok_or(406);
        assert_eq!(
            queue::decode(&declaration(&field)).map(|d| d.max_priority),
            expected
        );
    }
    let mut field = b"\x0ex-max-priorityd".to_vec();
    field.extend_from_slice(&2.5f64.to_be_bytes());
    assert_eq!(queue::decode(&declaration(&field)), Err(406));
}

proptest! {
    #[test]
    fn replace_staged_outcomes(count in 1usize..=pg::MAX_BATCH, cursor in any::<usize>(),
        value in prop::collection::vec(any::<u8>(),0..=274)) {
        let mut batch=pg::Batch::default();
        let mut arena=[0;16384];
        let mut query=[0;512];
        let mut expected=Vec::new();
        let index=cursor%count;
        let old=vec![0;value.len()];
        for i in 0..count {
            let first=i.to_be_bytes();
            let n=pg::query("SELECT $1,$2",&[&first,&old],&mut query).map_err(|_|TestCaseError::fail("staged parameter"))?;
            batch.append(&mut arena,&query[..n]).map_err(|_|TestCaseError::fail("staged parameter"))?;
            let last=if i==index {&value}else{&old};
            let n=pg::query("SELECT $1,$2",&[&first,last],&mut query).map_err(|_|TestCaseError::fail("staged parameter"))?;
            expected.truncate(expected.len().saturating_sub(5));
            expected.extend_from_slice(&query[..n]);
        }
        let original=arena;
        prop_assert!(batch.replace_last::<2>(&mut arena,count,&value).is_err());
        prop_assert!(batch.replace_last::<3>(&mut arena,index,&value).is_err());
        prop_assert!(batch.replace_last::<2>(&mut arena,index,&[0;275]).is_err());
        prop_assert_eq!(&arena[..],&original[..]);
        batch.replace_last::<2>(&mut arena,index,&value).map_err(|_|TestCaseError::fail("staged parameter"))?;
        prop_assert_eq!(&arena[..batch.bytes()],&expected);
        prop_assert_eq!(batch.parameters::<2>(&arena,index).map_err(|_|TestCaseError::fail("staged parameter"))?[1],&value);
    }

    #[test]
    fn one_sync_per_batch(items in prop::collection::vec(prop::collection::vec(any::<u8>(),0..=64),1..40), capacity in 0..5000usize) {
        let mut batch=pg::Batch::default();
        let mut out=vec![0;capacity];
        let mut expected=Vec::new();
        let mut count=0;
        for data in items {
            let mut query=[0;200];
            let Ok(n)=pg::query("SELECT $1::bytea",&[&data],&mut query) else { return Err(TestCaseError::fail("encoding")); };
            let start=expected.len().saturating_sub(5);
            let fits=start+n<=capacity && count<pg::MAX_BATCH;
            prop_assert_eq!(batch.append(&mut out,&query[..n]).is_ok(),fits);
            if fits {
                prop_assert_eq!(batch.parameters::<1>(&out,count),Ok([data.as_slice()]));
                prop_assert!(batch.parameters::<1>(&out[..batch.bytes()/2],count).is_err());
                expected.truncate(start);
                expected.extend_from_slice(&query[..n]);
                count+=1;
            }
            prop_assert_eq!(batch.count(),count);
            prop_assert_eq!(&out[..batch.bytes()],&expected);
        }
    }
}

proptest! {
    #[test]
    fn batch_commits_only_after_all_rows(count in 1..=pg::MAX_BATCH, fail in 0..=pg::MAX_BATCH){
        let mut state=Response::Parse;
        let mut pending=count;
        for i in 0..count {
            for packet in &SEQUENCE[..4] {
                match state.accept_batch(packet,pending) {
                    Ok(Event::Row(_)) => pending-=1,
                    Ok(Event::More) => {},
                    _ => return Err(TestCaseError::fail("premature completion")),
                }
            }
            if i==fail {
                prop_assert_eq!(state.accept_batch(b"E\0\0\0\x05\0",pending),Ok(Event::More));
                prop_assert_eq!(state.accept_batch(SEQUENCE[4],pending),Ok(Event::Aborted));
                return Ok(());
            }
            if pending>0 {
                let mut early=state;
                prop_assert!(early.accept_batch(SEQUENCE[4],pending).is_err());
            }
        }
        prop_assert_eq!(state.accept_batch(SEQUENCE[4],pending),Ok(Event::Committed));
    }
}

#[test]
fn queue_type_equivalence_and_conflicts() {
    let classic = b"\x0cx-queue-typeS\0\0\0\x07classic";
    let quorum = b"\x0cx-queue-typeS\0\0\0\x06quorum";
    let default = queue::decode(&declaration(&[])).map(|d| d.quorum);
    assert_eq!(default, Ok(false));
    assert_eq!(
        queue::decode(&declaration(classic)).map(|d| d.quorum),
        default
    );
    for args in [
        [classic.as_slice(), quorum.as_slice()].concat(),
        [
            quorum.as_slice(),
            b"\x0ax-overflowS\0\0\0\x12reject-publish-dlx",
        ]
        .concat(),
        b"\x0cx-queue-typeS\0\0\0\x07unknown".to_vec(),
    ] {
        assert_eq!(queue::decode(&declaration(&args)), Err(406));
    }
}

proptest! {
    #[test]
    fn exchange_extensions_are_order_independent(a in any::<i32>(),b in any::<bool>(),duplicate in any::<bool>(),reverse in any::<bool>()){
        use amqp_sql_protocol::amqp091::{topology,headers};
        let mut first=b"\x03x-aI".to_vec();
        first.extend_from_slice(&a.to_be_bytes());
        let mut second=b"\x03x-bt".to_vec();
        second.push(u8::from(b));
        let mut fields=if reverse{second.clone()}else{first.clone()};
        fields.extend_from_slice(b"\x12alternate-exchangeS\0\0\0\x01z");
        fields.extend_from_slice(if reverse{&first}else{&second});
        fields.extend_from_slice(b"\x04notet");
        fields.push(u8::from(!b));
        if duplicate{fields.extend_from_slice(if reverse{&first}else{b"\x04noteV"});}
        let mut method=b"\0(\0\n\0\0\x01x\x0ex-local-random\x02".to_vec();
        method.extend_from_slice(&u32::try_from(fields.len())?.to_be_bytes());
        method.extend_from_slice(&fields);
        let request=topology::decode(&method).map_err(|_|TestCaseError::fail("valid exchange"))?;
        prop_assert_eq!(request.arguments,b"z");
        let mut out=[0;32];
        let result=headers::exchange_metadata(request.metadata,&mut out);
        if duplicate{prop_assert!(result.is_err());}
        else{
            first.extend_from_slice(&second);
            prop_assert_eq!(result,Ok(first.len()));
            prop_assert_eq!(&out[..first.len()],first.as_slice());
            prop_assert!(headers::exchange_metadata(request.metadata,&mut out[..first.len()-1]).is_err());
        }
    }
}

proptest! {
    #[test]
    fn queue_array_roundtrip(values in prop::collection::vec(prop::option::of(any::<i32>()),0..80)) {
        use amqp_sql_protocol::amqp10::management;
        let mut items=Vec::new();
        for element in values {
            if let Some(n)=element {items.push(b'I');items.extend_from_slice(&n.to_be_bytes());}
            else {items.push(b'V');}
        }
        let mut fields=b"\x01aA".to_vec();
        fields.extend_from_slice(&u32::try_from(items.len())?.to_be_bytes());
        fields.extend_from_slice(&items);
        let method=declaration(&fields);
        if fields.len()>queue::METADATA_BYTES {
            prop_assert_eq!(queue::decode(&method),Err(406));
        }else{
            let d=queue::decode(&method).map_err(|_|TestCaseError::fail("array rejected"))?;
            prop_assert!(!d.management);
            let mut out=[0;queue::METADATA_BYTES];
            let n=d.metadata(&mut out)?;
            prop_assert_eq!(&out[..n],fields.as_slice());
            let mut map=[0;1536];
            let start=management::stored_arguments(&[],false,0,None,None,&mut map)?;
            let len=management::append_metadata(&mut map,start,&fields)?;
            let mut put=include_bytes!("../../../fuzz/corpus/management/queue")[..44].to_vec();
            put.extend_from_slice(&u32::try_from(15+len)?.to_be_bytes());
            put.extend_from_slice(b"\0\0\0\x02\xa1\x09arguments");
            put.extend_from_slice(&map[..len]);
            let mut scratch=[0;4096];
            let request=management::decode(&put,&mut scratch)?;
            let management::Operation::Declare(d)=request.operation else {return Err(TestCaseError::fail("array PUT rejected"));};
            prop_assert!(d.management);
            let n=d.metadata(&mut out)?;
            prop_assert_eq!(&out[..n],fields.as_slice());
        }
    }

    #[test]
    fn queue_metadata_canonical_and_bounded(data in prop::collection::vec(any::<u8>(),0..=260),reverse in any::<bool>(),duplicate in any::<bool>()){
        use amqp_sql_protocol::amqp10::management;
        let mut payload=b"\x01ax".to_vec();
        payload.extend_from_slice(&u32::try_from(data.len())?.to_be_bytes());
        payload.extend_from_slice(&data);
        let placement=b"\x16x-queue-leader-locatorS\0\0\0\x06random";
        let operational=b"\x0ex-max-priorityB\x03";
        let mut fields=vec![payload.as_slice(),operational.as_slice(),placement.as_slice()];
        if reverse{fields.reverse();}
        if duplicate{fields.push(payload.as_slice());}
        let request=declaration(&fields.concat());
        let expected=[payload.as_slice(),placement.as_slice()].concat();
        if duplicate || expected.len()>queue::METADATA_BYTES {
            prop_assert_eq!(queue::decode(&request),Err(406));
        }else{
            let d=queue::decode(&request).map_err(|_|TestCaseError::fail("valid queue metadata rejected"))?;
            prop_assert_eq!(d.max_priority,Some(3));
            let mut out=[0;queue::METADATA_BYTES];
            let n=d.metadata(&mut out)?;
            prop_assert_eq!(&out[..n],expected.as_slice());
            prop_assert!(d.metadata(&mut out[..n-1]).is_err());
            let mut map=[0;1536];
            let start=management::stored_arguments(&[0,3],false,0,None,None,&mut map)?;
            let len=management::append_metadata(&mut map,start,&expected)?;
            let mut scratch=[0;4096];
            let mut req=management::decode(include_bytes!("../../../fuzz/corpus/management/get"),&mut scratch)?;
            req.inspected(&map[..len])?;
            prop_assert!(req.response(200,0,0,0,&mut [0;3800]).is_ok());
        }
    }
}

#[test]
fn stored_queue_metadata_rejects_bad_fields() -> Result<(), amqp_sql_protocol::amqp10::Error> {
    use amqp_sql_protocol::amqp10::management;
    for table in [
        b"\x01zt\x01\x01at\0".as_slice(),
        b"\x01at\x01\x01at\0",
        b"\x01at\x02",
        b"\x01aS\0\0\0\x01\xff",
        b"\x01aF\0\0\0\0",
        b"\x01aA\0\0\0\x05A\0\0\0\0",
        b"\x01aA\0\0\0\x02t\x02",
        b"\x01aA\0\0\0\x02I\0",
        b"\x01aA\0\0\0\x06S\0\0\0\x01\xff",
        b"\x0ex-max-priorityB\x01",
        b"\x01ax\xff\xff\xff\xff",
    ] {
        let mut out = [0; 1536];
        let n = management::stored_arguments(&[], false, 0, None, None, &mut out)?;
        assert!(management::append_metadata(&mut out, n, table).is_err());
    }
    Ok(())
}

proptest! {
    #[test]
    fn staged_settlement_reservations(ops in prop::collection::vec((0u8..=17,any::<bool>()),1..45), capacity in 0..4000usize) {
        let mut batch=pg::Batch::default();
        let mut out=vec![0;capacity];
        let mut pending=[true;17];
        let mut query=[0;200];
        let Ok(n)=pg::query("SELECT 1",&[],&mut query) else {return Err(TestCaseError::fail("encoding"));};
        let mut reserved=0;
        for (tag,multiple) in ops {
            let previous=out.clone();
            let start=batch.bytes().saturating_sub(5);
            let publish=tag==17;
            let extra=if publish {0} else {8};
            let valid=publish || (if tag==0 {multiple} else {pending[usize::from(tag)]});
            let fits=start+n+reserved+extra<=capacity && batch.count()<pg::MAX_BATCH;
            let result=if publish {batch.append(&mut out,&query[..n])}
                else {batch.append_delivery(&mut out,&query[..n],i64::from(tag),multiple,16)};
            if !valid {
                prop_assert_eq!(result,Err(pg::Error::Invalid));
            } else if !fits {
                prop_assert_eq!(result,Err(pg::Error::Capacity));
            } else {
                prop_assert_eq!(result,Ok(()));
                prop_assert_eq!(batch.bytes(),start+n);
                prop_assert_eq!(&out[start..batch.bytes()],&query[..n]);
                reserved+=extra;
                if !publish {
                    if multiple {
                        let last=if tag==0 {16} else {usize::from(tag)};
                        pending[..=last].fill(false);
                    } else {pending[usize::from(tag)]=false;}
                }
            }
            let Some(held)=batch.reservations(&out) else {return Err(TestCaseError::fail("reservation bounds"));};
            prop_assert_eq!(held.len()*8,reserved);
            let mut array=[0;20+12*pg::MAX_BATCH];
            prop_assert_eq!(pg::Batch::held_array(held,&mut array),Ok(20+12*held.len()));
            for (i,bytes) in held.iter().enumerate(){
                prop_assert_eq!(&array[24+12*i..32+12*i],bytes);
            }
            if result.is_err() {prop_assert_eq!(&out,&previous);}
        }
    }
}

proptest! {
    #[test]
    fn declaration_line_breaks(input in prop::collection::vec(prop_oneof![Just(b'\r'), Just(b'\n'), any::<u8>()],0..260)) {
        let expected: Vec<_> = input.iter().copied().filter(|b| !matches!(b,b'\r'|b'\n')).collect();
        let mut scratch=[0;255];
        let result=amqp_sql_protocol::amqp091::topology::declared_name(&input,&mut scratch);
        if input.len()>255 || (!input.is_empty() && expected.is_empty()) {
            prop_assert_eq!(result,Err(406));
        } else {
            prop_assert_eq!(result,Ok(expected.as_slice()));
        }
    }
}

proptest! {
    #[test]
    fn modulus_buckets(length in 0u8..=255, count in 1u8..=255) {
        let key = (0..length).collect::<Vec<_>>();
        let mut rows = Vec::new();
        for n in 1..=count {
            rows.extend_from_slice(&(i64::from(n)).to_be_bytes());
            rows.extend_from_slice(&[0,0]);
        }
        let keys = [key.as_slice()].into_iter();
        let oracle = include_bytes!("../src/postgres/phash2.bin");
        let hash = u32::from_be_bytes(oracle.as_chunks::<4>().0[usize::from(length)]);
        let start = (hash as usize % usize::from(count))*10;
        prop_assert_eq!(pg::modulus_target(&rows,keys.clone(),255),Ok(&rows[start..start+10]));
        prop_assert_eq!(pg::modulus_target(&rows,keys.clone(),u32::from(count)-1), Err(pg::Error::Capacity));
        prop_assert_eq!(pg::modulus_target(&rows[1..],keys.clone(),255),Err(pg::Error::Invalid));
        rows[start+9]=1;
        prop_assert_eq!(pg::modulus_target(&rows,keys,255),Err(pg::Error::Invalid));
    }
}

#[test]
fn modulus_bounds() {
    let pick = |keys: &[&[u8]]| pg::modulus_target(&[], keys.iter().copied(), 0);
    assert_eq!(pick(&[]), Err(pg::Error::Invalid));
    assert_eq!(pick(&[&[0; 256]]), Err(pg::Error::Invalid));
    assert_eq!(pick(&[b"".as_slice(); 18]), Err(pg::Error::Invalid));
    assert_eq!(pick(&[&[255; 255][..]; 17]), Ok(&[][..]));
}

proptest! {
    #[test]
    fn reserved_letters(ids in prop::collection::vec(1i64..=i64::MAX,0..=pg::MAX_BATCH+1),
                        malformed in prop::collection::vec(any::<i64>(),0..=5)) {
        let mut ordered=ids;
        ordered.sort_unstable();
        for values in [ordered,malformed] {
            let bytes=values.iter().flat_map(|id| id.to_be_bytes()).collect::<Vec<_>>();
            let valid=values.len()<=pg::MAX_BATCH && values.iter().all(|id| *id>0)
                && values.windows(2).all(|pair|pair[0]<pair[1]);
            prop_assert_eq!(pg::letter_ids(&bytes).is_ok(),valid);
            if !bytes.is_empty(){
                prop_assert_eq!(pg::letter_ids(&bytes[1..]), Err(pg::Error::Invalid));
            }
        }
        prop_assert!(pg::letter_ids(&[1;16]).is_err());
    }
}

proptest! {
    #[test]
    fn bounded_storage_observation(
        sources in 0u32..=4096,
        extra in 0u8..3,
        per_source in 0u64..=9,
        bytes in 0i64..=i64::MAX,
        queues in 0u32..=4097,
        negative in prop::option::of(0usize..10),
        cut in 0usize..122
    ) {
        let count = u64::from(sources) + u64::from(extra);
        let parked = count * per_source;
        let size = if parked == 0 {0} else {bytes};
        let values = [i64::from(queues),1,2,3,4,5,6,i64::try_from(count)?,i64::try_from(parked)?,size];
        let mut row = 10u16.to_be_bytes().to_vec();
        for (i,n) in values.into_iter().enumerate() {
            row.extend_from_slice(&8i32.to_be_bytes());
            row.extend_from_slice(&if negative == Some(i) {-1} else {n}.to_be_bytes());
        }
        let decoded = pg::storage_sample(&row,4096,sources);
        let valid = extra <= 1 && queues <= 4096 && negative.is_none() && parked <= count*8;
        prop_assert_eq!(decoded.is_ok(),valid);
        if let Ok(sample) = decoded {
            prop_assert_eq!(sample.storage,[u64::from(queues),1,2,3,4,5,6]);
            prop_assert_eq!(sample.durable,(extra == 0).then_some([count,parked,u64::try_from(size)?]));
        }
        prop_assert!(pg::storage_sample(&row[..cut],4096,sources).is_err());
        row.push(0);
        prop_assert!(pg::storage_sample(&row,4096,sources).is_err());
    }
}

#[test]
fn parked_bytes_require_a_delivery() {
    let mut row = *include_bytes!("../../../fuzz/corpus/postgres/observation");
    row[102..110].fill(0);
    assert_eq!(pg::storage_sample(&row, 10, 3), Err(pg::Error::Invalid));
    row[114..].fill(0);
    assert!(pg::storage_sample(&row, 10, 3).is_ok());
}
