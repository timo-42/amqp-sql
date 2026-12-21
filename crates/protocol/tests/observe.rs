//! HTTP framing, response limits and cumulative histogram accounting.
#![allow(
    clippy::indexing_slicing,
    clippy::disallowed_macros,
    clippy::disallowed_types
)]
use amqp_sql_protocol::observe::{
    Capacity, MAX_REPLY, MAX_REQUEST, Path, Request, Snapshot, reply, request,
};
use proptest::prelude::*;
#[test]
fn rejects_bodies_smuggling_and_missing_host() {
    for headers in [
        "",
        "Host: a\r\nHost: b\r\n",
        "Host: a\r\nContent-Length: 1\r\n",
        "Host: a\r\nTransfer-Encoding: chunked\r\n",
        "Host: a\r\nUpgrade: h2c\r\n",
        "Host: a\r\n\nX: bad\r\n",
        "Host: a\r\n\r\nGET /metrics HTTP/1.0\r\n",
    ] {
        let req = format!("GET /metrics HTTP/1.1\r\n{headers}\r\n");
        assert_eq!(request(req.as_bytes(), 0).map(|r| r.path), Some(Path::Bad));
    }
    assert_eq!(
        request(&[0; MAX_REQUEST], 0).map(|r| r.path),
        Some(Path::Bad)
    );
}
proptest! {
    #[test]
    fn fragmented(head in any::<bool>(),value in "[a-z]{0,80}",step in 1usize..100){
        let method=if head{"HEAD"}else{"GET"};
        let req=format!("{method} /metrics HTTP/1.1\r\nhOst: a\r\nX: {value}\r\n\r\n");
        let mut previous=0;
        for end in (1..req.len()).step_by(step){
            prop_assert!(request(&req.as_bytes()[..end],previous).is_none());
            previous=end;
        }
        prop_assert_eq!(request(req.as_bytes(),previous),Some(Request{head,path:Path::Metrics}));
    }

    #[test]
    fn render(counts in any::<[u64;7]>(),sum_ns in any::<u64>(),storage in any::<[u64;7]>(),durable in any::<Option<[u64;3]>>()){
        let mut bytes=[0;MAX_REPLY];
        let mut req=Request{head:false,path:Path::Metrics};
        let stats=Snapshot{logs_dropped:counts[3],notify_errors:counts[2],duration:counts,sum_ns,buffer_pressure:true,database_pressure:counts[0]%2==1,pressure_events:sum_ns,blocked:counts[0],credit_withheld:counts[1],storage:Some(storage),durable,..Snapshot::default()};
        let n=reply(req,&stats,&mut bytes).unwrap_or_default();
        prop_assert!(n>0);
        let text=core::str::from_utf8(&bytes[..n])?;
        let (header,body)=text.split_once("\r\n\r\n").ok_or(TestCaseError::fail("missing header"))?;
        let len=header.split("Content-Length: ").nth(1).unwrap_or_default().trim().parse::<usize>()?;
        prop_assert_eq!(len,body.len());
        let alarm=format!("amqp_sql_database_pressure {}",counts[0]%2);
        prop_assert!(body.lines().any(|line|line==alarm));
        let drops=format!("amqp_sql_logs_dropped_total {}",counts[3]);
        prop_assert!(body.lines().any(|line|line==drops));
        let notifications=format!("amqp_sql_notification_errors_total {}",counts[2]);
        prop_assert!(body.lines().any(|line|line==notifications));
        let events=format!("amqp_sql_message_buffer_pressure_events_total {sum_ns}");
        prop_assert!(body.lines().any(|line|line==events));
        let blocked=format!("amqp_sql_publishers_blocked_total {}",counts[0]);
        let withheld=format!("amqp_sql_publisher_credit_withheld_total {}",counts[1]);
        prop_assert!(body.lines().any(|line|line==blocked));
        prop_assert!(body.lines().any(|line|line==withheld));
        let pending=format!("amqp_sql_dead_letters_pending {}",storage[5]);
        let oldest=format!("amqp_sql_dead_letter_oldest_age_seconds {}",storage[6]);
        prop_assert!(body.lines().any(|line|line==pending));
        prop_assert!(body.lines().any(|line|line==oldest));
        for (i,key) in ["durable_sources","messages_parked","messages_parked_bytes"].iter().enumerate(){
            let prefix=format!("amqp_sql_{key} ");
            let mut values=body.lines().filter_map(|line|line.strip_prefix(&prefix));
            prop_assert_eq!(values.next().map(str::parse::<u64>).transpose()?,durable.map(|v|v[i]));
            prop_assert!(values.next().is_none());
        }
        let mut total=0u64;
        let mut buckets=body.lines().filter(|l|l.starts_with("amqp_sql_database_request_duration_seconds_bucket"));
        for count in counts{
            total=total.saturating_add(count);
            let value=buckets.next().unwrap_or_default().split_whitespace().last().unwrap_or_default().parse::<u64>()?;
            prop_assert_eq!(value,total);
        }
        prop_assert!(buckets.next().is_none());
        let mut out=[0;MAX_REPLY];
        prop_assert!(reply(req,&stats,&mut out[..n-1]).is_err());
        req.head=true;
        prop_assert_eq!(reply(req,&stats,&mut out),Ok(n-len));
        prop_assert_eq!(&out[..n-len],&bytes[..n-len]);
    }
}

#[test]
fn maximum_decimal_width_fits_worker() -> Result<(), Capacity> {
    let n = u64::MAX;
    let stats = Snapshot {
        turns: n,
        notify_errors: n,
        logs_dropped: n,
        connections: n,
        capacity: n,
        handshakes: n,
        throttled: n,
        auth_failures: n,
        accepted: n,
        refused: n,
        buffers: n,
        pressure_events: n,
        blocked: n,
        credit_withheld: n,
        consumers: n,
        unacked: n,
        online: n,
        idle: n,
        failures: n,
        allocations: n,
        duration: [n; 7],
        sum_ns: n,
        storage: Some([n; 7]),
        durable: Some([n; 3]),
        ..Snapshot::default()
    };
    let mut out = [0; MAX_REPLY];
    let request = Request {
        head: false,
        path: Path::Metrics,
    };
    let size = reply(request, &stats, &mut out)?;
    assert!(out[..size].ends_with(b"\n"));
    assert!(reply(request, &stats, &mut out[..size - 1]).is_err());
    Ok(())
}
