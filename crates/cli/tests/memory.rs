//! Startup budget model against independently decoded JSON.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_core::Limits;
use amqp_sql_runtime::memory_plan;
use proptest::prelude::*;

proptest! {
    #[test]
    fn sizing_model(connections in 1u32..=1024, frame in 4096u32..=1_048_576,
        messages in 1u32..=1024, width in 1u32..=16_777_216, sessions in 1u16..=16,
        postgres in any::<bool>(), metrics in any::<bool>(), passwords in any::<bool>()) {
        let limits = Limits { max_connections:connections, frame_max:frame,
            message_buffers:messages, max_message_size:width, db_connections:sessions,
            ..Limits::DEFAULT };
        let (total, report) = memory_plan(&limits,postgres,passwords,metrics)
            .map_err(|_| TestCaseError::fail("valid layout rejected"))?;
        let mut fields:std::collections::BTreeMap<String,usize> = serde_json::from_str(&report.to_string())?;
        prop_assert_eq!(fields.remove("total"),Some(total));
        prop_assert_eq!(fields.values().sum::<usize>(),total);
        prop_assert_eq!(fields.get("frames").copied(),Some(connections as usize * frame as usize));
        let estimate=amqp_sql_runtime::startup_bytes(&limits,total,postgres,metrics)
            .map_err(|_| TestCaseError::fail("valid estimate rejected"))?;
        let sockets=u64::from(connections)+131+if postgres {u64::from(sessions)} else {0}
            +if metrics {35} else {0};
        prop_assert_eq!(estimate, total as u64 + 32*1024*1024 + sockets * 272 * 1024);
        let body = if postgres {messages as usize * width as usize} else {0};
        prop_assert_eq!(fields.get("messages").copied(),Some(body));
        for (pool,enabled) in [("metrics",metrics),("password",passwords),
            ("database_buffers",postgres),("database_slots",postgres),("message_slots",postgres)] {
            prop_assert_eq!(fields.get(pool).is_some_and(|v| *v>0),enabled);
        }
    }
}

#[path = "../../runtime/src/cgroup/input.rs"]
mod input;

proptest! {
    #[test]
    fn cgroup_records(parts in prop::collection::vec("[a-zA-Z0-9._:-]{1,24}", 0..12), bytes in any::<u64>()) {
        let path = parts.join("/");
        let record = format!("3:cpu:/legacy\n0::/{path}\n");
        let expected = if parts.iter().any(|name|name=="." || name=="..") {None}
            else {Some(input::Hierarchy::Unified(path.as_bytes()))};
        prop_assert_eq!(input::membership(record.as_bytes()),expected);
        prop_assert_eq!(input::membership(record.trim_end().as_bytes()),None);
        prop_assert_eq!(input::maximum(format!("{bytes}\n").as_bytes()), Some(bytes));
        prop_assert_eq!(input::maximum(format!("+{bytes}\n").as_bytes()), None);
    }
}

#[test]
fn cgroup_boundaries() {
    assert_eq!(
        input::membership(b"2:memory:/x\n"),
        Some(input::Hierarchy::Legacy)
    );
    assert_eq!(
        input::membership(b"0::/\n"),
        Some(input::Hierarchy::Unified(b""))
    );
    for bad in [
        &b"0:://x\n"[..],
        b"0::/a/../b\n",
        b"0::/a/./b\n",
        b"0::/../x\n",
        b"0::/x\n0::/y\n",
        b"0::/a\0b\n",
        b"0::a\n",
    ] {
        assert!(input::membership(bad).is_none());
    }
    assert!(input::membership(format!("0::/{}\n", "a".repeat(256)).as_bytes()).is_none());
    assert_eq!(input::maximum(b"max\n"), Some(u64::MAX));
    assert_eq!(input::maximum(b"18446744073709551616\n"), None);
    assert_eq!(input::maximum(b"0\n100\n"), None);
    assert_eq!(input::maximum(b"\n"), None);
}

#[path = "../../runtime/src/listener/notify/schedule.rs"]
mod schedule;

proptest! {
    #[test]
    fn watchdog_progress(http in any::<bool>(), password in any::<bool>(),
        steps in proptest::collection::vec((0u64..=10,0u8..8),1..128)) {
        let mut schedule = schedule::Schedule::default();
        let period = 5;
        schedule.start(0,period);
        let mut checks = 0;
        let mut now = 0;
        let mut pending = 0u8;
        let mut turns = [0u64;3];
        let required = 1 | (u8::from(http)<<1) | (u8::from(password)<<2);
        for (elapsed, progress) in steps {
            now += elapsed;
            pending |= progress;
            for (index, counter) in turns.iter_mut().enumerate() {
                *counter += u64::from(progress & (1<<index) != 0);
            }
            let due = now - checks >= period;
            let expected = due && pending & required == required;
            if due { checks = now; }
            if expected { pending = 0; }
            let sample = [Some(turns[0]),http.then_some(turns[1]),password.then_some(turns[2])];
            prop_assert_eq!(schedule.poll(now,period,sample),expected);
            prop_assert_eq!(schedule.due, checks+period);
        }
    }

    #[test]
    fn watchdog_config(value in any::<u64>(), own in 1u32..=i32::MAX as u32) {
        let usec=value.to_string();
        let pid=own.to_string();
        let expected=(200_000..=u64::MAX/1000).contains(&value).then(||value*250);
        prop_assert_eq!(schedule::interval(Some(usec.as_bytes()),Some(pid.as_bytes()),own),expected);
        prop_assert_eq!(schedule::interval(Some(usec.as_bytes()),Some(pid.as_bytes()),own+1),Some(0));
    }
}

#[test]
fn watchdog_stalled_worker() {
    for worker in 0..3 {
        let mut timer = schedule::Schedule::default();
        timer.start(0, 10);
        assert!(timer.poll(10, 10, [Some(1); 3]));
        for i in 2..12 {
            let turns = core::array::from_fn(|index| Some(if index == worker { 1 } else { i }));
            assert!(!timer.poll(i * 10, 10, turns));
        }
        assert!(timer.poll(120, 10, [Some(12); 3]));
        assert!(!timer.poll(120, 10, [Some(13); 3]));
    }
}

#[path = "../../runtime/src/listener/log/ring.rs"]
mod ring;

proptest! {
    #[test]
    fn bounded_notice_queue(operations in proptest::collection::vec(0u8..=10, 0..512)) {
        use ring::Notice;
        let mut model = std::collections::VecDeque::new();
        let mut log = ring::Ring::new();
        let notices = [Notice::Admission,Notice::Authentication,Notice::Database,
            Notice::DatabasePressure,Notice::Messages,Notice::Recovered,Notice::Shutdown];
        for op in operations {
            if let Some(&notice) = notices.get(usize::from(op)) {
                let room = model.len()<ring::CAPACITY;
                prop_assert_eq!(log.push(notice),room);
                if room { model.push_back(notice); }
                prop_assert!(notice.line().ends_with(b"\n"));
                prop_assert!(notice.line().len() <= 64);
            } else {
                prop_assert_eq!(log.pop(),model.pop_front());
            }
        }
        for item in model { prop_assert_eq!(log.pop(),Some(item)); }
        prop_assert_eq!(log.pop(), None);
    }
}
