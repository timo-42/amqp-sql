//! O5/O6, I10. Compare scheduling deadlines with explicit token balances.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_core::admission::{Admission, Bucket, Decision, Policy};
use core::net::{IpAddr, Ipv4Addr};
use proptest::prelude::*;

fn addr(i: u8) -> IpAddr {
    [192, 0, 2, i].into()
}

proptest! {
    #[test]
    fn unset_budgets_fit_the_connection_capacity(connections in 1u32..=1024,
        concurrent in prop::option::of(1u32..=1024), per_ip in prop::option::of(1u32..=1024)) {
        let mut policy=Policy::DEFAULT;
        policy.concurrent=concurrent.unwrap_or(policy.concurrent);
        policy.per_ip=per_ip.unwrap_or(policy.per_ip);
        policy.fit_defaults(connections,concurrent.is_some(),per_ip.is_some());
        prop_assert!(policy.valid());
        prop_assert_eq!(policy.concurrent,concurrent.unwrap_or(connections.min(128)));
        prop_assert_eq!(policy.per_ip,per_ip.unwrap_or(policy.concurrent.min(32)));
        if concurrent.is_none_or(|n|n<=connections) && per_ip.is_none() {
            prop_assert!(policy.per_ip<=policy.concurrent && policy.concurrent<=connections);
        }
    }

    #[test]
    fn both_budgets_are_charged_atomically(events in prop::collection::vec((0u8..12,0u64..5_000_000),1..400)){
        let mut storage:[Bucket;4]=core::array::from_fn(|_|Bucket::default());
        let policy=Policy::DEFAULT;
        let mut gate=Admission::new(policy,&mut storage);
        let mut now=0;
        let mut global=64*policy.global_interval_ns;
        let mut sources=[8*policy.ip_interval_ns;12];
        for (i,step) in events{
            now+=step;
            global=(global+step).min(64*policy.global_interval_ns);
            for s in &mut sources{*s=(*s+step).min(8*policy.ip_interval_ns);}
            let local=&mut sources[usize::from(i)];
            let wait=policy.global_interval_ns.saturating_sub(global).max(policy.ip_interval_ns.saturating_sub(*local));
            let expected=if wait==0{
                global-=policy.global_interval_ns;
                *local-=policy.ip_interval_ns;
                Decision::Allow
            }else{Decision::WaitUntil(now+wait)};
            let p=gate.acquire(addr(i),u64::from(i),now).ok_or(TestCaseError::fail("spurious pool exhaustion"))?;
            prop_assert_eq!(gate.attempt(&p,now),Some(expected));
            prop_assert!(gate.release(p));
            prop_assert_eq!(gate.active(),0);
        }
    }

    #[test]
    fn permits_are_returned_once(events in prop::collection::vec((any::<bool>(),0u8..4),0..256)){
        let policy=Policy{concurrent:5,per_ip:2,..Policy::DEFAULT};
        let mut storage=[Bucket::default()];
        let mut gate=Admission::new(policy,&mut storage);
        let mut live=Vec::new();
        for (open,id) in events{
            if open{
                let p=gate.acquire(addr(id),0,0);
                let count=live.iter().filter(|(who,_)|*who==id).count();
                prop_assert_eq!(p.is_some(),count<2 && live.len()<5);
                if let Some(p)=p{live.push((id,p));}
            }else if let Some(i)=live.iter().position(|(who,_)|*who==id){
                prop_assert!(gate.release(live.swap_remove(i).1));
            }
            prop_assert_eq!(gate.active() as usize,live.len());
        }
    }
}

#[test]
fn collision_cannot_clear_debt() -> Result<(), &'static str> {
    let mut storage = [Bucket::default()];
    let mut gate = Admission::new(Policy::DEFAULT, &mut storage);
    for i in 0..4 {
        let p = gate.acquire(addr(i), 0, 0).ok_or("permit")?;
        for _ in 0..8 {
            assert_eq!(gate.attempt(&p, 0), Some(Decision::Allow));
        }
        assert!(gate.release(p));
    }
    assert!(gate.acquire(addr(4), 0, 999_999_999).is_none());
    let mapped = Ipv4Addr::new(192, 0, 2, 0).to_ipv6_mapped();
    let p = gate.acquire(IpAddr::V6(mapped), 0, 1).ok_or("mapped")?;
    assert_eq!(gate.attempt(&p, 1), Some(Decision::WaitUntil(125_000_000)));
    assert_eq!(gate.attempt(&p, u64::MAX), None);
    assert!(gate.release(p));
    assert!(gate.acquire(addr(4), 0, 1_000_000_000).is_some());
    Ok(())
}

#[test]
fn listener_pauses_only_after_real_accepts() {
    let mut storage = [];
    let mut gate = Admission::new(Policy::DEFAULT, &mut storage);
    for _ in 0..64 {
        assert_eq!(gate.accept_after(0), None);
        gate.accepted(0);
    }
    assert_eq!(gate.accept_after(0), Some(1_000_000));
    assert_eq!(gate.accept_after(999_999), Some(1_000_000));
    assert_eq!(gate.accept_after(1_000_000), None);
    assert!(gate.acquire(addr(1), 0, 0).is_none());
}

#[test]
fn global_exhaustion_preserves_local_tokens() -> Result<(), &'static str> {
    let mut storage: [Bucket; 3] = core::array::from_fn(|_| Bucket::default());
    let mut gate = Admission::new(Policy::DEFAULT, &mut storage);
    for i in 0..8 {
        let p = gate.acquire(addr(i), u64::from(i), 0).ok_or("permit")?;
        for _ in 0..8 {
            assert_eq!(gate.attempt(&p, 0), Some(Decision::Allow));
        }
        assert!(gate.release(p));
    }
    let p = gate.acquire(addr(9), 9, 0).ok_or("permit")?;
    for _ in 0..12 {
        assert_eq!(gate.attempt(&p, 0), Some(Decision::WaitUntil(8_000_000)));
    }
    for i in 1..=8 {
        assert_eq!(gate.attempt(&p, i * 8_000_000), Some(Decision::Allow));
    }
    Ok(())
}

use amqp_sql_core::admission::Grant;

proptest! {
    #[test]
    fn grant_refresh_requires_timely_committed_evidence(
        events in prop::collection::vec((0u64..2_500_000_000,0u64..2_500_000_000,prop::option::of(any::<bool>())),1..100)
    ){
        let mut grant=Grant::new(1,7,0);
        let mut now=0;
        let mut last=Some(0u64);
        for (elapsed,delay,confirmed) in events{
            let started=now+elapsed;
            now=started+delay;
            last=match last{
                Some(t) if now-t<Grant::LIFETIME_NS=>match confirmed{
                    Some(false)=>None, Some(true)=>Some(started),None=>Some(t),
                },
                _=>None,
            };
            prop_assert_eq!(grant.refresh(started,now,confirmed),last.is_some());
            prop_assert_eq!(grant.expired(now),last.is_none());
            prop_assert_eq!(grant.identity(),(1,7));
        }
    }
}

#[test]
fn deadlines_do_not_slide_on_slow_responses() {
    let mut grant = Grant::new(1, 1, 0);
    assert!(grant.refresh(100, Grant::LIFETIME_NS - 1, Some(true)));
    assert!(grant.expired(Grant::LIFETIME_NS + 100));
    assert!(!grant.refresh(Grant::LIFETIME_NS, Grant::LIFETIME_NS + 100, Some(true)));
    assert!(Grant::new(0, 1, 0).expired(0));
    assert!(Grant::new(1, 0, 0).expired(0));
    assert!(Grant::new(1, 1, u64::MAX - 100).expired(u64::MAX));
}
