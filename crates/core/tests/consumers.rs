//! Consumer generation and credit invariants against a vector model.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]
use amqp_sql_core::{
    consumers::{Consumers, Name, PendingGet, Window},
    pool::{Handle, Slot},
};
use proptest::prelude::*;

proptest! {
    #[test]
    fn push_credit_matches_model(actions in prop::collection::vec((0..8u8,0..3usize,any::<u8>()),1..200),cap in 0..10u16){
        let mut slots=[const{Slot::EMPTY};3];
        let mut credits=[const{Slot::EMPTY};16];
        let client=Handle::from_token(1);
        let mut order=[client;3];
        let mut pool=Consumers::new(&mut slots,&mut credits,&mut order);
        let mut window=Window::default();
        window.qos(true,cap);
        let mut current=[None;3];
        let mut pending:Vec<(i64,Handle)>=Vec::new();
        for (i,(action,index,value)) in actions.into_iter().enumerate(){
            let tag=i64::try_from(i+1)?;
            let name=[u8::try_from(index)?];
            match action{
                0=>{
                    let result=pool.subscribe(client,1,b"q",&name,index==2,3);
                    prop_assert_eq!(result.is_ok(),current[index].is_none());
                    if let Ok(id)=result{current[index]=Some(id);}
                }
                1=>{
                    pool.cancel(client,1,&name);
                    current[index]=None;
                }
                7=>{
                    let through=i64::from(value)%tag;
                    let exact=i64::from(value/2)+1;
                    let held=[(-through).to_be_bytes(),exact.to_be_bytes()];
                    prop_assert!(pool.settle_except(&mut window,0,true,&held).is_some());
                    pending.retain(|(n,_)|*n<=through || *n==exact);
                }
                6=>window.paused=value%2==0,
                2|3=>if let Some(id)=current[index]{
                    let active=!window.paused && (cap==0||pending.len()<usize::from(cap));
                    let allowed=active && (index==2 || pending.iter().filter(|(_,key)|*key==id).count()<3);
                    prop_assert_eq!(pool.get(id).map(|c|window.allows(c)),Some(allowed));
                    if allowed {
                        let last=index!=2 && (pending.len()+1==usize::from(cap)
                            || pending.iter().filter(|(_,key)|*key==id).count()==2);
                        prop_assert_eq!(pool.get(id).map(|c|window.last_credit(c)),Some(last));
                    }
                    let expected=allowed && index!=2 && pending.len()<16;
                    prop_assert_eq!(pool.record(&mut window,id,tag).is_some(),expected);
                    if expected{pending.push((tag,id));}
                }
                _=>{
                    let multiple=action==5;
                    let target=i64::from(value)%tag;
                    prop_assert!(pool.settle(&mut window,target,multiple).is_some());
                    pending.retain(|(n,_)|if multiple{target!=0&&*n>target}else{*n!=target});
                }
            }
            for &(n,id) in &pending {prop_assert_eq!(pool.owner(&window,n),Some(id));}
            prop_assert_eq!(pool.owner(&window,tag+1),None);
            prop_assert_eq!(pool.count(),current.iter().flatten().count());
            let mut scheduled=Vec::new();
            for _ in 0..pool.count(){
                let id=pool.rotate();
                prop_assert!(current.contains(&id)&&!scheduled.contains(&id));
                scheduled.push(id);
            }
        }
        pool.close(client,None);
        prop_assert_eq!(pool.count(),0);
        prop_assert!(pool.settle(&mut window,0,true).is_some());
        window.paused=false;
        window.global=0;
        let Ok(next)=pool.subscribe(client,1,b"q",b"",false,0) else{return Err(TestCaseError::fail("consumer leak"))};
        for n in 1..=16{prop_assert!(pool.record(&mut window,next,n).is_some());}
    }
}

#[test]
fn generated_consumer_tags_are_unique_across_slot_reuse() -> Result<(), u16> {
    let mut slots = [Slot::EMPTY];
    let mut credits = [Slot::EMPTY];
    let client = Handle::from_token(1);
    let mut order = [client];
    let mut pool = Consumers::new(&mut slots, &mut credits, &mut order);
    let mut tags = std::collections::BTreeSet::new();
    for _ in 0..32 {
        let id = pool.subscribe(client, 1, b"q", b"", false, 1)?;
        let tag = pool.get(id).ok_or(506u16)?.tag;
        assert!(tag.bytes().starts_with(b"amq.ctag-"));
        assert!(tags.insert(tag.bytes().to_vec()));
        pool.cancel(client, 1, tag.bytes());
        assert!(pool.get(id).is_none());
    }
    Ok(())
}

#[test]
fn released_credit_wakes_only_current_subscription() -> Result<(), u16> {
    let mut slots = [Slot::EMPTY];
    let mut credits = [const { Slot::EMPTY }; 2];
    let client = Handle::from_token(1);
    let mut order = [client];
    let mut pool = Consumers::new(&mut slots, &mut credits, &mut order);
    let mut window = Window::default();
    let first = pool.subscribe(client, 1, b"q", b"tag", false, 1)?;
    pool.record(&mut window, first, 1).ok_or(506u16)?;
    pool.cancel(client, 1, b"tag");
    let second = pool.subscribe(client, 1, b"q", b"tag", false, 1)?;
    pool.record(&mut window, second, 2).ok_or(506u16)?;
    pool.defer(second, 123);
    pool.settle(&mut window, 1, false).ok_or(506u16)?;
    assert_eq!(pool.get(second).ok_or(506u16)?.due, 123);
    pool.settle(&mut window, 2, false).ok_or(506u16)?;
    assert_eq!(pool.get(second).ok_or(506u16)?.due, 0);
    Ok(())
}

proptest! {
    #[test]
    fn only_new_matching_commits_wake_idle_consumers(
        name in prop::collection::vec(any::<u8>(),1..=255),
        start in any::<u64>(), delay in 1u64..1000, elapsed in 0u64..1001,
        matches in any::<bool>(), probe in any::<bool>()
    ) {
        let client=Handle::from_token(1);
        let mut slots=[Slot::EMPTY];
        let mut order=[client];
        let mut pool=Consumers::new(&mut slots,&mut [],&mut order);
        let key=pool.subscribe(client,1,&name,b"tag",true,0).map_err(|_|TestCaseError::fail("subscribe"))?;
        let now=start.saturating_add(elapsed);
        let deadline=start.saturating_add(delay);
        if probe {pool.defer(key,deadline);} else {pool.idle(key,start,delay);}
        pool.published(if matches {&name} else {b""},now);
        prop_assert_eq!(pool.ready(pool.get(key).ok_or_else(||TestCaseError::fail("consumer"))?,now),
            now>=deadline || (matches && !probe && now>start));
        pool.idle(key,now,delay);
        prop_assert_eq!(pool.ready(pool.get(key).ok_or_else(||TestCaseError::fail("consumer"))?,now),now==u64::MAX);
    }
}

proptest! {
    #[test]
    fn bounded_push_before_pull(auto in any::<bool>(), credit in 0..4u32, paused in any::<bool>(), outcomes in prop::collection::vec(prop::option::of(0..8u32),1..35)){
        let client=Handle::from_token(1);
        let mut slots=[const {Slot::EMPTY};5];
        let mut order=[client;5];
        let mut pool=Consumers::new(&mut slots,&mut [],&mut order);
        let mut window=Window::default();
        window.paused=paused;
        let mut ids=Vec::new();
        for (c,ch,q,tag) in [(2,1,b"q",b"a"),(1,2,b"q",b"b"),(1,1,b"x",b"c"),(1,1,b"q",b"d"),(1,1,b"q",b"e")]{
            let id=pool.subscribe(Handle::from_token(c),ch,q,tag,false,1).map_err(|_|TestCaseError::fail("subscribe"))?;
            if c==1 && ch==1 && q==b"q" {ids.push(id);}
        }
        let mut pending=PendingGet::new(Name::new(b"q").ok_or_else(||TestCaseError::fail("queue"))?,auto);
        let mut stopped=paused || credit<=u32::from(!auto);
        let mut missed=false;
        for (index,left) in outcomes.into_iter().enumerate(){
            let found=pool.before_get(client,1,&mut pending,&window,credit).map(|(id,_)|id);
            if stopped || index>=16 {
                prop_assert!(found.is_none());
            }else{
                let id=ids[index%2];
                prop_assert_eq!(found,Some(id));
                pending.claimed(id,left);
                stopped=left==Some(0)||(missed && left.is_none());
                missed=left.is_none();
            }
        }
    }
}
