#![no_main]
use libfuzzer_sys::fuzz_target;
#[path = "../../crates/runtime/src/listener/log/ring.rs"]
mod ring;

fuzz_target!(|input: &[u8]| {
    use ring::Notice;
    let notices = [
        Notice::Authentication,
        Notice::Admission,
        Notice::Database,
        Notice::Messages,
        Notice::DatabasePressure,
        Notice::Recovered,
        Notice::Shutdown,
    ];
    let mut queue = ring::Ring::new();
    let mut model = std::collections::VecDeque::new();
    for &byte in input.iter().take(4096) {
        if byte & 1 == 0 {
            assert_eq!(queue.pop(), model.pop_front());
        } else {
            let item = notices[(usize::from(byte) >> 1) % notices.len()];
            let fits = model.len() < ring::CAPACITY;
            assert_eq!(queue.push(item), fits);
            if fits {
                model.push_back(item);
            }
        }
    }
    for item in model {
        let notice = queue.pop().unwrap();
        assert_eq!(notice, item);
        assert!(notice.line().len() <= 64);
    }
    assert!(queue.pop().is_none());
});
