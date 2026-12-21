#![no_main]
use libfuzzer_sys::fuzz_target;
#[path = "../../crates/runtime/src/cgroup/input.rs"]
mod input;
fuzz_target!(|data: &[u8]| {
    if let Some(input::Hierarchy::Unified(path)) = input::membership(data) {
        assert!(path.len() < 4096);
        if !path.is_empty() {
            for part in path.split(|&v| v == b'/') {
                assert!((1..=255).contains(&part.len()));
                assert!(part != b"." && part != b".." && !part.contains(&0));
            }
        }
    }
    if let Some(value) = input::maximum(data) {
        if data == b"max\n" {
            assert_eq!(value, u64::MAX)
        } else {
            assert_eq!(
                core::str::from_utf8(data)
                    .unwrap()
                    .trim_end()
                    .parse::<u64>(),
                Ok(value)
            );
        }
    }
});
