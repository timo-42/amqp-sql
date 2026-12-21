#![no_main]
#[path = "../../crates/cli/src/definitions/table.rs"]
mod table;
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    if let Some(fields) = table::decode(input) {
        if let Some(wire) = table::encode(&fields) {
            assert_eq!(table::decode(&wire), Some(fields));
        }
    }
    if input.len() <= 8192
        && let Ok(fields) = serde_json::from_slice(input)
        && let Some(wire) = table::encode(&fields)
    {
        assert_eq!(table::decode(&wire), Some(fields));
    }
});
