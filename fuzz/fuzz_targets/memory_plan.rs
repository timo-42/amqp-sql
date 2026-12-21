#![no_main]
use amqp_sql_core::Limits;
use amqp_sql_runtime::memory_plan;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| {
    let Some((&flags, data)) = input.split_first() else {
        return;
    };
    let mut fields = data
        .chunks_exact(4)
        .map(|w| u32::from_le_bytes(w.try_into().unwrap()));
    let mut limits = Limits::DEFAULT;
    for field in [
        &mut limits.max_connections,
        &mut limits.frame_max,
        &mut limits.message_buffers,
        &mut limits.max_message_size,
        &mut limits.max_links_per_session,
        &mut limits.max_bindings,
        &mut limits.max_queues,
        &mut limits.max_exchanges,
        &mut limits.max_consumers,
        &mut limits.max_unacked_total,
    ] {
        let Some(value) = fields.next() else { break };
        *field = value;
    }
    let postgres = flags & 1 != 0;
    if let Ok((total, _)) = memory_plan(&limits, postgres, flags & 2 != 0, flags & 4 != 0) {
        assert!(limits.validate().is_ok());
        let estimate =
            amqp_sql_runtime::startup_bytes(&limits, total, postgres, flags & 4 != 0).unwrap();
        assert!(estimate > total as u64);
        let frames = u128::from(limits.max_connections) * u128::from(limits.frame_max);
        let messages = if postgres {
            u128::from(limits.message_buffers) * u128::from(limits.max_message_size)
        } else {
            0
        };
        assert!(frames + messages <= total as u128 && total <= isize::MAX as usize);
    }
});
