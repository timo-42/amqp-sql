#![no_main]
use amqp_sql_protocol::{
    amqp091::{Frame, queue},
    postgres::{self as pg, Event, Response},
};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    for guarded in [true, false] {
        if let Ok((snapshot, generation)) = pg::target_snapshot(input, guarded) {
            assert_eq!(generation.is_some(), guarded);
            assert!(generation.is_none_or(|x| x >= 3));
            assert_eq!(
                input.len(),
                26 + snapshot.iter().map(|f| f.len()).sum::<usize>() + usize::from(guarded) * 12
            );
        }
    }
    for pinned in [None, Some(17)] {
        if let Ok((ids, _, generation)) = pg::transaction_targets(input, pinned) {
            assert_eq!(generation.is_some(), pinned.is_some());
            assert!(generation.is_none_or(|id| id >= 3));
            assert!(ids.len() <= 20 + 17 * 12);
            if let Some(id) = pinned {
                assert!(
                    ids[20..]
                        .chunks_exact(12)
                        .any(|s| s[4..] == id.to_be_bytes())
                );
            }
        }
    }
    if pg::letter_ids(input).is_ok() {
        assert!(input.len() <= pg::MAX_BATCH * 8 && input.len().is_multiple_of(8));
        let ids = input
            .chunks_exact(8)
            .map(|id| i64::from_be_bytes(id.try_into().unwrap()));
        assert!(core::iter::once(0).chain(ids).is_sorted_by(|a, b| a < b));
    }
    let _ = pg::modulus_target(input, input.chunks(255), 4096);
    let candidates = [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0];
    if let Ok(row) = pg::modulus_target(&candidates, input.split(|b| *b == 0), 2) {
        assert!(candidates.chunks_exact(10).any(|r| r == row));
    }
    let mut scratch = [0; 255];
    let name = amqp_sql_protocol::amqp091::topology::declared_name(input, &mut scratch);
    if input.len() <= 255 {
        let mut expected = input
            .iter()
            .copied()
            .filter(|b| !matches!(b, b'\r' | b'\n'));
        if let Ok(actual) = name {
            assert!(actual.iter().copied().eq(expected));
            assert_eq!(actual.is_empty(), input.is_empty());
        } else {
            assert!(expected.next().is_none() && !input.is_empty());
        }
    } else {
        assert!(name.is_err());
    }
    let mut buf = [0; 4096];
    let mut batch = pg::Batch::default();
    let mut encoded = [0; 256];
    for data in input.chunks(64).take(pg::MAX_BATCH + 1) {
        let n = pg::query("SELECT $1::bytea", &[data], &mut encoded).unwrap();
        let mut repeated = [0; 256];
        let m = pg::rebind(&[data], &mut repeated).unwrap();
        let parse = pg::packet_size(&encoded[..n], n).unwrap();
        assert_eq!(&repeated[..m], &encoded[parse..n]);
        let space = usize::from(data[0]);
        let range = pg::repeated_query("SELECT $1::bytea", &[data], space, &mut repeated).unwrap();
        let start = if range.start == 0 {
            0
        } else {
            assert!(range.start >= space);
            pg::prepend_parse("SELECT $1::bytea", &mut repeated[..range.start]).unwrap()
        };
        assert_eq!(&repeated[start..range.end], &encoded[..n]);
        let mut prefix = [0; 64];
        let start = pg::prepend_parse("SELECT $1::bytea", &mut prefix).unwrap();
        assert_eq!(&prefix[start..], &encoded[..parse]);
        if batch.append(&mut buf, &encoded[..n]).is_ok() {
            assert!(buf[..batch.bytes()].ends_with(b"S\0\0\0\x04"));
            assert!(batch.count() <= pg::MAX_BATCH);
            assert_eq!(batch.parameters::<1>(&buf, batch.count() - 1), Ok([data]));
            let _ = batch.parameters::<1>(input, batch.count() - 1);
            let ix = batch.count() - 1;
            let changed = &[42; 64][..data.len()];
            batch.replace_last::<1>(&mut buf, ix, changed).unwrap();
            assert_eq!(batch.parameters::<1>(&buf, ix), Ok([changed]));
            let mut corrupt = [0; 4096];
            let used = input.len().min(corrupt.len());
            corrupt[..used].copy_from_slice(&input[..used]);
            let _ = batch.replace_last::<1>(&mut corrupt[..used], ix, data);
        }
    }
    let mut tx = pg::Batch::default();
    let n = pg::query("SELECT 1", &[], &mut encoded).unwrap();
    let mut pending = [true; 32];
    for &op in input.iter().take(pg::MAX_BATCH) {
        let tag = op & 31;
        let multiple = op & 32 != 0;
        let valid = if tag == 0 {
            multiple
        } else {
            pending[usize::from(tag)]
        };
        let result = tx.append_delivery(&mut buf, &encoded[..n], i64::from(tag), multiple, 31);
        assert_eq!(result.is_ok(), valid);
        if valid {
            if multiple {
                pending[..=usize::from(if tag == 0 { 31 } else { tag })].fill(false);
            } else {
                pending[usize::from(tag)] = false;
            }
        }
    }
    let held = tx.reservations(&buf).unwrap();
    let mut array = [0; 20 + 12 * pg::MAX_BATCH];
    assert_eq!(
        pg::Batch::held_array(held, &mut array).unwrap(),
        20 + held.len() * 12
    );
    let _ = pg::Batch::held_array(input.as_chunks::<8>().0, &mut array);
    if let Ok(request) = queue::clear(input) {
        let n = queue::cleared(1, request.delete, u32::MAX, &mut buf).unwrap();
        assert_eq!(n, 16);
        assert!(queue::cleared(1, request.delete, 0, &mut buf[..15]).is_err());
    }
    if let Ok(d) = queue::decode(input) {
        assert!(
            d.max_age_ms
                .is_none_or(|n| d.stream && (1..(1i64 << 53)).contains(&n) && n % 1000 == 0)
        );
        if d.stream {
            assert!(
                d.explicit_type
                    && !d.quorum
                    && d.dead_exchange.is_none()
                    && d.max_length.is_none()
                    && d.message_ttl.is_none()
            );
        }
        if (d.quorum || d.stream) && !d.passive {
            assert!(
                d.durable && !d.exclusive && !d.auto_delete && !d.name.is_empty() && !d.reject_dlx
            );
        }
        assert!(d.dead_exchange.is_some() || (d.dead_key.is_none() && !d.reject_dlx));
        assert!(d.dead_key.is_none_or(|key| key.len() <= 255));
        assert!(!d.reject_dlx || d.reject_publish == Some(true));
        assert!(d.delivery_limit.is_none_or(|v| v >= -1));
        assert_ne!(d.consumer_timeout, Some(0));
        assert_ne!(d.max_priority, Some(0));
        assert!(d.expires.is_none_or(|ms| (1..(1i64 << 53)).contains(&ms)));
        assert!(
            d.message_ttl
                .is_none_or(|ms| (0..(1i64 << 53)).contains(&ms))
        );
        let mut metadata = [0; queue::METADATA_BYTES];
        let n = d.metadata(&mut metadata).unwrap();
        assert!(n <= queue::METADATA_BYTES);
        if n > 0 {
            assert!(d.metadata(&mut metadata[..n - 1]).is_err());
        }
        assert!(d.max_length.is_none_or(|v| v >= 0));
        assert!(d.max_bytes.is_none_or(|v| v >= 0));
        assert_eq!(d.exclusive, input[7 + d.name.len()] & 4 != 0);
        let n = queue::declare_ok(1, d.name, 0, &mut buf).unwrap();
        assert!(matches!(Frame::decode(&buf[..n], 4096), Ok(Some((_, [])))));
    }
    if let Ok(request) = amqp_sql_protocol::amqp091::topology::decode(input) {
        use amqp_sql_protocol::amqp091::headers;
        let mut out = [0; headers::MAX_ARGUMENTS];
        if let Ok(n) = headers::exchange_metadata(request.metadata, &mut out) {
            let mut other = [0; headers::MAX_ARGUMENTS];
            assert_eq!(headers::exchange_metadata(&out[..n], &mut other), Ok(n));
            assert_eq!(&out[..n], &other[..n]);
        }
    }
    let mut targets = pg::Targets::default();
    for _ in 0..=32 {
        match targets.step(input, 256, &mut buf, |key| key.first() != Some(&0)) {
            Ok(None) => continue,
            Ok(Some(n)) => {
                assert_eq!((n - 20) % 12, 0);
                assert!(buf[20..n].chunks_exact(12).is_sorted());
            }
            Err(_) => {}
        }
        break;
    }
    let mut graph = pg::Graph::default();
    let mut fifo = [0; 20 + 24 * 32];
    let mut id = 1;
    for _ in 0..64 {
        let next = i64::from(input.first().copied().unwrap_or_default() % 32);
        graph.alternate(next).unwrap();
        match graph.step((id, 1), input, 256, &mut buf, &mut fifo, |key| {
            key.first() != Some(&0)
        }) {
            Ok(pg::Progress::More) => continue,
            Ok(pg::Progress::Lookup(next)) => id = next,
            Ok(pg::Progress::Done { queues, versions }) => {
                assert_eq!((queues - 20) % 12, 0);
                assert_eq!((versions - 20) % 24, 0);
                break;
            }
            Err(_) => break,
        }
    }
    if let Ok(sample) = pg::storage_sample(input, 4096, 4096) {
        assert_eq!(input.len(), 122);
        assert!(sample.storage[0] <= 4096);
        if let Some([sources, count, bytes]) = sample.durable {
            assert!(sources <= 4096 && count <= sources * 8);
            assert!(count > 0 || bytes == 0);
        }
    }
    let _ = pg::fields::<4>(input);
    let _ = pg::startup(input, b"postgres", &mut buf);
    let _ = pg::query("SELECT $1::bytea", &[input], &mut buf);
    let mut response = Response::Parse;
    let mut pending = batch.count();
    let mut rest = input;
    for _ in 0..64 {
        let Ok(n) = pg::packet_size(rest, 4096) else {
            break;
        };
        let Some((packet, tail)) = rest.split_at_checked(n) else {
            break;
        };
        match response.accept_batch(packet, pending) {
            Ok(Event::Row(body)) => {
                pending = pending.saturating_sub(1);
                let _ = pg::fields::<5>(body);
                let _ = pg::fields::<4>(body);
            }
            Ok(Event::More) => {}
            Ok(Event::Committed | Event::Aborted) => {
                assert_eq!(packet, b"Z\0\0\0\x05I");
                break;
            }
            Err(_) => break,
        }
        rest = tail;
    }
});
