#![no_main]
use amqp_sql_protocol::amqp091::{
    Frame, Kind, headers,
    publish::{Publish, expiration, scheduling, validate_properties},
};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|input: &[u8]| {
    if let Some(bytes) = input.first_chunk::<8>() {
        let tag = u64::from_be_bytes(*bytes);
        let mut out = [0; 21];
        let result = amqp_sql_protocol::amqp091::publish::confirm_through(1, tag, &mut out);
        assert_eq!(result.is_ok(), tag != 0);
        if tag != 0 {
            assert_eq!(&out[11..19], bytes);
            assert_eq!(out[19], 1);
        }
    }
    assert_eq!(
        validate_properties(input).is_ok(),
        expiration(input).is_ok()
    );
    assert_eq!(scheduling(input).map(|(ttl, _)| ttl), expiration(input));
    let user = amqp_sql_protocol::amqp091::publish::user_id(input);
    assert_eq!(user.is_ok(), validate_properties(input).is_ok());
    if let Ok(value) = user {
        assert_eq!(value.is_some(), input[1] & 16 != 0);
    }
    if let Ok((_, priority)) = scheduling(input) {
        if input[0] & 8 == 0 {
            assert_eq!(priority, 0);
        }
        amqp_sql_protocol::amqp091::publish::validate_legacy_properties(input).unwrap();
        let msg = amqp_sql_protocol::amqp091::Message {
            properties: input,
            body: b"retry",
        };
        let mut out = [0; 4096];
        if input.len() <= 4096 - 76 {
            let n = msg
                .delivery_header(1, &mut out, 4096, Some((u32::MAX, 2)))
                .unwrap();
            assert!(n <= input.len() + 76);
            validate_properties(&out[19..n - 1]).unwrap();
            let n = msg.stream_header(1, &mut out, 4096, i64::MAX).unwrap();
            assert!(n <= input.len() + 49);
            validate_properties(&out[19..n - 1]).unwrap();
        }
    }
    let mut letter = [0; 8192];
    let mut death = amqp_sql_protocol::amqp091::death::Death {
        source: b"q",
        reason: b"expired",
        time: 123,
        exchange: b"",
        key: b"key",
        target: b"dead",
        override_key: None,
        trusted: false,
    };
    if let Ok(p) = death.prepare(input, &mut letter) {
        let props = p.message(&letter).unwrap().properties;
        assert_eq!(expiration(props), Ok(None));
        assert_eq!(p.key(), b"key");
        assert_eq!(p.exchange(), b"dead");
        death.trusted = true;
        let mut next = [0; 8192];
        let repeated = death.prepare(props, &mut next).unwrap();
        assert_eq!(
            repeated.message(&next).unwrap().properties.len(),
            props.len()
        );
    }
    death.trusted = true;
    let _ = death.prepare(input, &mut letter);
    let mut index = headers::Index::default();
    let mut canonical = [0; headers::MAX_ARGUMENTS];
    if let Ok(n) = headers::canonical(input, &mut canonical) {
        let mut again = [0; headers::MAX_ARGUMENTS];
        assert_eq!(headers::canonical(&canonical[..n], &mut again), Ok(n));
        assert_eq!(again, canonical);
        index.prepare(&[0, 0]).unwrap();
        index.matches(&[0, 0], &canonical[..n]).unwrap();
    }
    if let Some(([len], rest)) = input.split_first_chunk::<1>()
        && let Some((args, properties)) = rest.split_at_checked(usize::from(*len))
        && index.prepare(properties).is_ok()
    {
        let _ = index.matches(properties, args);
    }
    let _ = Publish::decode(1, input);
    let mut slot = [0; 4096];
    let mut out = [0; 8192];
    let Ok(Some((method, mut rest))) = Frame::decode(input, 4096) else {
        return;
    };
    let Ok(mut p) = Publish::decode(method.channel, method.payload) else {
        return;
    };
    for _ in 0..64 {
        let Ok(Some((frame, tail))) = Frame::decode(rest, 4096) else {
            break;
        };
        let accepted = p.push(frame, &mut slot);
        if accepted.is_ok() && frame.kind == Kind::Header {
            if p.expand_reply(
                &mut slot,
                Some(b"amq.rabbitmq.reply-to.00000000-0000-0000-0000-000000000001"),
            )
            .is_err()
            {
                break;
            }
        }
        match accepted {
            Ok(false) => assert!(p.message(&slot).is_none()),
            Ok(true) => {
                let message = p.message(&slot).unwrap();
                let keys = p.keys(&slot).unwrap();
                assert!((1..=17).contains(&keys.len()));
                assert_eq!(keys.clone().next(), Some(p.key()));
                let mut array = [0; amqp_sql_protocol::postgres::KEY_BYTES];
                amqp_sql_protocol::postgres::routing_keys(keys, false, &mut array).unwrap();
                amqp_sql_protocol::amqp091::distribution::visible_keys(p.key(), message.properties)
                    .unwrap()
                    .for_each(|_| {});
                assert!(validate_properties(message.properties).is_ok());
                let n = message.header(method.channel, &mut out, 8192).unwrap();
                assert_eq!(
                    Frame::decode(&out[..n], 8192).unwrap().unwrap().0.kind,
                    Kind::Header
                );
                let n = p.returned(&mut out).unwrap();
                assert_eq!(&out[23..23 + p.exchange().len()], p.exchange());
                assert_eq!(&out[24 + p.exchange().len()..n - 1], p.key());
                break;
            }
            Err(_) => break,
        }
        rest = tail;
    }
});
