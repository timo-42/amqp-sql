//! Exchange declarations, exchange and queue bindings with typed binding arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request<'a> {
    pub reply: [u8; 4],
    pub exchange: &'a [u8],
    pub kind: &'a [u8],
    /// Destination queue or destination exchange for exchange.bind/unbind.
    pub queue: &'a [u8],
    /// UTF-8 alternate name for declarations, field table contents for bindings.
    pub arguments: &'a [u8],
    /// Original exchange table when extension metadata is present.
    pub metadata: &'a [u8],
    pub key: &'a [u8],
    pub flags: u8,
    pub no_wait: bool,
}

/// Strip CR and LF from a decoded queue or exchange declaration name.
/// Other short strings, especially routing keys, retain their exact bytes.
/// # Errors
/// Invalid short string or a nonempty name reduced to the empty default.
pub fn declared_name<'a>(name: &'a [u8], scratch: &'a mut [u8; 255]) -> Result<&'a [u8], u16> {
    if name.len() > scratch.len() {
        return Err(406);
    }
    if !name.contains(&b'\r') && !name.contains(&b'\n') {
        return Ok(name);
    }
    let mut len = 0;
    for &byte in name {
        if !matches!(byte, b'\r' | b'\n') {
            *scratch.get_mut(len).ok_or(406u16)? = byte;
            len += 1;
        }
    }
    if len == 0 {
        return Err(406);
    }
    scratch.get(..len).ok_or(406)
}

fn short(data: &[u8]) -> Result<(&[u8], &[u8]), u16> {
    let (&n, rest) = data.split_first().ok_or(502u16)?;
    rest.split_at_checked(usize::from(n)).ok_or(502)
}

fn name(data: &[u8]) -> Result<(&[u8], &[u8]), u16> {
    let (value, rest) = short(data)?;
    if value.contains(&0) || core::str::from_utf8(value).is_err() {
        return Err(406);
    }
    Ok((value, rest))
}

fn declaration<'a>(rest: &'a [u8], request: &mut Request<'a>) -> Result<(), u16> {
    let (table, []) = super::publish::long(rest).map_err(|_| 406u16)? else {
        return Err(406);
    };
    if table.len() > super::headers::MAX_ARGUMENTS {
        return Err(406);
    }
    let mut fields = table;
    for _ in 0..256 {
        if fields.is_empty() {
            break;
        }
        let field = super::headers::field(fields).map_err(|_| 406u16)?;
        fields = field.tail;
        if field.name != b"alternate-exchange" {
            if field.name.is_empty()
                || field.name.contains(&0)
                || core::str::from_utf8(field.name).is_err()
            {
                return Err(406);
            }
            // Keep the entire table for nested value and duplicate checks.
            request.metadata = table;
            continue;
        }
        let ([b'S', value @ ..], []) = (field.value, request.arguments) else {
            return Err(406);
        };
        let (target, []) = super::publish::long(value).map_err(|_| 406u16)? else {
            return Err(406);
        };
        if !(1..=255).contains(&target.len())
            || target.contains(&0)
            || core::str::from_utf8(target).is_err()
        {
            return Err(406);
        }
        request.arguments = target;
    }
    if !fields.is_empty() {
        return Err(406);
    }
    Ok(())
}

/// # Errors
/// Returns an AMQP reply code on malformed or unsupported operations.
pub fn decode(payload: &[u8]) -> Result<Request<'_>, u16> {
    let [0, class, 0, method, 0, 0, rest @ ..] = payload else {
        return Err(502);
    };
    let (queue, rest) = if matches!((*class, *method), (50, _) | (40, 30 | 40)) {
        name(rest)?
    } else {
        (&[][..], rest)
    };
    let (exchange, rest) = name(rest)?;
    let mut request = Request {
        reply: [0, *class, 0, 0],
        exchange,
        queue,
        kind: b"",
        key: b"",
        metadata: b"",
        arguments: b"",
        flags: 0,
        no_wait: false,
    };
    let response = match (*class, *method) {
        (40, 10) => {
            let (kind, rest) = name(rest)?;
            let (&flags, rest) = rest.split_first().ok_or(406u16)?;
            declaration(rest, &mut request)?;
            if flags & !31 != 0 {
                return Err(502);
            }
            if flags & 1 == 0
                && !matches!(
                    kind,
                    b"fanout"
                        | b"topic"
                        | b"direct"
                        | b"headers"
                        | b"x-local-random"
                        | b"x-modulus-hash"
                )
            {
                return Err(406);
            }
            request.kind = kind;
            request.flags = flags;
            request.no_wait = flags & 16 != 0;
            11
        }
        (40, 20) => {
            let [flags @ 0..=3] = rest else {
                return Err(502);
            };
            if exchange.starts_with(b"amq.") {
                return Err(403);
            }
            request.flags = *flags;
            request.no_wait = flags & 2 != 0;
            21
        }
        (40, 30 | 40) | (50, 20 | 50) => {
            if *class == 40 && queue.is_empty() {
                return Err(403);
            }
            let (key, rest) = short(rest)?;
            request.key = key;
            let fields = if *method == 50 {
                rest
            } else {
                let [wait @ 0..=1, rest @ ..] = rest else {
                    return Err(406);
                };
                request.no_wait = *wait != 0;
                rest
            };
            let (arguments, []) = super::publish::long(fields).map_err(|_| 406u16)? else {
                return Err(406);
            };
            if arguments.len() > super::headers::MAX_ARGUMENTS {
                return Err(406);
            }
            super::publish::table(arguments).map_err(|_| 406u16)?;
            request.arguments = arguments;
            match *method {
                20 => 21,
                30 => 31,
                _ => 51,
            }
        }
        _ => return Err(502),
    };
    if exchange.is_empty() && !(response == 11 && request.flags & 1 != 0) {
        return Err(403);
    }
    request.reply = [0, *class, 0, response];
    Ok(request)
}
