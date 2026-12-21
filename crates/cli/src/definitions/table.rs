//! Conversion between definitions arguments and Basic field table payloads.
//! Both directions use an explicit stack and the protocol's table byte bound.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)] // Offline administration, before broker startup.
use amqp_sql_protocol::amqp091::{headers::MAX_ARGUMENTS, publish::value_tail};
use serde_json::{Map, Value};

type Object = Map<String, Value>;

fn scalar(tag: u8, data: &[u8]) -> Option<Value> {
    Some(match tag {
        b't' if matches!(data, [0 | 1]) => Value::Bool(data == [1]),
        b'V' => Value::Null,
        b'b' => i8::from_be_bytes(data.try_into().ok()?).into(),
        b'B' => u8::from_be_bytes(data.try_into().ok()?).into(),
        b's' => i16::from_be_bytes(data.try_into().ok()?).into(),
        b'u' => u16::from_be_bytes(data.try_into().ok()?).into(),
        b'I' => i32::from_be_bytes(data.try_into().ok()?).into(),
        b'i' => u32::from_be_bytes(data.try_into().ok()?).into(),
        b'L' => i64::from_be_bytes(data.try_into().ok()?).into(),
        b'l' | b'T' => u64::from_be_bytes(data.try_into().ok()?).into(),
        b'd' => serde_json::Number::from_f64(f64::from_be_bytes(data.try_into().ok()?))?.into(),
        b'f' => serde_json::Number::from_f64(f64::from(f32::from_be_bytes(data.try_into().ok()?)))?
            .into(),
        b'S' | b'x' => core::str::from_utf8(data.get(4..)?).ok()?.into(),
        b'D' => {
            let (&scale, raw) = data.split_first()?;
            let n = i32::from_be_bytes(raw.try_into().ok()?);
            serde_json::Number::from_f64(f64::from(n) / 10_f64.powi(i32::from(scale)))?.into()
        }
        _ => return None,
    })
}

fn append(parent: &mut Value, key: Option<&str>, child: Value) -> Option<()> {
    match parent {
        Value::Array(values) => values.push(child),
        Value::Object(map) => {
            if map.insert(key?.to_owned(), child).is_some() {
                return None;
            }
        }
        _ => return None,
    }
    Some(())
}

pub fn decode(mut input: &[u8]) -> Option<Object> {
    if input.len() > MAX_ARGUMENTS {
        return None;
    }
    let mut stack = Vec::new();
    let mut parent = Value::Object(Object::new());
    for _ in 0..=2 * input.len() {
        if input.is_empty() {
            let Some((mut outer, key, rest)) = stack.pop() else {
                let Value::Object(args) = parent else {
                    return None;
                };
                return Some(args);
            };
            append(&mut outer, key, parent)?;
            parent = outer;
            input = rest;
            continue;
        }
        let key = if parent.is_object() {
            let (&len, rest) = input.split_first()?;
            let (name, rest) = rest.split_at_checked(usize::from(len))?;
            input = rest;
            Some(core::str::from_utf8(name).ok()?)
        } else {
            None
        };
        let (&tag, rest) = input.split_first()?;
        input = value_tail(tag, rest).ok()?;
        let data = rest.get(..rest.len() - input.len())?;
        if matches!(tag, b'A' | b'F') {
            if stack.len() >= 16 {
                return None;
            }
            stack.push((parent, key, input));
            input = data.get(4..)?;
            parent = if tag == b'A' {
                Value::Array(Vec::new())
            } else {
                Value::Object(Object::new())
            };
        } else {
            append(&mut parent, key, scalar(tag, data)?)?;
        }
    }
    None
}

enum Task<'a> {
    Field(Option<&'a str>, &'a Value),
    Close(usize),
}

fn number(n: &serde_json::Number, buf: &mut Vec<u8>) -> Option<()> {
    if let Some(i) = n.as_i64() {
        if let Ok(small) = i32::try_from(i) {
            buf.push(b'I');
            buf.extend(small.to_be_bytes());
        } else {
            buf.push(b'L');
            buf.extend(i.to_be_bytes());
        }
    } else if let Some(u) = n.as_u64() {
        buf.push(b'l');
        buf.extend(u.to_be_bytes());
    } else {
        buf.push(b'd');
        buf.extend(n.as_f64()?.to_be_bytes());
    }
    Some(())
}

pub fn encode(args: &Object) -> Option<Vec<u8>> {
    if args.len() > 256 {
        return None;
    }
    let mut tasks: Vec<_> = args
        .iter()
        .rev()
        .map(|(k, v)| Task::Field(Some(k.as_str()), v))
        .collect();
    let mut buf = Vec::new();
    let mut depth = 0usize;
    for _ in 0..=2 * MAX_ARGUMENTS {
        if buf.len() > MAX_ARGUMENTS || tasks.len() > MAX_ARGUMENTS {
            return None;
        }
        let Some(task) = tasks.pop() else {
            return Some(buf);
        };
        let (key, value) = match task {
            Task::Field(key, value) => (key, value),
            Task::Close(at) => {
                let len = u32::try_from(buf.len().checked_sub(at + 4)?).ok()?;
                buf.get_mut(at..at + 4)?.copy_from_slice(&len.to_be_bytes());
                depth = depth.checked_sub(1)?;
                continue;
            }
        };
        if let Some(k) = key {
            buf.push(u8::try_from(k.len()).ok()?);
            buf.extend(k.as_bytes());
        }
        match value {
            Value::Null => buf.push(b'V'),
            Value::Bool(v) => buf.extend([b't', u8::from(*v)]),
            Value::Number(n) => number(n, &mut buf)?,
            Value::String(s) => {
                if s.len() > MAX_ARGUMENTS {
                    return None;
                }
                buf.push(b'S');
                buf.extend(u32::try_from(s.len()).ok()?.to_be_bytes());
                buf.extend(s.as_bytes());
            }
            Value::Array(_) | Value::Object(_) => {
                depth += 1;
                if depth > 16 {
                    return None;
                }
                buf.push(if value.is_array() { b'A' } else { b'F' });
                tasks.push(Task::Close(buf.len()));
                buf.extend([0; 4]);
                if let Some(items) = value.as_array() {
                    if items.len() > MAX_ARGUMENTS {
                        return None;
                    }
                    tasks.extend(items.iter().rev().map(|v| Task::Field(None, v)));
                } else {
                    let map = value.as_object()?;
                    if map.len() > 256 {
                        return None;
                    }
                    tasks.extend(
                        map.iter()
                            .rev()
                            .map(|(k, v)| Task::Field(Some(k.as_str()), v)),
                    );
                }
            }
        }
    }
    None
}
