//! Import only advisory metadata. No value here selects a route or authorizes a hop.
use super::{Death, Error, HISTORY, Writer, distribution, headers, publish, string};

const MAX_ENTRIES: usize = 64;
const MAX_FIELDS: usize = 16;

#[derive(Clone, Copy)]
struct Record<'a> {
    queue: &'a [u8],
    reason: &'a [u8],
    exchange: &'a [u8],
    keys: &'a [u8],
    count: i64,
    time: Option<u64>,
    last: Option<u64>,
    ttl: Option<&'a [u8]>,
}

fn text(value: &[u8]) -> Option<&[u8]> {
    let v = string(value).ok()?;
    (v.len() <= 255 && !v.contains(&0) && core::str::from_utf8(v).is_ok()).then_some(v)
}

fn timestamp(value: &[u8]) -> Option<u64> {
    let [b'T', data @ ..] = value else {
        return None;
    };
    let seconds = u64::from_be_bytes(data.try_into().ok()?);
    i64::try_from(seconds).ok()?.checked_mul(1000)?;
    Some(seconds)
}

fn routing_keys(value: &[u8]) -> Option<&[u8]> {
    let [b'A', bytes @ ..] = value else {
        return None;
    };
    let (mut items, []) = publish::long(bytes).ok()? else {
        return None;
    };
    for _ in 0..=distribution::EXTRA {
        if items.is_empty() {
            break;
        }
        let [b'S', rest @ ..] = items else {
            return None;
        };
        let (key, tail) = publish::long(rest).ok()?;
        if key.len() > 255 || core::str::from_utf8(key).is_err() {
            return None;
        }
        items = tail;
    }
    items.is_empty().then_some(value)
}

impl<'a> Record<'a> {
    fn read(mut table: &'a [u8]) -> Option<Self> {
        let (mut queue, mut reason, mut exchange, mut keys) = (None, None, None, None);
        let (mut count, mut time, mut last, mut ttl) = (None, None, None, None);
        for _ in 0..MAX_FIELDS {
            if table.is_empty() {
                break;
            }
            let f = headers::field(table).ok()?;
            table = f.tail;
            let v = f.value;
            let duplicate = match f.name {
                b"queue" => queue.replace(text(v)?).is_some(),
                b"reason" => reason.replace(text(v)?).is_some(),
                b"exchange" => exchange.replace(text(v)?).is_some(),
                b"routing-keys" => keys.replace(routing_keys(v)?).is_some(),
                b"count" => count.replace(headers::argument_integer(v).ok()?).is_some(),
                b"time" => time.replace(timestamp(v)?).is_some(),
                b"last-time" => last.replace(timestamp(v)?).is_some(),
                b"original-expiration" => {
                    let ms = text(v)?;
                    publish::milliseconds(ms).ok()?;
                    ttl.replace(ms).is_some()
                }
                _ => continue,
            };
            if duplicate {
                return None;
            }
        }
        let count = count.unwrap_or(1);
        let queue = queue?;
        let reason = reason?;
        if !table.is_empty() || count <= 0 || queue.is_empty() || !super::valid_reason(reason) {
            return None;
        }
        Some(Self {
            queue,
            reason,
            exchange: exchange?,
            keys: keys?,
            count,
            time,
            last,
            ttl,
        })
    }

    fn write(self, w: &mut Writer<'_>) -> Result<(), Error> {
        let start = w.begin(b"F")?;
        w.string(b"queue", self.queue)?;
        w.string(b"reason", self.reason)?;
        w.put(b"\x05countL")?;
        w.put(&self.count.to_be_bytes())?;
        if let Some(t) = self.last.or(self.time) {
            w.put(b"\x09last-timeT")?;
            w.put(&t.to_be_bytes())?;
        }
        if let Some(t) = self.time {
            w.put(b"\x04timeT")?;
            w.put(&t.to_be_bytes())?;
        }
        w.string(b"exchange", self.exchange)?;
        w.put(b"\x0crouting-keys")?;
        w.put(self.keys)?;
        if let Some(ttl) = self.ttl {
            w.string(b"original-expiration", ttl)?;
        }
        w.end(start)
    }
}

fn collect<'a>(
    death: &Death<'_>,
    mut items: &'a [u8],
    records: &mut [Option<Record<'a>>],
) -> Option<i64> {
    let mut current = 1i64;
    for _ in 0..MAX_ENTRIES {
        if items.is_empty() {
            break;
        }
        let [b'F', bytes @ ..] = items else {
            return None;
        };
        let (table, tail) = publish::long(bytes).ok()?;
        items = tail;
        let record = Record::read(table)?;
        if record.queue == death.source && record.reason == death.reason {
            current = current.saturating_add(record.count);
            continue;
        }
        for slot in &mut *records {
            match slot {
                Some(r) if r.queue == record.queue && r.reason == record.reason => {
                    r.count = r.count.saturating_add(record.count);
                    break;
                }
                None => {
                    *slot = Some(record);
                    break;
                }
                _ => {}
            }
        }
    }
    items.is_empty().then_some(current)
}

pub(super) fn write(
    death: &Death<'_>,
    w: &mut Writer<'_>,
    props: &[u8],
    ttl: Option<&[u8]>,
    items: &[u8],
) -> Result<(), Error> {
    let mut records = [None; HISTORY - 1];
    let Some(count) = collect(death, items, &mut records) else {
        return death.entry(w, props, ttl, 1);
    };
    death.entry(w, props, ttl, count)?;
    for record in records.into_iter().flatten() {
        record.write(w)?;
    }
    Ok(())
}
