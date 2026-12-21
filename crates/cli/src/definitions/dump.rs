use super::{MAX_BYTES, MAX_RECORDS, Object, SECTIONS, Value, hex, table, unhex};
use amqp_sql_protocol::amqp10::{Error, management::visit_arguments};

fn option(tag: u8, data: &[u8]) -> Option<Value> {
    Some(match tag {
        0xa1 => core::str::from_utf8(data).ok()?.into(),
        0x41 => true.into(),
        0x70 => u32::from_be_bytes(data.try_into().ok()?).into(),
        0x71 => i32::from_be_bytes(data.try_into().ok()?).into(),
        0x81 => i64::from_be_bytes(data.try_into().ok()?).into(),
        _ => return None,
    })
}

fn queue(row: &mut Object, args: &mut Object) -> Option<()> {
    let settings = unhex(&row.remove("settings")?)?;
    let timeout = u32::try_from(row.remove("timeout")?.as_u64()?).ok()?;
    let exchange = row.remove("dlx")?;
    let key = row.remove("dead_key")?;
    visit_arguments(
        &settings,
        row.get("type")? == "quorum",
        timeout,
        exchange.as_str().map(str::as_bytes),
        key.as_str().map(str::as_bytes),
        &mut |name, tag, bytes| {
            let k = core::str::from_utf8(name).map_err(|_| Error::Encoding)?;
            let v = option(tag, bytes).ok_or(Error::Encoding)?;
            if args.insert(k.to_owned(), v).is_some() {
                return Err(Error::Encoding);
            }
            Ok(())
        },
    )
    .ok()
}

fn arguments(section: &str, row: &mut Object) -> Option<()> {
    let wire = unhex(&row.remove("meta")?)?;
    let mut args = table::decode(&wire)?;
    // JSON cannot distinguish integer widths, binary and string tags, or
    // order within nested tables. Retain the checked bytes only when needed.
    if table::encode(&args).as_deref() != Some(&wire) {
        row.insert("amqp_sql_arguments".into(), hex(&wire).into());
    }
    if section == "queues" {
        queue(row, &mut args)?;
    }
    if section == "exchanges" {
        let alternate = row.remove("alternate")?;
        if alternate != "" {
            args.insert("alternate-exchange".into(), alternate);
        }
    }
    row.insert("arguments".into(), Value::Object(args));
    Some(())
}

pub(super) fn document(data: &[u8]) -> Option<Vec<u8>> {
    if data.len() > 2 * MAX_BYTES {
        return None;
    }
    let start = std::time::Instant::now();
    let mut result: Object = SECTIONS
        .into_iter()
        .map(|s| (s.into(), Value::Array(Vec::new())))
        .collect();
    for (i, line) in core::str::from_utf8(data).ok()?.lines().enumerate() {
        if i >= MAX_RECORDS || start.elapsed() >= core::time::Duration::from_secs(10) {
            return None;
        }
        let (section, mut row): (String, Object) = serde_json::from_str(line).ok()?;
        if matches!(section.as_str(), "permissions" | "topic_permissions")
            && row.remove("program")? != super::grant_program(&section, &row)?
        {
            return None;
        }
        if matches!(section.as_str(), "queues" | "exchanges" | "bindings") {
            arguments(&section, &mut row)?;
        }
        result
            .get_mut(&section)?
            .as_array_mut()?
            .push(Value::Object(row));
    }
    if result.get("vhosts")?.as_array()?.is_empty() {
        return None;
    }
    let mut output = serde_json::to_vec(&result).ok()?;
    output.push(b'\n');
    (output.len() <= MAX_BYTES).then_some(output)
}
