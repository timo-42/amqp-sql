use super::{MAX_BYTES, MAX_RECORDS, Object, SECTIONS, Value, accounts, hex, table, unhex};
use amqp_sql_core::Limits;
use amqp_sql_protocol::amqp091::{headers, queue, topology};
use core::fmt::Write;
use serde_json::json;

fn name<'a>(row: &'a Object, key: &str) -> Option<&'a str> {
    row.get(key)?.as_str().filter(|n| accounts::valid_name(n))
}

fn boolean(row: &Object, key: &str, default: bool) -> Option<bool> {
    row.get(key).map_or(Some(default), Value::as_bool)
}

fn short(buf: &mut Vec<u8>, s: &str) -> Option<()> {
    buf.push(u8::try_from(s.len()).ok()?);
    buf.extend(s.as_bytes());
    Some(())
}

fn arguments(row: &Object, buf: &mut Vec<u8>, queue: bool) -> Option<()> {
    let mut args = match row.get("arguments") {
        None => Object::new(),
        Some(v) => v.as_object()?.clone(),
    };
    if queue && let Some(kind) = row.get("type") {
        if !matches!(kind.as_str()?, "classic" | "quorum" | "stream") {
            return None;
        }
        if args
            .insert("x-queue-type".into(), kind.clone())
            .is_some_and(|t| t != *kind)
        {
            return None;
        }
    }
    let mut bytes = Vec::new();
    if let Some(raw) = row.get("amqp_sql_arguments") {
        bytes = unhex(raw)?;
        for (key, value) in table::decode(&bytes)? {
            if args.remove(&key)? != value {
                return None;
            }
        }
    }
    bytes.extend(table::encode(&args)?);
    if bytes.len() > headers::MAX_ARGUMENTS {
        return None;
    }
    buf.extend(u32::try_from(bytes.len()).ok()?.to_be_bytes());
    buf.extend(bytes);
    Some(())
}

fn queue_row(row: &Object) -> Option<Value> {
    let n = name(row, "name")?;
    if n.starts_with("amq.") || boolean(row, "exclusive", false)? {
        return None;
    }
    let mut buf = vec![0, 50, 0, 10, 0, 0];
    short(&mut buf, n)?;
    buf.push(
        2 * u8::from(boolean(row, "durable", true)?)
            + 8 * u8::from(boolean(row, "auto_delete", false)?),
    );
    arguments(row, &mut buf, true)?;
    let q = queue::decode(&buf).ok()?;
    let mut meta = [0; queue::METADATA_BYTES];
    let len = q.metadata(&mut meta).ok()?;
    let overflow = if q.reject_dlx {
        2
    } else {
        q.reject_publish.map_or(-1, i32::from)
    };
    Some(json!({
        "vhost":name(row,"vhost")?, "name":n, "durable":q.durable,"auto":q.auto_delete,
        "max":q.max_length.unwrap_or(-1),"bytes":q.max_bytes.unwrap_or(-1),"overflow":overflow,
        "ttl":q.message_ttl.unwrap_or(-1),"expires":q.expires.unwrap_or(-1),
        "single":q.single_active.unwrap_or(false),"priority":q.max_priority.unwrap_or(0),
        "limit":q.delivery_limit.unwrap_or(-2),"dlx":q.dead_exchange.map(hex),"key":q.dead_key.map(hex),
        "timeout":q.consumer_timeout,"stream":q.stream,"age":q.max_age_ms.unwrap_or(-1),"quorum":q.quorum,"metadata":hex(meta.get(..len)?)
    }))
}

fn topology_row(row: &Object, declare: bool) -> Option<Value> {
    let source = name(row, if declare { "name" } else { "source" })?;
    let mut data = Vec::new();
    let dest;
    let op;
    if declare {
        dest = "";
        op = "declare";
        data.extend([0, 40, 0, 10, 0, 0]);
        short(&mut data, source)?;
        short(&mut data, name(row, "type")?)?;
        data.push(
            2 * u8::from(boolean(row, "durable", true)?)
                + 4 * u8::from(boolean(row, "auto_delete", false)?)
                + 8 * u8::from(boolean(row, "internal", false)?),
        );
    } else {
        dest = name(row, "destination")?;
        match row.get("destination_type")?.as_str()? {
            "queue" => {
                op = "bind";
                data.extend([0, 50, 0, 20, 0, 0]);
            }
            "exchange" => {
                op = "link";
                data.extend([0, 40, 0, 30, 0, 0]);
            }
            _ => return None,
        }
        short(&mut data, dest)?;
        short(&mut data, source)?;
        short(&mut data, row.get("routing_key")?.as_str()?)?;
        data.push(0);
    }
    arguments(row, &mut data, false)?;
    let req = topology::decode(&data).ok()?;
    let mut sorted = [0; headers::MAX_ARGUMENTS];
    let (args, meta) = if declare {
        let len = headers::exchange_metadata(req.metadata, &mut sorted).ok()?;
        // The declaration codec intentionally drops non-extension exchange
        // fields. Do not silently lose them on a definitions import.
        if table::decode(req.metadata)?
            .keys()
            .any(|k| k != "alternate-exchange" && !k.starts_with("x-"))
        {
            return None;
        }
        (hex(req.arguments), hex(sorted.get(..len)?))
    } else {
        let len = headers::canonical(req.arguments, &mut sorted).ok()?;
        (hex(sorted.get(..len)?), String::new())
    };
    Some(
        json!({"vhost":name(row,"vhost")?,"op":op,"source":source,"destination":dest,
        "type":core::str::from_utf8(req.kind).ok()?,"key":hex(req.key),"flags":req.flags,
        "args":args,"metadata":meta}),
    )
}

fn policy(row: &Object, operator: bool) -> Option<Value> {
    let mut definition = row.get("definition")?.as_object()?.clone();
    let scope = row.get("apply-to")?.as_str()?;
    if definition.is_empty() || !matches!(scope, "queues" | "exchanges" | "streams") {
        return None;
    }
    for (k, v) in &mut definition {
        if scope == "streams" {
            match k.as_str() {
                "max-age" if !operator => {
                    let seconds = queue::interval_ms(v.as_str()?.as_bytes())? / 1000;
                    *v = Value::String(format!("{seconds}s"));
                }
                "max-length-bytes" if v.as_i64()? >= 0 => {}
                _ => return None,
            }
        } else if scope == "exchanges" {
            if k != "alternate-exchange" || !accounts::valid_name(v.as_str()?) {
                return None;
            }
        } else {
            match k.as_str() {
                "dead-letter-exchange" | "dead-letter-routing-key" if v.as_str()?.len() <= 255 => {}
                "overflow" if matches!(v.as_str()?, "drop-head" | "reject-publish") => {}
                "delivery-limit" | "max-length" | "max-length-bytes" | "expires"
                | "consumer-timeout"
                    if v.is_i64() => {}
                _ => return None,
            }
        }
    }
    let pattern = name(row, "pattern")?;
    let program = crate::pattern::compile(pattern)?;
    let priority = i32::try_from(row.get("priority").map_or(Some(0), Value::as_i64)?).ok()?;
    Some(
        json!({"vhost":name(row,"vhost")?,"name":name(row,"name")?,"pattern":pattern,"program":hex(&program),
        "priority":priority,"operator":operator,"scope":scope,"definition":definition}),
    )
}

fn limits(value: &Value) -> Option<&Object> {
    let limits = value.as_object()?;
    for (key, n) in limits {
        if !matches!(
            key.as_str(),
            "max-connections" | "max-queues" | "max-channels"
        ) || !(-1..=i64::from(u32::MAX)).contains(&n.as_i64()?)
        {
            return None;
        }
    }
    Some(limits)
}

fn vhost(row: &Object) -> Option<Value> {
    for (k, v) in row {
        match k.as_str() {
            "name" | "limits" => (),
            "metadata" if v.as_object()?.iter().all(|(k, v)| default_metadata(k, v)) => (),
            _ if default_metadata(k, v) => (),
            _ => return None,
        }
    }
    let mut result = json!({"vhost":name(row,"name")?});
    if let Some(value) = row.get("limits") {
        result
            .as_object_mut()?
            .insert("limits".into(), Value::Object(limits(value)?.clone()));
    }
    Some(result)
}

fn default_metadata(key: &str, value: &Value) -> bool {
    match key {
        "default_queue_type" => value == "classic" || value.is_null(),
        "description" => value == "",
        "tags" => value.as_array().is_some_and(Vec::is_empty),
        "protected_from_deletion" => value == false,
        _ => false,
    }
}

fn record(section: &str, row: &Object) -> Option<Value> {
    let allowed: &[&str] = match section {
        "vhosts" => return vhost(row),
        "permissions" => &["user", "vhost", "configure", "write", "read"],
        "topic_permissions" => &["user", "vhost", "exchange", "write", "read"],
        "parameters" => &["component", "name", "vhost", "value"],
        "queues" => &[
            "name",
            "vhost",
            "durable",
            "auto_delete",
            "exclusive",
            "type",
            "arguments",
            "amqp_sql_arguments",
        ],
        "exchanges" => &[
            "name",
            "vhost",
            "durable",
            "auto_delete",
            "internal",
            "type",
            "arguments",
            "amqp_sql_arguments",
        ],
        "bindings" => &[
            "source",
            "vhost",
            "destination",
            "destination_type",
            "routing_key",
            "arguments",
            "amqp_sql_arguments",
        ],
        "policies" | "operator_policies" => &[
            "name",
            "vhost",
            "apply-to",
            "pattern",
            "priority",
            "definition",
        ],
        _ => return None,
    };
    if row.keys().any(|k| !allowed.contains(&k.as_str())) {
        return None;
    }
    match section {
        "permissions" | "topic_permissions" => {
            let program = super::grant_program(section, row)?;
            let mut out = row.clone();
            out.insert("program".into(), program.into());
            Some(Value::Object(out))
        }
        "parameters" if row.get("component")? == "vhost-limits" && row.get("name")? == "limits" => {
            Some(json!({"vhost":name(row,"vhost")?, "limits":limits(row.get("value")?)?}))
        }
        "policies" | "operator_policies" => policy(row, section == "operator_policies"),
        "queues" => queue_row(row),
        "bindings" | "exchanges" => topology_row(row, section == "exchanges"),
        _ => None,
    }
}

pub(super) fn script(data: &[u8]) -> Option<String> {
    if data.len() > MAX_BYTES {
        return None;
    }
    let start = std::time::Instant::now();
    let doc: Object = serde_json::from_slice(data).ok()?;
    for (k, v) in &doc {
        if !SECTIONS.contains(&k.as_str())
            && !matches!(
                k.as_str(),
                "rabbit_version"
                    | "rabbitmq_version"
                    | "product_name"
                    | "product_version"
                    | "format"
            )
            && !v.as_array().is_some_and(Vec::is_empty)
        {
            return None;
        }
    }
    let mut sql = String::from(accounts::WRITE);
    sql.push_str("CREATE TEMP TABLE defs (seq bigint GENERATED ALWAYS AS IDENTITY,section text,data text) ON COMMIT DROP;
        COPY pg_temp.defs(section,data) FROM STDIN;\nraw\t");
    sql.push_str(&hex(data));
    sql.push('\n');
    let mut count = 0;
    for section in SECTIONS {
        let Some(items) = doc.get(section) else {
            continue;
        };
        let items = items.as_array()?;
        if matches!(section, "policies" | "operator_policies") && items.len() > 2048 {
            return None;
        }
        for item in items {
            count += 1;
            if count > MAX_RECORDS || start.elapsed() >= core::time::Duration::from_secs(10) {
                return None;
            }
            let normalized = record(section, item.as_object()?)?;
            let bytes = serde_json::to_vec(&normalized).ok()?;
            writeln!(sql, "{section}\t{}", hex(&bytes)).ok()?;
            if sql.len() > 8 * MAX_BYTES {
                return None;
            }
        }
    }
    if count == 0 {
        return None;
    }
    let limits = Limits::DEFAULT;
    sql.push_str("\\.\nCREATE TEMP VIEW definition_policies AS ");
    sql.push_str(include_str!("policies.sql"));
    sql.push_str(";\n");
    writeln!(sql,"DO $import$ DECLARE max_hosts constant bigint:={}; exchange_cap constant bigint:={};
        queue_cap constant bigint:={}; binding_cap constant bigint:={}; byte_cap constant bigint:={};
        lease_cap constant bigint:={};",limits.max_vhosts,limits.max_exchanges,limits.max_queues,limits.max_bindings,
        i64::from(limits.max_message_size)*i64::from(limits.message_buffers),limits.max_unacked_total).ok()?;
    sql.push_str(include_str!("import.sql"));
    Some(sql)
}
