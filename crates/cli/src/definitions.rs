//! Offline `RabbitMQ` definitions. No caller-supplied values become SQL source.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)] // Runs in a separate administrative process, before broker startup.
mod dump;
mod load;
mod table;

use crate::{accounts, migrate};
use core::time::Duration;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde_json::{Map, Value};
use std::{io::IsTerminal, process::ExitCode, time::Instant};

type Object = Map<String, Value>;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORDS: usize = 32768;
const SECTIONS: [&str; 9] = [
    "vhosts",
    "parameters",
    "permissions",
    "topic_permissions",
    "policies",
    "operator_policies",
    "exchanges",
    "queues",
    "bindings",
];

// Build only from expressions, never from programs supplied by a document.
// Export checks this same encoding against the active database grant.
fn grant_program(section: &str, row: &Object) -> Option<String> {
    for k in ["user", "vhost"] {
        if !accounts::valid_name(row.get(k)?.as_str()?) {
            return None;
        }
    }
    let write = row.get("write")?.as_str()?;
    let read = row.get("read")?.as_str()?;
    let program = match section {
        "permissions" => crate::pattern::policy([row.get("configure")?.as_str()?, write, read])?,
        "topic_permissions" => {
            crate::pattern::topic([row.get("exchange")?.as_str()?, write, read])?
        }
        _ => return None,
    };
    Some(hex(&program))
}

fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        for n in [b >> 4, b & 15] {
            output.push(char::from(if n < 10 { b'0' + n } else { b'a' + (n - 10) }));
        }
    }
    output
}

fn unhex(value: &Value) -> Option<Vec<u8>> {
    let s = value.as_str()?;
    if s.len() % 2 != 0 || s.len() > 4096 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    s.as_bytes()
        .chunks_exact(2)
        .map(|p| u8::from_str_radix(core::str::from_utf8(p).ok()?, 16).ok())
        .collect()
}

fn input() -> Option<Vec<u8>> {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        return None;
    }
    let start = Instant::now();
    let mut data = Vec::new();
    let mut block = [0; 8192];
    for _ in 0..=MAX_BYTES {
        let left = Duration::from_secs(10).checked_sub(start.elapsed())?;
        match poll(
            &mut [PollFd::new(&stdin, PollFlags::IN)],
            Some(&Timespec::try_from(left).ok()?),
        ) {
            Ok(1) => {}
            Err(rustix::io::Errno::INTR) => continue,
            _ => return None,
        }
        let n = match rustix::io::read(&stdin, &mut block) {
            Ok(n) => n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return None,
        };
        if n == 0 {
            return Some(data);
        }
        if data.len() + n > MAX_BYTES {
            return None;
        }
        data.extend_from_slice(block.get(..n)?);
    }
    None
}

fn output(mut data: &[u8]) -> Option<()> {
    let stdout = std::io::stdout();
    let start = Instant::now();
    for _ in 0..=data.len() {
        if data.is_empty() {
            return Some(());
        }
        let left = Duration::from_secs(10).checked_sub(start.elapsed())?;
        match poll(
            &mut [PollFd::new(&stdout, PollFlags::OUT)],
            Some(&Timespec::try_from(left).ok()?),
        ) {
            Ok(1) => {}
            Err(rustix::io::Errno::INTR) => continue,
            _ => return None,
        }
        // Keep writes within Linux PIPE_BUF after polling for capacity.
        let n = match rustix::io::write(&stdout, data.get(..data.len().min(4096))?) {
            Ok(n) => n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return None,
        };
        if n == 0 {
            return None;
        }
        data = data.get(n..)?;
    }
    None
}

pub fn import() -> ExitCode {
    let Some(data) = input() else {
        eprintln!("expected a definitions JSON document on stdin, at most 8 MiB within 10 seconds");
        return ExitCode::from(2);
    };
    let Some(sql) = load::script(&data) else {
        eprintln!(
            "invalid or unsupported definitions, expected vhosts, exchanges, queues, bindings, permissions and policies"
        );
        return ExitCode::from(2);
    };
    match migrate::execute(sql.as_bytes(), "amqp-sql-import") {
        Ok(result) if result.status.success() => ExitCode::SUCCESS,
        Ok(result) if result.status.code() == Some(3) => {
            eprintln!(
                "definitions import rolled back, check duplicate keys, declarations, targets, limits and schema"
            );
            ExitCode::FAILURE
        }
        _ => {
            eprintln!("definitions import not confirmed, inspect the database before retrying");
            ExitCode::FAILURE
        }
    }
}

pub fn export() -> ExitCode {
    let sql = [
        accounts::READ,
        "WITH policies AS (",
        include_str!("definitions/policies.sql"),
        "),",
        include_str!("definitions/export.sql"),
    ]
    .concat();
    let Some(data) = migrate::query(sql.as_bytes())
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| dump::document(&o.stdout))
    else {
        eprintln!("cannot export definitions, check schema, argument encoding and size limits");
        return ExitCode::FAILURE;
    };
    if output(&data).is_none() {
        eprintln!("cannot write definitions");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;
    proptest! {
        #[test]
        fn typed_fields(keys in prop::collection::btree_map("[a-z]{1,14}",(any::<i64>(),any::<bool>(),"[a-zé]{0,20}"),0..18)){
            let mut fields=Object::new();
            for (k,(n,v,s)) in keys{
                fields.insert(k,json!({"items":[n,v,s,null]}));
            }
            let bytes=table::encode(&fields).ok_or_else(||TestCaseError::fail("encoding"))?;
            prop_assert_eq!(table::decode(&bytes),Some(fields));
        }

        #[test]
        fn queue_settings_roundtrip(limit in 0i64..=i64::MAX,ttl in 0i64..1<<53,level in 1u8..=255){
            let mut settings=limit.to_be_bytes().to_vec();
            settings.extend((-1i64).to_be_bytes());
            settings.extend(0i64.to_be_bytes());
            settings.extend(ttl.to_be_bytes());
            settings.extend([1,0,level]);
            let rows=format!("[\"vhosts\",{{\"name\":\"/\"}}]\n{}",
                json!(["queues",{"name":"work","vhost":"/","type":"classic","durable":true,"auto_delete":false,
                        "meta":"","settings":hex(&settings),"timeout":0,"dlx":null,"dead_key":null}]));
            let data=dump::document(rows.as_bytes()).ok_or_else(||TestCaseError::fail("export"))?;
            let result:Value=serde_json::from_slice(&data)?;
            let args=result.get("queues").and_then(|v|v.get(0)).and_then(|v|v.get("arguments")).ok_or_else(||TestCaseError::fail("args"))?;
            prop_assert_eq!(args.get("x-max-length"),Some(&json!(limit)));
            prop_assert_eq!(args.get("x-message-ttl"),Some(&json!(ttl)));
            prop_assert_eq!(args.get("x-max-priority"),Some(&json!(level)));
            prop_assert!(load::script(&data).is_some());
        }
    }
}
