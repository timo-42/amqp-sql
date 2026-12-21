//! Offline administration via the same bounded psql pipe as migration.
#![allow(clippy::disallowed_types, clippy::disallowed_methods)] // Runs only in the offline CLI.
use core::{fmt::Write, time::Duration};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::{io::IsTerminal, process::ExitCode, time::Instant};
use zeroize::Zeroizing;

fn password() -> Option<Zeroizing<[u8; 256]>> {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        return None;
    }
    let mut buf = Zeroizing::new([0; 256]);
    let start = Instant::now();
    let mut pos = 0usize;
    for _ in 0..1024 {
        let byte = buf.get_mut(pos)?;
        let left = Duration::from_secs(10).checked_sub(start.elapsed())?;
        let timeout = Timespec::try_from(left).ok()?;
        match poll(&mut [PollFd::new(&stdin, PollFlags::IN)], Some(&timeout)) {
            Ok(1) => {}
            Err(rustix::io::Errno::INTR) => continue,
            _ => return None,
        }
        let n = match rustix::io::read(&stdin, core::slice::from_mut(byte)) {
            Ok(n) => n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return None,
        };
        if n == 0 {
            return Some(buf);
        }
        match *byte {
            b'\n' => {
                *byte = 0;
                return Some(buf);
            }
            0 | b'\r' => return None,
            _ => pos += 1,
        }
    }
    None
}

pub(super) const WRITE:&str="BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='500ms';
SET LOCAL statement_timeout='5s';
DO $$ BEGIN
 IF (SELECT version FROM amqp.schema_version) IS DISTINCT FROM 76 OR NOT current_setting('fsync')::boolean THEN
    RAISE EXCEPTION 'incompatible schema or durability';
 END IF;
 IF current_setting('synchronous_commit') <> 'remote_apply' THEN
    PERFORM set_config('synchronous_commit','on',true);
 END IF;
END $$;
";
const START:&str="CREATE TEMP TABLE account_input (name text,salt text,digest text,policy text,cfg text,wr text,rd text) ON COMMIT DROP;
COPY pg_temp.account_input FROM STDIN;
";

fn hex(sql: &mut String, data: &[u8]) -> Option<()> {
    for b in data {
        write!(sql, "{b:02x}").ok()?;
    }
    Some(())
}
pub(crate) fn valid_name(name: &str) -> bool {
    (1..=255).contains(&name.len()) && !name.chars().any(char::is_control)
}

pub(super) const READ: &str = "BEGIN READ ONLY;
    SET LOCAL search_path=pg_catalog,pg_temp;
    SET LOCAL lock_timeout='500ms';
    SET LOCAL statement_timeout='5s';
    DO $$ BEGIN
        IF (SELECT version FROM amqp.schema_version) IS DISTINCT FROM 76 THEN
            RAISE EXCEPTION 'incompatible schema';
        END IF;
    END $$;
";

fn text_literal(sql: &mut String, text: &str) -> Option<()> {
    sql.push_str("convert_from(decode('");
    hex(sql, text.as_bytes())?;
    sql.push_str("','hex'),'UTF8')");
    Some(())
}

pub fn set_tags(name: &str, tags: impl Iterator<Item = String>) -> ExitCode {
    let mut tags: Vec<_> = tags.take(33).collect();
    if !valid_name(name)
        || tags.len() > 32
        || tags
            .iter()
            .any(|tag| !(1..=64).contains(&tag.len()) || tag.chars().any(char::is_control))
    {
        eprintln!(
            "expected a user and up to 32 tags of 1..64 UTF-8 bytes without control characters"
        );
        return ExitCode::from(2);
    }
    tags.sort_unstable();
    tags.dedup();
    let mut sql = String::from(WRITE);
    sql.push_str("DO $$ BEGIN UPDATE amqp.users SET tags=ARRAY[");
    for (i, tag) in tags.iter().enumerate() {
        if i != 0 {
            sql.push(',');
        }
        if text_literal(&mut sql, tag).is_none() {
            return ExitCode::FAILURE;
        }
    }
    sql.push_str("]::text[] WHERE username=");
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; IF NOT FOUND THEN RAISE EXCEPTION 'unknown user'; END IF; END $$; COMMIT;");
    commit(&sql)
}

pub fn users(after: Option<&str>) -> ExitCode {
    if after.is_some_and(|s| !valid_name(s)) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(READ);
    sql.push_str(
        "WITH page AS MATERIALIZED (
        SELECT username,tags FROM amqp.users WHERE username>",
    );
    if text_literal(&mut sql, after.unwrap_or_default()).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str(
        " ORDER BY username LIMIT 65),
        visible AS (SELECT * FROM page ORDER BY username LIMIT 64)
        SELECT jsonb_build_object(
            'users',coalesce(jsonb_agg(jsonb_build_object('name',username,'tags',tags)
                ORDER BY username),'[]'::jsonb),
            'next',CASE WHEN (SELECT count(*) FROM page)>64 THEN max(username) END)
        FROM visible; COMMIT;",
    );
    inspect(&sql)
}

pub fn receivers(command: &str, host: &str, first: Option<&str>, second: Option<&str>) -> ExitCode {
    if !valid_name(host) {
        return ExitCode::from(2);
    }
    let mut name = String::new();
    if text_literal(&mut name, host).is_none() {
        return ExitCode::FAILURE;
    }
    match (command, first, second) {
        ("list-receivers", None, None) => receiver_page(&name, "", ""),
        ("list-receivers", Some(container), Some(link))
            if [container, link].iter().all(|key| {
                (2..=510).contains(&key.len())
                    && key.len().is_multiple_of(2)
                    && key.bytes().all(|b| b.is_ascii_hexdigit())
            }) =>
        {
            receiver_page(&name, container, link)
        }
        ("forget-receiver", Some(owner), Some(token)) => {
            let (Ok(owner), Ok(token)) = (owner.parse::<i64>(), token.parse::<i64>()) else {
                return ExitCode::from(2);
            };
            let mut sql = String::from(WRITE);
            if write!(
                sql,
                "DO $$ DECLARE requested text:={name};
                 own bigint:='{owner}'; tok bigint:='{token}';"
            )
            .is_err()
            {
                return ExitCode::FAILURE;
            }
            sql.push_str(include_str!("forget_receiver.sql"));
            if super::migrate::execute(sql.as_bytes(), "amqp-sql-receiver")
                .is_ok_and(|o| o.status.success())
            {
                println!("receiver removal committed");
                ExitCode::SUCCESS
            } else {
                eprintln!(
                    "removal unconfirmed, check PostgreSQL and list receivers again for the current offline owner and token"
                );
                ExitCode::FAILURE
            }
        }
        _ => ExitCode::from(2),
    }
}

fn receiver_page(name: &str, container: &str, link: &str) -> ExitCode {
    let mut sql = String::from(READ);
    // Both cursor components are hex digits only, or empty for the first page.
    if write!(
        sql,
        "WITH host AS (SELECT id FROM amqp.vhosts WHERE name={name}),
        page AS MATERIALIZED (SELECT d.* FROM amqp.durable_sources d
        WHERE vhost=(SELECT id FROM host) AND (container,link_name) >
          (decode('{container}','hex'),decode('{link}','hex'))
        ORDER BY container,link_name LIMIT 33),"
    )
    .is_err()
    {
        return ExitCode::FAILURE;
    }
    sql.push_str(include_str!("list_receivers.sql"));
    inspect(&sql)
}

pub fn user(name: &str) -> ExitCode {
    if !valid_name(name) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(READ);
    sql.push_str(
        "SELECT jsonb_build_object('name',username,'tags',tags)
        FROM amqp.users WHERE username=",
    );
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; COMMIT;");
    inspect(&sql)
}

pub fn add_vhost(name: &str) -> ExitCode {
    if !valid_name(name) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(WRITE);
    sql.push_str(
        "LOCK TABLE amqp.vhosts IN SHARE ROW EXCLUSIVE MODE;
        DO $$ DECLARE requested text:=",
    );
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str(
        "; BEGIN
        IF EXISTS(SELECT 1 FROM amqp.vhosts WHERE name=requested) THEN RETURN; END IF;
        IF (SELECT count(*) FROM amqp.vhosts)>=",
    );
    if write!(sql, "{}", amqp_sql_core::Limits::DEFAULT.max_vhosts).is_err() {
        return ExitCode::FAILURE;
    }
    sql.push_str(
        " THEN RAISE EXCEPTION 'vhost limit'; END IF;
        PERFORM amqp.create_vhost(requested); END $$; COMMIT;",
    );
    commit(&sql)
}

pub fn show_vhost(host: &str) -> ExitCode {
    if !valid_name(host) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(READ);
    sql.push_str(
        "SELECT jsonb_build_object('name',name,'queues',queue_count,'max_queues',max_queues)
        FROM amqp.vhosts WHERE name=",
    );
    if text_literal(&mut sql, host).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; COMMIT;");
    inspect(&sql)
}

pub fn limits(name: &str, cmd: &str) -> ExitCode {
    if !valid_name(name) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(READ);
    sql.push_str(if matches!(cmd, "show-user-channels" | "show-vhost-channels") {
        "SELECT jsonb_build_object('channels',channel_count,'max_channels',max_channels) FROM "
    } else {
        "SELECT jsonb_build_object('connections',connection_count,'max_connections',max_connections) FROM "
    });
    sql.push_str(
        if matches!(cmd, "show-vhost-limits" | "show-vhost-channels") {
            "amqp.vhosts WHERE name="
        } else {
            "amqp.users WHERE username="
        },
    );
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; COMMIT;");
    inspect(&sql)
}

pub fn set_limit(cmd: &str, name: &str, value: &str) -> ExitCode {
    if !valid_name(name) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(WRITE);
    sql.push_str("DO $$ BEGIN UPDATE ");
    sql.push_str(match cmd {
        "set-vhost-max-queues" => "amqp.vhosts SET max_queues=",
        "set-vhost-max-connections" => "amqp.vhosts SET max_connections=",
        "set-vhost-max-channels" => "amqp.vhosts SET max_channels=",
        "set-user-max-channels" => "amqp.users SET max_channels=",
        "set-user-max-connections" => "amqp.users SET max_connections=",
        _ => return ExitCode::from(2),
    });
    if value == "off" {
        sql.push_str("NULL");
    } else if let Ok(limit) = value.parse::<u32>() {
        if write!(sql, "{limit}").is_err() {
            return ExitCode::FAILURE;
        }
    } else {
        return ExitCode::from(2);
    }
    sql.push_str(
        if matches!(cmd, "set-user-max-connections" | "set-user-max-channels") {
            " WHERE username="
        } else {
            " WHERE name="
        },
    );
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str(
        ";
        IF NOT FOUND THEN RAISE EXCEPTION 'unknown name'; END IF;
        END $$; COMMIT;",
    );
    commit(&sql)
}

pub fn vhosts() -> ExitCode {
    let mut sql = String::from(READ);
    sql.push_str(
        "SELECT coalesce(jsonb_agg(name ORDER BY name),'[]'::jsonb) FROM
        (SELECT name FROM amqp.vhosts ORDER BY name LIMIT ",
    );
    if write!(sql, "{}", amqp_sql_core::Limits::DEFAULT.max_vhosts + 1).is_err() {
        return ExitCode::FAILURE;
    }
    sql.push_str(") hosts HAVING count(*)<=");
    if write!(sql, "{}", amqp_sql_core::Limits::DEFAULT.max_vhosts).is_err() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; COMMIT;");
    inspect(&sql)
}

pub fn permissions(cmd: &str, args: impl Iterator<Item = String>) -> ExitCode {
    let mut args = args.peekable();
    let host = if args.peek().is_some_and(|s| s == "--vhost") {
        args.next();
        let Some(host) = args.next().filter(|s| valid_name(s)) else {
            return ExitCode::from(2);
        };
        Some(host)
    } else {
        None
    };
    let host = host.as_deref().unwrap_or("/");
    let Some(name) = args.next() else {
        return ExitCode::from(2);
    };
    match (cmd, args.next(), args.next(), args.next(), args.next()) {
        ("show-permissions", None, None, None, None) => show(&name, host),
        ("clear-topic-permissions", Some(exchange), None, None, None) => {
            run(cmd, &name, host, Some([&exchange, "", ""]))
        }
        (
            "set-permissions" | "set-topic-permissions",
            Some(first),
            Some(write),
            Some(read),
            None,
        ) => run(cmd, &name, host, Some([&first, &write, &read])),
        _ => ExitCode::from(2),
    }
}

/// One row, at most 16 topic entries. Only source expressions leave psql.
fn show(name: &str, host: &str) -> ExitCode {
    if !valid_name(name) {
        return ExitCode::from(2);
    }
    let mut sql = String::from(READ);
    sql.push_str(
        "SELECT jsonb_build_object(
            'user',u.username,'vhost',v.name,'granted',g.account IS NOT NULL,
            'configure',g.configure_pattern,'write',g.write_pattern,'read',g.read_pattern,
            'topics',coalesce((SELECT jsonb_object_agg(key,
                jsonb_build_object('write',value->>0,'read',value->>1))
                FROM jsonb_each(g.topic_rules)), '{}'::jsonb))
        FROM amqp.users u JOIN amqp.vhosts v ON true LEFT JOIN amqp.vhost_access g
            ON g.vhost=v.id AND g.account=u.id
        WHERE v.name=",
    );
    if text_literal(&mut sql, host).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str(" AND u.username=");
    if text_literal(&mut sql, name).is_none() {
        return ExitCode::FAILURE;
    }
    sql.push_str("; COMMIT;");
    inspect(&sql)
}

fn inspect(sql: &str) -> ExitCode {
    use std::io::Write as _;
    match super::migrate::query(sql.as_bytes()) {
        Ok(result) if result.status.success() && !result.stdout.is_empty() => {
            if std::io::stdout().write_all(&result.stdout).is_ok() {
                return ExitCode::SUCCESS;
            }
            eprintln!("cannot write inspection output");
        }
        _ => eprintln!("cannot inspect record, check name, schema and PostgreSQL settings"),
    }
    ExitCode::FAILURE
}

fn script(
    command: &str,
    name: &str,
    vhost: &str,
    policy: &[u8],
    patterns: [&str; 3],
) -> Option<Zeroizing<String>> {
    if !valid_name(name) {
        return None;
    }
    let mut sql = Zeroizing::new(String::with_capacity(4096));
    sql.push_str(WRITE);
    sql.push_str(START);
    hex(&mut sql, name.as_bytes())?;
    sql.push('\t');
    if command == "set-password" {
        let mut salt = [0; 16];
        getrandom::fill(&mut salt).ok()?;
        let raw = password()?;
        let n = raw.iter().position(|&b| b == 0)?;
        let digest = Zeroizing::new(amqp_sql_runtime::password_verifier(raw.get(..n)?, &salt)?);
        hex(&mut sql, &salt)?;
        sql.push('\t');
        hex(&mut sql, digest.as_slice())?;
    } else {
        sql.push('\t');
    }
    sql.push('\t');
    hex(&mut sql, policy)?;
    for pattern in patterns {
        sql.push('\t');
        hex(&mut sql, pattern.as_bytes())?;
    }
    sql.push_str(
        "\n\\.\nDO $$ DECLARE who text; uid bigint; host bigint; BEGIN
    SELECT convert_from(decode(name,'hex'),'UTF8') INTO STRICT who FROM pg_temp.account_input;
    ",
    );
    if command == "set-password" {
        sql.push_str(
            "INSERT INTO amqp.users(username,salt,verifier)
            SELECT who,decode(salt,'hex'),decode(digest,'hex') FROM pg_temp.account_input
            ON CONFLICT(username) DO UPDATE SET salt=excluded.salt,verifier=excluded.verifier;",
        );
    } else {
        sql.push_str(
            "SELECT id INTO STRICT uid FROM amqp.users WHERE username=who FOR UPDATE;
            SELECT id INTO STRICT host FROM amqp.vhosts WHERE name=",
        );
        text_literal(&mut sql, vhost)?;
        sql.push(';');
        let statement = match command {
            "grant-root" | "grant-vhost" | "set-permissions" => {
                "INSERT INTO amqp.vhost_access(account,vhost,permissions,configure_pattern,write_pattern,read_pattern)
                SELECT uid,host,decode(policy,'hex'),convert_from(decode(cfg,'hex'),'UTF8'),
                    convert_from(decode(wr,'hex'),'UTF8'),convert_from(decode(rd,'hex'),'UTF8')
                FROM pg_temp.account_input
                ON CONFLICT(account,vhost) DO UPDATE SET permissions=excluded.permissions,
                    configure_pattern=excluded.configure_pattern,write_pattern=excluded.write_pattern,
                    read_pattern=excluded.read_pattern;"
            }
            "set-topic-permissions" | "clear-topic-permissions" => {
                let change = if command == "set-topic-permissions" {
                    "g.topic_rules || jsonb_build_object(convert_from(decode(cfg,'hex'),'UTF8'),
                        jsonb_build_array(convert_from(decode(wr,'hex'),'UTF8'),convert_from(decode(rd,'hex'),'UTF8'),policy))"
                } else {
                    "g.topic_rules - convert_from(decode(cfg,'hex'),'UTF8')"
                };
                sql.push_str("UPDATE amqp.vhost_access g SET topic_rules=");
                sql.push_str(change);
                " FROM pg_temp.account_input WHERE g.account=uid AND g.vhost=host;
                 IF NOT FOUND THEN RAISE EXCEPTION 'missing vhost grant'; END IF;"
            }
            "revoke-root" | "revoke-vhost" => "DELETE FROM amqp.vhost_access WHERE account=uid AND vhost=host;",
            "delete-user" => "DELETE FROM amqp.users WHERE id=uid;",
            _ => return None,
        };
        sql.push_str(statement);
    }
    sql.push_str("END $$;\nCOMMIT;\n");
    Some(sql)
}
pub fn run(cmd: &str, user: &str, vhost: &str, patterns: Option<[&str; 3]>) -> ExitCode {
    if !valid_name(vhost) {
        return ExitCode::from(2);
    }
    let compiled;
    let policy = if let Some(source) = patterns {
        let encoded = if cmd == "set-permissions" {
            super::pattern::policy(source)
        } else {
            super::pattern::topic(source)
        };
        let Some(bytes) = encoded else {
            eprintln!("invalid, unsupported or oversized permission expression");
            return ExitCode::from(2);
        };
        compiled = bytes;
        compiled.as_slice()
    } else {
        amqp_sql_core::permissions::ALL
    };
    let Some(sql) = script(cmd, user, vhost, policy, patterns.unwrap_or([".*"; 3])) else {
        eprintln!(
            "invalid user or password input (pipe one UTF-8 line of 1..255 bytes to set-password)"
        );
        return ExitCode::from(2);
    };
    commit(&sql)
}

fn commit(sql: &str) -> ExitCode {
    if super::migrate::execute(sql.as_bytes(), "amqp-sql-account").is_ok_and(|o| o.status.success())
    {
        println!("account change committed");
        ExitCode::SUCCESS
    } else {
        eprintln!("account change not confirmed, check user, schema and PostgreSQL settings");
        ExitCode::FAILURE
    }
}

fn queue_settings(sql: &mut String, settings: &[String]) -> Option<()> {
    let [length, overflow, options @ ..] = settings else {
        return None;
    };
    if length == "-" && overflow == "-" && options.is_empty() {
        return None;
    }
    if length == "-" {
        sql.push_str("NULL");
    } else {
        let cap = i64::try_from(length.parse::<u64>().ok()?).ok()?;
        write!(sql, "{cap}").ok()?;
    }
    sql.push_str(match overflow.as_str() {
        "-" => ",NULL",
        "reject-publish" => ",true",
        "drop-head" => ",false",
        _ => return None,
    });
    let mut expires = None;
    let mut timeout = None;
    let mut bytes = None;
    let mut retries = None;
    let mut dlx = None;
    let mut key = None;
    for pair in options.chunks(2) {
        let [flag, value] = pair else { return None };
        match flag.as_str() {
            "--delivery-limit" if retries.is_none() => {
                let limit = value.parse::<i32>().ok()?;
                if limit < -1 {
                    return None;
                }
                retries = Some(i64::from(limit));
                continue;
            }
            "--dead-letter-exchange"
                if dlx.is_none() && (value.is_empty() || valid_name(value)) =>
            {
                dlx = Some(value);
                continue;
            }
            "--dead-letter-routing-key" if key.is_none() && value.len() <= 255 => {
                key = Some(value);
                continue;
            }
            _ => {}
        }
        let number = value.parse::<i64>().ok()?;
        match flag.as_str() {
            "--max-length-bytes" if bytes.is_none() && number >= 0 => {
                bytes = Some(number);
            }
            "--expires" if expires.is_none() && (1..=9_007_199_254_740_991).contains(&number) => {
                expires = Some(number);
            }
            "--consumer-timeout"
                if timeout.is_none() && (1..=i64::from(u32::MAX)).contains(&number) =>
            {
                timeout = Some(number);
            }
            _ => return None,
        }
    }
    for setting in [expires, timeout, bytes, retries] {
        if let Some(value) = setting {
            write!(sql, ",{value}").ok()?;
        } else {
            sql.push_str(",NULL");
        }
    }
    if key.is_some() && dlx.is_none() {
        return None;
    }
    for field in [dlx, key] {
        sql.push(',');
        if let Some(value) = field {
            text_literal(sql, value)?;
        } else {
            sql.push_str("NULL");
        }
    }
    Some(())
}

fn stream_settings(sql: &mut String, settings: &[String], operator: bool) -> Option<()> {
    let mut bytes = None;
    let mut age = None;
    for pair in settings.chunks(2) {
        let [flag, value] = pair else { return None };
        match flag.as_str() {
            "--max-age" if age.is_none() && !operator => {
                age = Some(amqp_sql_protocol::amqp091::queue::interval_ms(
                    value.as_bytes(),
                )?);
            }
            "--max-length-bytes" if bytes.is_none() => {
                bytes = Some(value.parse::<i64>().ok().filter(|n| *n >= 0)?);
            }
            _ => return None,
        }
    }
    if let Some(cap) = bytes {
        write!(sql, "{cap}").ok()?;
    } else {
        age?;
        sql.push_str("NULL");
    }
    if let Some(ms) = age {
        write!(sql, ",{ms}").ok()?;
    }
    Some(())
}

fn policy_sql(cmd: &str, host: &str, args: &[String]) -> Option<String> {
    if !valid_name(host) {
        return None;
    }
    let operator = cmd.contains("operator");
    let exchange = cmd.contains("exchange");
    let stream = cmd.contains("stream");
    let scope = if stream {
        "stream"
    } else if exchange {
        "exchange"
    } else {
        "queue"
    };
    if cmd.starts_with("list-") && args.is_empty() {
        let mut sql = String::from(READ);
        let fields = if stream {
            "'max-length-bytes',p.max_bytes,'max-age',(p.max_age_ms/1000)::text||'s'"
        } else if exchange {
            "'alternate-exchange',p.alternate"
        } else {
            "'delivery-limit',p.delivery_limit,'dead-letter-exchange',p.dlx,'dead-letter-routing-key',p.dead_key,
            'max-length-bytes',p.max_bytes,'expires',p.expires_ms,'consumer-timeout',p.consumer_ms,
            'max-length',p.max_length,'overflow',CASE p.reject_publish
            WHEN true THEN 'reject-publish' WHEN false THEN 'drop-head' END"
        };
        write!(
            sql,
            "SELECT coalesce(jsonb_agg(jsonb_build_object('name',p.name,'pattern',p.pattern,
            'priority',p.priority,{fields}) ORDER BY p.priority DESC,p.name)
            FILTER (WHERE p.name IS NOT NULL),'[]'::jsonb) FROM amqp.vhosts v
            LEFT JOIN amqp.{scope}_policies p ON v.id=p.vhost AND p.is_operator={operator}
            WHERE v.name="
        )
        .ok()?;
        text_literal(&mut sql, host)?;
        sql.push_str(" GROUP BY v.id; COMMIT;");
        return Some(sql);
    }
    let name = args.first().filter(|n| valid_name(n))?;
    let mut sql = String::from(WRITE);
    write!(sql, "SELECT amqp.change_{scope}_policy(").ok()?;
    text_literal(&mut sql, host)?;
    write!(sql, ",{operator},").ok()?;
    text_literal(&mut sql, name)?;
    if cmd.starts_with("set-") {
        let [_, pattern, priority, settings @ ..] = args else {
            return None;
        };
        if pattern.is_empty() {
            return None;
        }
        let program = super::pattern::compile(pattern)?;
        sql.push(',');
        text_literal(&mut sql, pattern)?;
        sql.push_str(",decode('");
        hex(&mut sql, &program)?;
        write!(sql, "','hex'),{},", priority.parse::<i32>().ok()?).ok()?;
        match settings {
            [target] if exchange && valid_name(target) => text_literal(&mut sql, target)?,
            _ if stream => stream_settings(&mut sql, settings, operator)?,
            _ if !exchange => queue_settings(&mut sql, settings)?,
            _ => return None,
        }
    } else if !cmd.starts_with("clear-") || args.len() != 1 {
        return None;
    }
    sql.push_str("); COMMIT;");
    Some(sql)
}

pub fn policy(cmd: &str, mut args: impl Iterator<Item = String>) -> ExitCode {
    let Some(host) = args.next() else {
        return ExitCode::from(2);
    };
    let Some(sql) = policy_sql(cmd, &host, &args.take(18).collect::<Vec<_>>()) else {
        eprintln!("invalid policy arguments or pattern, see --help");
        return ExitCode::from(2);
    };
    if cmd.starts_with("list-") {
        return inspect(&sql);
    }
    if super::migrate::execute(sql.as_bytes(), "amqp-sql-policy").is_ok_and(|o| o.status.success())
    {
        println!("policy change committed");
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "policy change not confirmed, check host, policy name, limits and PostgreSQL settings"
        );
        ExitCode::FAILURE
    }
}
