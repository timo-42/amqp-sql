//! `amqp-sql` command-line interface.
#![forbid(unsafe_code)]
mod accounts;
mod definitions;
mod migrate;
mod pattern;

use core::net::SocketAddr;
use std::process::ExitCode;

use amqp_sql_core::Limits;
use amqp_sql_runtime::alloc_guard::GuardedAllocator;
use amqp_sql_runtime::{Database, Endpoint, GuestAccess, ServeError, serve_process};

#[global_allocator]
static ALLOCATOR: GuardedAllocator = GuardedAllocator;

const USAGE: &str = "\
amqp-sql: AMQP 0-9-1 and 1.0 broker backed by PostgreSQL

USAGE:
    amqp-sql serve [--listen <ADDR>] [--test-mode [--allow-direct-amqp10] | --accounts] [--postgres]   start the broker (default [::]:5672, dual-stack)
    --max-handshakes <COUNT>    concurrent pre-open sockets (default 128, or the connection pool size if smaller)
    --max-handshakes-per-ip <COUNT>    concurrent pre-open sockets per IP (default 32, or --max-handshakes if smaller)
    --accept-rate <COUNT>    accepted sockets per second (default 1000)
    --sasl-rate <COUNT>    SASL checks per second (default 125)
    --sasl-rate-per-ip <COUNT>    SASL checks per second per IP (default 8)
    --memory-plan    print pool sizes in bytes as JSON and exit before binding
    --max-pool-bytes <BYTES>    reject a larger combined pool allocation
    --frame-max <BYTES>    wire frame limit (4096 to 1048576, default 131072, pool max 128 MiB)
    --max-message-size <BYTES>    body and properties per slot (default 1048576, max 16777216)
    --message-buffers <COUNT>     in-flight message slots (default 1024, pool max 1 GiB)
    --db-connections <COUNT>     PostgreSQL sessions (1..16, default 16)
    --max-connections <COUNT>    AMQP connection pool size (1..1024, default 1024)
    --metrics <ADDR|off>    read-only metrics and health (default 127.0.0.1:15692)
    --shutdown-delay-ms <MS>    accept delay after SIGTERM (default 250)
    --mtls-proxy UID:/path  certificate-only EXTERNAL via trusted Unix socket (requires --accounts)
    --tls-proxy UID:/path   trusted TLS proxy Unix socket (requires --accounts, excludes --listen)
    --vhost NAME   dedicate this account listener to NAME (default /)
    --accounts     PostgreSQL users on loopback, requires --postgres
    --allow-direct-amqp10    allow AMQP 1.0 guest connections without SASL in test mode
    --test-mode    loopback only, guest/guest on / for interoperability tests
    --consumer-timeout-ms <MS>    manual settlement timeout, default 45000
    --postgres     use local PGHOST socket directory, PGPORT, PGUSER and PGDATABASE
    amqp-sql set-user-tags USER [TAG ...]    replace tags, omit tags to clear
    amqp-sql show-user USER    print user and tags as JSON
    amqp-sql list-receivers VHOST [CONTAINER_HEX LINK_HEX]    page through durable receivers
    amqp-sql forget-receiver VHOST OWNER TOKEN    remove an offline receiver and requeue parked work
    amqp-sql list-users [AFTER_USER]    print up to 64 users and a continuation cursor
    amqp-sql set-password USER   create or rotate an account, password from piped stdin
    amqp-sql add-vhost NAME     create a virtual host and default exchanges
    amqp-sql set-user-max-channels USER COUNT|off    limit channels and sessions across hosts
    amqp-sql set-vhost-max-channels NAME COUNT|off    limit channels and sessions across accounts
    amqp-sql show-vhost-channels NAME    print host channel count and limit
    amqp-sql show-user-channels USER    print channel count and limit
    amqp-sql set-user-max-connections USER COUNT|off    limit connections across hosts
    amqp-sql set-vhost-max-connections NAME COUNT|off    limit connections across accounts
    amqp-sql show-user-limits USER    print user connection count and limit
    amqp-sql show-vhost-limits NAME    print host connection count and limit
    amqp-sql set-vhost-max-queues NAME COUNT|off    limit new queue declarations
    amqp-sql show-vhost NAME    print queue count and limit as JSON
    amqp-sql list-vhosts        print virtual hosts as JSON
    amqp-sql grant-vhost USER NAME    allow all resources on NAME
    amqp-sql revoke-vhost USER NAME   remove access to NAME
    amqp-sql set-topic-permissions [--vhost NAME] USER EXCHANGE WRITE READ    routing key regexes
    amqp-sql clear-topic-permissions [--vhost NAME] USER EXCHANGE    remove routing key restrictions
    amqp-sql set-permissions [--vhost NAME] USER CONFIGURE WRITE READ    resource regexes
    amqp-sql show-permissions [--vhost NAME] USER    print resource and topic patterns as JSON
    amqp-sql grant-root USER     allow all resources on /, preserving topic rules
    amqp-sql revoke-root USER    revoke the grant and expire active sessions
    amqp-sql delete-user USER    delete account and grants
    amqp-sql set-stream-policy HOST NAME PATTERN PRIORITY [--max-age INTERVAL] [--max-length-bytes BYTES]
    amqp-sql clear-stream-policy HOST NAME
    amqp-sql list-stream-policies HOST
    Use set-operator-stream-policy, clear-operator-stream-policy or list-operator-stream-policies for byte caps.
    amqp-sql set-exchange-policy HOST NAME PATTERN PRIORITY ALTERNATE
    amqp-sql clear-exchange-policy HOST NAME
    amqp-sql list-exchange-policies HOST
    Use set-operator-exchange-policy, clear-operator-exchange-policy or list-operator-exchange-policies for overrides.
    amqp-sql set-policy HOST NAME PATTERN PRIORITY MAX-LENGTH OVERFLOW [--max-length-bytes BYTES] [--expires MS] [--consumer-timeout MS]
        [--delivery-limit COUNT] [--dead-letter-exchange NAME [--dead-letter-routing-key KEY]]
    amqp-sql clear-policy HOST NAME
    amqp-sql list-policies HOST
    Use set-operator-policy, clear-operator-policy or list-operator-policies for operator limits.
    Use - to omit a setting. OVERFLOW accepts drop-head or reject-publish.
    amqp-sql export-definitions    write RabbitMQ topology, permission and policy JSON to stdout
    amqp-sql import-definitions    atomically merge piped topology, permission and policy JSON
    amqp-sql migrate   install or verify the schema using psql and PG* settings
    amqp-sql --version
    amqp-sql --help
";

const DEFAULT_LISTEN: &str = "[::]:5672";

fn is_policy(cmd: &str) -> bool {
    matches!(
        cmd,
        "set-stream-policy"
            | "clear-stream-policy"
            | "list-stream-policies"
            | "set-operator-stream-policy"
            | "clear-operator-stream-policy"
            | "list-operator-stream-policies"
            | "set-exchange-policy"
            | "clear-exchange-policy"
            | "list-exchange-policies"
            | "set-operator-exchange-policy"
            | "clear-operator-exchange-policy"
            | "list-operator-exchange-policies"
            | "set-policy"
            | "clear-policy"
            | "list-policies"
            | "set-operator-policy"
            | "clear-operator-policy"
            | "list-operator-policies"
    )
}

fn main() -> ExitCode {
    // Startup phase: argument parsing may allocate.
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => {}
        Some(cmd) if is_policy(cmd) => return accounts::policy(cmd, args),
        Some("set-user-tags") => {
            let Some(name) = args.next() else {
                return ExitCode::from(2);
            };
            return accounts::set_tags(&name, args);
        }
        Some(cmd @ ("list-receivers" | "forget-receiver")) => {
            let (Some(host), first, second, None) =
                (args.next(), args.next(), args.next(), args.next())
            else {
                return ExitCode::from(2);
            };
            return accounts::receivers(cmd, &host, first.as_deref(), second.as_deref());
        }
        Some("list-users") => {
            let after = args.next();
            if args.next().is_some() {
                return ExitCode::from(2);
            }
            return accounts::users(after.as_deref());
        }
        Some(
            cmd @ ("show-user"
            | "add-vhost"
            | "show-vhost"
            | "show-user-limits"
            | "show-vhost-limits"
            | "show-user-channels"
            | "show-vhost-channels"),
        ) => {
            let (Some(name), None) = (args.next(), args.next()) else {
                return ExitCode::from(2);
            };
            return match cmd {
                "show-user" => accounts::user(&name),
                "add-vhost" => accounts::add_vhost(&name),
                "show-vhost" => accounts::show_vhost(&name),
                _ => accounts::limits(&name, cmd),
            };
        }
        Some(
            cmd @ ("set-vhost-max-queues"
            | "set-vhost-max-connections"
            | "set-vhost-max-channels"
            | "set-user-max-connections"
            | "set-user-max-channels"),
        ) => {
            let (Some(name), Some(value), None) = (args.next(), args.next(), args.next()) else {
                return ExitCode::from(2);
            };
            return accounts::set_limit(cmd, &name, &value);
        }
        Some("list-vhosts") if args.next().is_none() => return accounts::vhosts(),
        Some(cmd @ ("grant-vhost" | "revoke-vhost")) => {
            let (Some(user), Some(host), None) = (args.next(), args.next(), args.next()) else {
                return ExitCode::from(2);
            };
            return accounts::run(cmd, &user, &host, None);
        }
        Some(
            cmd @ ("show-permissions"
            | "clear-topic-permissions"
            | "set-topic-permissions"
            | "set-permissions"),
        ) => return accounts::permissions(cmd, args),
        Some(cmd @ ("set-password" | "grant-root" | "revoke-root" | "delete-user")) => {
            let Some(name) = args.next() else {
                return ExitCode::from(2);
            };
            if args.next().is_some() {
                return ExitCode::from(2);
            }
            return accounts::run(cmd, &name, "/", None);
        }
        Some("export-definitions") if args.next().is_none() => return definitions::export(),
        Some("import-definitions") if args.next().is_none() => return definitions::import(),
        Some("migrate") if args.next().is_none() => return migrate::run(),
        Some("--version" | "-V") => {
            println!("amqp-sql {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Some("--help" | "-h") | None => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Some(other) => {
            eprintln!("unknown command: {other}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    }

    serve(args)
}

fn parse_delay(value: Option<&str>) -> Option<u32> {
    value?.parse::<u32>().ok().filter(|ms| *ms <= 60_000)
}

/// `off` disables the listener. A missing value fails like an invalid one.
fn parse_metrics(value: Option<&str>) -> Result<Option<SocketAddr>, core::net::AddrParseError> {
    match value.unwrap_or_default() {
        "off" => Ok(None),
        addr => addr.parse().map(Some),
    }
}

fn is_limit(flag: &str) -> bool {
    matches!(
        flag,
        "--max-connections"
            | "--db-connections"
            | "--frame-max"
            | "--max-message-size"
            | "--message-buffers"
            | "--consumer-timeout-ms"
            | "--max-handshakes"
            | "--max-handshakes-per-ip"
            | "--accept-rate"
            | "--sasl-rate"
            | "--sasl-rate-per-ip"
    )
}

fn set_limit(limits: &mut Limits, flag: &str, value: Option<u32>) -> bool {
    let Some(n) = value.filter(|n| *n > 0) else {
        return false;
    };
    let policy = &mut limits.admission;
    let interval = 1_000_000_000u64.div_ceil(u64::from(n));
    match flag {
        "--consumer-timeout-ms" => limits.consumer_timeout_ms = n,
        "--accept-rate" if n <= 1_000_000_000 => policy.accept_interval_ns = interval,
        "--sasl-rate" if n <= 1_000_000_000 => policy.global_interval_ns = interval,
        "--sasl-rate-per-ip" if n <= 1_000_000_000 => policy.ip_interval_ns = interval,
        "--db-connections" if n <= u32::from(Limits::DEFAULT.db_connections) => {
            let Ok(count) = u16::try_from(n) else {
                return false;
            };
            limits.db_connections = count;
        }
        "--frame-max" if (Limits::MIN_FRAME_MAX..=1024 * 1024).contains(&n) => limits.frame_max = n,
        "--max-message-size" if n <= 16 * 1024 * 1024 => limits.max_message_size = n,
        "--message-buffers" if n <= Limits::DEFAULT.message_buffers => limits.message_buffers = n,
        "--max-connections" if n <= Limits::DEFAULT.max_connections => limits.max_connections = n,
        "--max-handshakes" if n <= Limits::DEFAULT.max_connections => policy.concurrent = n,
        "--max-handshakes-per-ip" if n <= Limits::DEFAULT.max_connections => policy.per_ip = n,
        _ => return false,
    }
    true
}

#[allow(clippy::disallowed_types)] // CLI argument ownership ends during startup.
fn serve(args: impl Iterator<Item = String>) -> ExitCode {
    let mut limits = Limits::DEFAULT;
    let mut listen = None;
    let (mut handshakes, mut per_ip) = (false, false);
    let mut test_mode = false;
    let mut direct = false;
    let mut users = false;
    let mut vhost = None;
    let mut postgres = false;
    let mut plan_only = false;
    let mut max_pool_bytes = None;
    let mut delay = 250;
    let mut metrics = Some(SocketAddr::from(([127, 0, 0, 1], 15692)));
    let rest: Vec<String> = args.collect();
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        if arg == "--vhost" {
            let Some(name) = rest.next().filter(|s| accounts::valid_name(s)) else {
                return ExitCode::from(2);
            };
            if vhost.replace(name.as_str()).is_some() {
                return ExitCode::from(2);
            }
        } else if arg == "--metrics" {
            let Ok(value) = parse_metrics(rest.next().map(AsRef::as_ref)) else {
                eprintln!("--metrics requires ADDR or off");
                return ExitCode::from(2);
            };
            metrics = value;
        } else if is_limit(arg) {
            if !set_limit(&mut limits, arg, rest.next().and_then(|v| v.parse().ok())) {
                eprintln!("invalid value for {arg}");
                return ExitCode::from(2);
            }
            handshakes |= arg == "--max-handshakes";
            per_ip |= arg == "--max-handshakes-per-ip";
        } else if arg == "--shutdown-delay-ms" {
            let Some(ms) = parse_delay(rest.next().map(AsRef::as_ref)) else {
                eprintln!("invalid shutdown delay");
                return ExitCode::from(2);
            };
            delay = ms;
        } else if arg == "--memory-plan" {
            plan_only = true;
        } else if arg == "--max-pool-bytes" {
            let cap = rest.next().and_then(|v| v.parse::<usize>().ok());
            if max_pool_bytes.is_some() || cap.is_none_or(|n| n == 0) {
                eprintln!("invalid or duplicate pool byte limit");
                return ExitCode::from(2);
            }
            max_pool_bytes = cap;
        } else if arg == "--accounts" {
            users = true;
        } else if arg == "--postgres" {
            postgres = true;
        } else if arg == "--allow-direct-amqp10" {
            direct = true;
        } else if arg == "--test-mode" {
            test_mode = true;
        } else if matches!(arg.as_str(), "--tls-proxy" | "--mtls-proxy" | "--listen") {
            let Some(addr) = rest
                .next()
                .and_then(|v| endpoint(arg, v))
                .filter(|_| listen.is_none())
            else {
                eprintln!("invalid or conflicting listener");
                return ExitCode::from(2);
            };
            listen = Some(addr);
        } else {
            eprintln!("invalid argument: {arg}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    }
    limits
        .admission
        .fit_defaults(limits.max_connections, handshakes, per_ip);
    let guest = guest_access(test_mode, direct);
    let Some((listen, guest)) = listener_options(listen, vhost, users, postgres, guest) else {
        return ExitCode::from(2);
    };
    if let Some(exit) = check_memory(
        listen,
        &limits,
        postgres,
        users,
        metrics,
        plan_only,
        max_pool_bytes,
    ) {
        return exit;
    }
    start(
        listen,
        &limits,
        postgres,
        guest,
        users.then_some(vhost.unwrap_or("/")),
        metrics,
        delay,
    )
}

fn listener_options<'a>(
    listen: Option<Endpoint<'a>>,
    vhost: Option<&str>,
    users: bool,
    postgres: bool,
    guest: Option<GuestAccess>,
) -> Option<(Endpoint<'a>, GuestAccess)> {
    if vhost.is_some() && !users {
        eprintln!("--vhost requires --accounts");
        return None;
    }
    let test_mode = guest != Some(GuestAccess::Disabled);
    if users && (test_mode || !postgres) {
        eprintln!("--accounts requires --postgres and excludes --test-mode");
        return None;
    }
    let Some(guest) = guest else {
        eprintln!("--allow-direct-amqp10 requires --test-mode");
        return None;
    };
    if !users && !matches!(listen, None | Some(Endpoint::Tcp(_))) {
        eprintln!("TLS proxy listeners require --accounts");
        return None;
    }
    let default = if test_mode || users {
        "127.0.0.1:5672"
    } else {
        DEFAULT_LISTEN
    };
    let listen = listen.or_else(|| endpoint("--listen", default))?;
    Some((listen, guest))
}

fn check_memory(
    listen: Endpoint<'_>,
    limits: &Limits,
    postgres: bool,
    users: bool,
    metrics: Option<SocketAddr>,
    plan_only: bool,
    max_pool_bytes: Option<usize>,
) -> Option<ExitCode> {
    if limits.admission.concurrent > limits.max_connections
        || limits.admission.per_ip > limits.admission.concurrent
    {
        eprintln!("--max-handshakes-per-ip <= --max-handshakes <= --max-connections required");
        return Some(ExitCode::from(2));
    }
    if u64::from(limits.frame_max) * u64::from(limits.max_connections) > 128 * 1024 * 1024 {
        eprintln!("--frame-max times --max-connections must fit within 128 MiB");
        return Some(ExitCode::from(2));
    }
    if u64::from(limits.max_message_size) * u64::from(limits.message_buffers) > 1024 * 1024 * 1024 {
        eprintln!("--max-message-size times --message-buffers must fit within 1 GiB");
        return Some(ExitCode::from(2));
    }
    if plan_only || max_pool_bytes.is_some() {
        let (bytes, plan) = match amqp_sql_runtime::memory_plan(
            limits,
            postgres,
            users && !matches!(listen, Endpoint::MutualTlsProxy { .. }),
            metrics.is_some(),
        ) {
            Ok(plan) => plan,
            Err(error) => return Some(report(listen, Err(error))),
        };
        if let Some(cap) = max_pool_bytes
            && bytes > cap
        {
            eprintln!("pool allocation requires {bytes} bytes, above --max-pool-bytes {cap}");
            return Some(ExitCode::from(2));
        }
        if plan_only {
            use std::io::Write as _;
            match amqp_sql_runtime::startup_bytes(limits, bytes, postgres, metrics.is_some()) {
                Ok(estimate) => eprintln!("amqp-sql: estimated startup bytes {estimate}"),
                Err(error) => return Some(report(listen, Err(error))),
            }
            return Some(if writeln!(std::io::stdout().lock(), "{plan}").is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            });
        }
    }
    None
}

fn endpoint<'a>(flag: &str, value: &'a str) -> Option<Endpoint<'a>> {
    match flag {
        "--listen" => value.parse().ok().map(Endpoint::Tcp),
        "--tls-proxy" | "--mtls-proxy" => {
            let (uid, path) = value.split_once(':')?;
            let uid = uid.parse::<u32>().ok()?;
            let path = std::path::Path::new(path);
            (path.is_absolute() && uid != 0 && uid != u32::MAX).then_some(
                if flag == "--mtls-proxy" {
                    Endpoint::MutualTlsProxy { uid, path }
                } else {
                    Endpoint::TlsProxy { uid, path }
                },
            )
        }
        _ => None,
    }
}

fn guest_access(test_mode: bool, direct: bool) -> Option<GuestAccess> {
    match (test_mode, direct) {
        (true, true) => Some(GuestAccess::Direct),
        (enabled, false) => Some(GuestAccess::from(enabled)),
        (false, true) => None,
    }
}

fn start(
    listen: Endpoint<'_>,
    limits: &Limits,
    postgres: bool,
    guest: GuestAccess,
    vhost: Option<&str>,
    metrics: Option<SocketAddr>,
    delay: u32,
) -> ExitCode {
    if let Err(error) = rustix::thread::disable_transparent_huge_pages(true) {
        eprintln!("cannot disable transparent huge pages: {error}");
        return ExitCode::FAILURE;
    }
    let result = if postgres {
        let (Ok(host), Ok(user), Ok(database)) = (
            std::env::var("PGHOST"),
            std::env::var("PGUSER"),
            std::env::var("PGDATABASE"),
        ) else {
            eprintln!("--postgres requires PGHOST, PGUSER and PGDATABASE");
            return ExitCode::from(2);
        };
        let Ok(port) = std::env::var("PGPORT")
            .as_deref()
            .unwrap_or("5432")
            .parse::<u16>()
        else {
            return ExitCode::from(2);
        };
        if !host.starts_with('/') || port == 0 || user.is_empty() || database.is_empty() {
            eprintln!("invalid local PostgreSQL settings");
            return ExitCode::from(2);
        }
        #[allow(clippy::disallowed_macros)] // Socket path built only during startup.
        let socket = std::path::Path::new(&host).join(format!(".s.PGSQL.{port}"));
        let db = Database {
            socket: &socket,
            user: &user,
            database: &database,
        };
        serve_process(listen, limits, Some(db), guest, vhost, metrics, delay)
    } else {
        serve_process(listen, limits, None, guest, vhost, metrics, delay)
    };
    report(listen, result)
}

fn report(listen: Endpoint<'_>, result: Result<(), ServeError>) -> ExitCode {
    use amqp_sql_runtime::log_diagnostic;
    let Err(error) = result else {
        return ExitCode::SUCCESS;
    };
    match error {
        ServeError::Database(error) => {
            log_diagnostic(format_args!("PostgreSQL session setup failed: {error}"));
        }
        ServeError::AccountsRequireLoopback => {
            log_diagnostic(format_args!("--accounts requires a loopback address"));
        }
        ServeError::TestModeRequiresLoopback => {
            log_diagnostic(format_args!("--test-mode requires a loopback address"));
        }
        ServeError::Limits(err) => log_diagnostic(format_args!("invalid limits: {}", err.as_str())),
        ServeError::DescriptorLimit { needed, hard } => log_diagnostic(format_args!(
            "broker needs at least {needed} file descriptors, RLIMIT_NOFILE hard limit is {hard}"
        )),
        ServeError::MemoryLimit { needed, maximum } => log_diagnostic(format_args!(
            "broker needs an estimated {needed} bytes, cgroup memory.max is {maximum}"
        )),
        ServeError::Cgroup(err) => {
            log_diagnostic(format_args!("cannot inspect cgroup memory limits: {err}"));
        }
        ServeError::Descriptors(err) => log_diagnostic(format_args!(
            "cannot prepare file descriptor capacity: {err}"
        )),
        ServeError::Pool(err) => {
            log_diagnostic(format_args!("startup pool allocation failed: {err}"));
        }
        ServeError::Poll(err) => log_diagnostic(format_args!("event loop failed: {err}")),
        ServeError::Log(err) => log_diagnostic(format_args!("cannot start broker logging: {err}")),
        ServeError::Sandbox(err) => {
            log_diagnostic(format_args!("cannot restrict broker process: {err}"));
        }
        ServeError::Notify(err) => {
            log_diagnostic(format_args!("service notification failed: {err}"));
        }
        ServeError::Observe(err) => log_diagnostic(format_args!("metrics listener failed: {err}")),
        ServeError::Bind(err) => log_diagnostic(format_args!("cannot listen on {listen}: {err}")),
    }
    ExitCode::FAILURE
}
