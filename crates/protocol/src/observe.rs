//! Single-request HTTP/1.x codec for the isolated observability listener.
//! No request bodies, upgrades, keep-alive or pipelining.
pub const MAX_REQUEST: usize = 4096;
pub const MAX_REPLY: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Path {
    Metrics,
    Live,
    Ready,
    Missing,
    Denied,
    Bad,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    pub path: Path,
    pub head: bool,
}

fn token(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}
fn parse(input: &[u8]) -> Option<Path> {
    let mut lines = input.strip_suffix(b"\n")?.split(|&v| v == b'\n');
    let line = lines.next()?.strip_suffix(b"\r")?;
    let mut parts = line.split(|&v| v == b' ');
    let method = parts.next()?;
    let target = parts.next()?;
    let version = parts.next()?;
    if parts.next().is_some()
        || method.is_empty()
        || !method.iter().copied().all(token)
        || target.is_empty()
        || !target.iter().all(u8::is_ascii_graphic)
        || !matches!(version, b"HTTP/1.0" | b"HTTP/1.1")
    {
        return None;
    }
    let mut host = false;
    let mut length = false;
    for line in lines {
        let line = line.strip_suffix(b"\r")?;
        let i = line.iter().position(|&b| b == b':')?;
        let (key, value) = line.split_at_checked(i)?;
        let value = value.get(1..)?;
        if key.is_empty()
            || !key.iter().copied().all(token)
            || value.iter().any(|&v| v != b'\t' && (v < 32 || v == 127))
        {
            return None;
        }
        if key.eq_ignore_ascii_case(b"host") {
            let name = value.trim_ascii();
            if host || name.is_empty() || !name.iter().all(u8::is_ascii_graphic) {
                return None;
            }
            host = true;
        }
        if key.eq_ignore_ascii_case(b"content-length") {
            if length || value.trim_ascii() != b"0" {
                return None;
            }
            length = true;
        }
        if key.eq_ignore_ascii_case(b"transfer-encoding") || key.eq_ignore_ascii_case(b"upgrade") {
            return None;
        }
    }
    if version == b"HTTP/1.1" && !host {
        return None;
    }
    Some(if matches!(method, b"GET" | b"HEAD") {
        match target {
            b"/metrics" => Path::Metrics,
            b"/health/live" => Path::Live,
            b"/health/ready" => Path::Ready,
            _ => Path::Missing,
        }
    } else {
        Path::Denied
    })
}

/// Supply the complete prefix and the number of bytes scanned previously.
/// A partial request cannot keep its slot after reaching the input limit.
#[must_use]
pub fn request(input: &[u8], previous: usize) -> Option<Request> {
    let head = input.starts_with(b"HEAD ");
    let bad = Some(Request {
        path: Path::Bad,
        head,
    });
    if previous > input.len() || input.len() > MAX_REQUEST {
        return bad;
    }
    let start = previous.saturating_sub(3);
    let Some(offset) = input
        .get(start..)?
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
    else {
        return if input.len() == MAX_REQUEST {
            bad
        } else {
            None
        };
    };
    let end = start + offset + 4;
    if end != input.len() {
        return bad;
    }
    let path = parse(input.get(..end - 2)?).unwrap_or(Path::Bad);
    Some(Request { path, head })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capacity;

struct Writer<'a> {
    out: &'a mut [u8],
    pos: usize,
}
impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Capacity> {
        let end = self.pos.checked_add(bytes.len()).ok_or(Capacity)?;
        self.out
            .get_mut(self.pos..end)
            .ok_or(Capacity)?
            .copy_from_slice(bytes);
        self.pos = end;
        Ok(())
    }
    fn number(&mut self, mut n: u64) -> Result<(), Capacity> {
        // A bounded ten-pair conversion. Only the leading pair can
        // lose a digit. Small counters need no intermediate buffer.
        const PAIRS: &[[u8; 2]] = b"0001020304050607080910111213141516171819\
            2021222324252627282930313233343536373839\
            4041424344454647484950515253545556575859\
            6061626364656667686970717273747576777879\
            8081828384858687888990919293949596979899"
            .as_chunks::<2>()
            .0;
        if n < 10 {
            return self.put(&[b'0' + u8::try_from(n).map_err(|_| Capacity)?]);
        }
        let mut buf = [0; 20];
        let mut used = 0;
        for digits in buf.as_rchunks_mut::<2>().1.iter_mut().rev() {
            let pair = usize::try_from(n % 100).map_err(|_| Capacity)?;
            *digits = *PAIRS.get(pair).ok_or(Capacity)?;
            used += 2;
            if n < 100 {
                used -= usize::from(n < 10);
                break;
            }
            n /= 100;
        }
        self.put(buf.get(20 - used..).ok_or(Capacity)?)
    }
}

/// Non-cumulative request counts in ascending upper-bound order.
pub const BOUNDS_NS: [u64; 7] = [
    1_000_000,
    5_000_000,
    10_000_000,
    50_000_000,
    100_000_000,
    1_000_000_000,
    u64::MAX,
];

#[derive(Default, Debug, Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // Independent health and alarm gauges can overlap.
pub struct Snapshot {
    pub live: bool,
    pub ready: bool,
    pub turns: u64,
    pub notify_errors: u64,
    pub logs_dropped: u64,
    pub connections: u64,
    pub capacity: u64,
    pub handshakes: u64,
    pub throttled: u64,
    pub auth_failures: u64,
    pub accepted: u64,
    pub refused: u64,
    pub buffers: u64,
    pub buffer_pressure: bool,
    pub database_pressure: bool,
    pub pressure_events: u64,
    pub blocked: u64,
    pub credit_withheld: u64,
    pub consumers: u64,
    pub unacked: u64,
    pub online: u64,
    pub idle: u64,
    pub failures: u64,
    pub allocations: u64,
    pub duration: [u64; 7],
    pub sum_ns: u64,
    pub storage: Option<[u64; 7]>,
    /// Saved receiver configurations, parked work deliveries and their body bytes.
    pub durable: Option<[u64; 3]>,
}

impl Snapshot {
    #[must_use]
    pub const fn publisher_pressure(&self) -> bool {
        self.buffer_pressure || self.database_pressure
    }
}

#[rustfmt::skip]
fn metrics(w:&mut Writer<'_>,s:&Snapshot)->Result<(),Capacity>{
    macro_rules! metric{
        ($name:literal,$kind:literal,$help:literal,$value:expr)=>{
            w.put(concat!("# HELP amqp_sql_",$name," ",$help,"\n# TYPE amqp_sql_",$name," ",$kind,"\namqp_sql_",$name," ").as_bytes())?;
            w.number($value)?;
            w.put(b"\n")?;
        };
    }
    w.put(concat!("# HELP amqp_sql_build_info Running broker version.\n# TYPE amqp_sql_build_info gauge\namqp_sql_build_info{version=\"",env!("CARGO_PKG_VERSION"),"\"} 1\n").as_bytes())?;
    metric!("live","gauge","Recent AMQP event loop progress.",u64::from(s.live));
    metric!("ready","gauge","Ready to serve AMQP traffic.",u64::from(s.ready));
    metric!("event_loop_turns_total","counter","AMQP event loop turns.",s.turns);
    metric!("logs_dropped_total","counter","Log records lost to queue pressure or write errors.",s.logs_dropped);
    metric!("notification_errors_total","counter","Failed service notifications after startup.",s.notify_errors);
    metric!("connections","gauge","Occupied AMQP connection slots.",s.connections);
    metric!("connection_capacity","gauge","Configured AMQP connection slots.",s.capacity);
    metric!("handshakes","gauge","AMQP sockets awaiting Open.",s.handshakes);
    metric!("authentication_deferrals_total","counter","SASL rate limit deferrals including retries.",s.throttled);
    metric!("authentication_failures_total","counter","SASL failures.",s.auth_failures);
    metric!("connections_accepted_total","counter","AMQP sockets registered.",s.accepted);
    metric!("connections_refused_total","counter","AMQP sockets shed at registration.",s.refused);
    metric!("message_buffers_used","gauge","Reserved message slots.",s.buffers);
    metric!("message_buffer_pressure","gauge","Shared message buffer pressure active.",u64::from(s.buffer_pressure));
    metric!("message_buffer_pressure_events_total","counter","Transitions into shared message buffer pressure.",s.pressure_events);
    metric!("database_pressure","gauge","PostgreSQL session pressure active.",u64::from(s.database_pressure));
    metric!("publishers_blocked_total","counter","AMQP 0-9-1 publisher block notifications.",s.blocked);
    metric!("publisher_credit_withheld_total","counter","AMQP 1.0 publisher links paused for resource pressure.",s.credit_withheld);
    metric!("consumers","gauge","Registered consumer slots.",s.consumers);
    metric!("delivery_slots_used","gauge","Reserved manual delivery slots.",s.unacked);
    metric!("database_sessions","gauge","Online PostgreSQL sessions.",s.online);
    metric!("database_sessions_idle","gauge","Idle PostgreSQL sessions.",s.idle);
    metric!("database_failures_total","counter","Failed PostgreSQL operations or connections.",s.failures);
    metric!("post_startup_allocations_total","counter","Heap allocations after startup.",s.allocations);
    if let Some([queues,ready,leased,age,dead,pending,oldest])=s.storage{
        metric!("queues","gauge","Stored queues.",queues);
        metric!("messages_ready","gauge","Queued messages available for delivery.",ready);
        metric!("messages_leased","gauge","Messages claimed for delivery.",leased);
        metric!("dead_letters_pending","gauge","Dead letters awaiting forwarding.",pending);
        metric!("dead_letter_oldest_age_seconds","gauge","Age of the oldest pending dead letter, zero when empty.",oldest);
        metric!("database_xid_age","gauge","Age of database frozen transaction ID.",age);
        metric!("database_dead_tuples","gauge","Estimated dead tuples in broker tables.",dead);
    }
    if let Some([sources,parked,bytes])=s.durable{
        metric!("durable_sources","gauge","Saved AMQP 1.0 receiver configurations.",sources);
        metric!("messages_parked","gauge","Work deliveries held for receiver recovery.",parked);
        metric!("messages_parked_bytes","gauge","Body bytes held for work delivery recovery.",bytes);
    }
    w.put(b"# HELP amqp_sql_database_request_duration_seconds Elapsed time of completed database operations.\n# TYPE amqp_sql_database_request_duration_seconds histogram\n")?;
    let mut count=0u64;
    for (bound,n) in ["0.001","0.005","0.01","0.05","0.1","1","+Inf"].iter().zip(s.duration){
        count=count.saturating_add(n);
        w.put(b"amqp_sql_database_request_duration_seconds_bucket{le=\"")?;
        w.put(bound.as_bytes())?;
        w.put(b"\"} ")?;
        w.number(count)?;
        w.put(b"\n")?;
    }
    w.put(b"amqp_sql_database_request_duration_seconds_count ")?;
    w.number(count)?;
    w.put(b"\namqp_sql_database_request_duration_seconds_sum ")?;
    w.number(s.sum_ns/1_000_000_000)?;
    w.put(b".")?;
    for divisor in [100_000_000,10_000_000,1_000_000,100_000,10_000,1000,100,10,1]{
        w.number(s.sum_ns/divisor%10)?;
    }
    w.put(b"\n")
}

/// Render one response with the same Content-Length for GET and HEAD.
/// # Errors
/// Returns an error when the fixed output buffer is too small.
pub fn reply(r: Request, s: &Snapshot, out: &mut [u8]) -> Result<usize, Capacity> {
    let (status, body): (&[u8], &[u8]) = match r.path {
        Path::Metrics => (b"200 OK", b""),
        Path::Live if s.live => (b"200 OK", b"live\n"),
        Path::Ready if s.ready => (b"200 OK", b"ready\n"),
        Path::Live | Path::Ready => (b"503 Service Unavailable", b"unavailable\n"),
        Path::Bad => (b"400 Bad Request", b"bad request\n"),
        Path::Missing => (b"404 Not Found", b"not found\n"),
        Path::Denied => (
            b"405 Method Not Allowed\r\nAllow: GET, HEAD",
            b"method not allowed\n",
        ),
    };
    let mut w = Writer { out, pos: 0 };
    w.put(b"HTTP/1.1 ")?;
    w.put(status)?;
    w.put(b"\r\nConnection: close\r\nContent-Type: text/plain; ")?;
    if r.path == Path::Metrics {
        w.put(b"version=0.0.4; ")?;
    }
    w.put(b"charset=utf-8\r\nContent-Length: ")?;
    let offset = w.pos;
    w.put(b"    \r\n\r\n")?;
    let header = w.pos;
    if r.path == Path::Metrics {
        metrics(&mut w, s)?;
    } else {
        w.put(body)?;
    }
    let len = w.pos - header;
    let mut field = Writer {
        out: w.out.get_mut(offset..offset + 4).ok_or(Capacity)?,
        pos: 0,
    };
    field.number(u64::try_from(len).map_err(|_| Capacity)?)?;
    Ok(if r.head { header } else { w.pos })
}
