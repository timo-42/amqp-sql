# ADR 0167 – Serving process privileges and Landlock

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement [ADR 0013 L20](0013-operations-and-linux-runtime.md) in
`serve_process`, the single-threaded entry point used by the CLI. Require
matching nonzero real, effective and saved user IDs. Set `no_new_privs`
and clear and verify the permitted, effective and inheritable capability
sets before binding. This also clears ambient capabilities. The system
unit empties the capability bounding set. Administrative commands,
memory planning and the existing embedding APIs retain caller policy.

Bind both listeners and finish PostgreSQL startup before applying
[Landlock](https://docs.kernel.org/userspace-api/landlock.html). Apply it
before creating password or HTTP workers so both inherit the restrictions.
Use the safe Rust landlock crate only during startup. Handle filesystem
and network rights through ABI 10 using the rights supported by the
running kernel. Permit no file reads, writes or execution. The
[TLS terminator](0129-tls-proxy.md) owns certificates. On supported
kernels deny new TCP connections and binds, UDP traffic and signals
outside the sandbox. Established listener descriptors remain usable.

With ABI 9 or later, grant pathname Unix socket lookup beneath the
configured PostgreSQL and filesystem notification socket directories.
Directory grants allow socket replacement during restarts. They also
cover other sockets under those directories. Choose dedicated directories
with trusted owners, keep their inodes stable and avoid sharing them
with unrelated services. The broker still uses the configured destinations.
Scope abstract sockets unless [the supervisor](0165-service-watchdog.md)
uses an abstract address. That exception leaves other abstract destinations
accessible. Older ABIs cannot enforce all of these rules.

Fail startup on setup errors. If the Landlock probe reports unavailable,
keep the user, capability and privilege restrictions and report the probe
result in the startup log. An unavailable probe can also indicate a syscall
filter. Inspect the reported ABI when deploying. Already open descriptors
remain usable, so the launcher should pass only needed descriptors.

## Verification

Run the restriction code in an isolated thread. Check inheritance,
file and executable denial, TCP bind and connect denial, existing listener
access, and Unix socket lookup inside and outside the permitted directory.
Read every CLI worker's Linux status during service. Exercise metrics,
systemd notifications, PostgreSQL reconnects and proxy connections.
Verify [the systemd unit](../deploy/amqp-sql.service) against the built
binary in CI. The unit targets a system service with a dedicated identity.
