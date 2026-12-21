#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use amqp_sql_protocol::proxy::source;
use core::hint::black_box;
use gungraun::{library_benchmark, library_benchmark_group, main};
#[library_benchmark]
fn tls() -> Option<core::net::IpAddr> {
    source(black_box(include_bytes!("../../../fuzz/corpus/proxy/tls")))
}
#[library_benchmark]
fn mutual() -> Option<core::net::IpAddr> {
    amqp_sql_protocol::proxy::mutual(black_box(include_bytes!(
        "../../../fuzz/corpus/proxy/mutual"
    )))
    .map(|p| p.0)
}
library_benchmark_group!(name = forwarding, benchmarks = [tls, mutual]);
main!(library_benchmark_groups = forwarding);
