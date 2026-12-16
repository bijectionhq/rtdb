#![recursion_limit = "256"]
#![allow(dead_code)]

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
#[path = "../tests/wire_support/mod.rs"]
mod support;

fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES)
        .enable_all()
        .build()
        .expect("start RTDB acceptance runtime")
        .block_on(serve());
}

async fn serve() {
    let mut args = std::env::args_os().skip(1);
    let ready = args.next().expect("a path for the ready port");
    let isolated = args.next().map(|value| value.to_str().unwrap().parse::<u32>().expect("an isolated database count")).unwrap_or(0);
    let running = support::Running::start_with_databases(
        rtdb_pgwire::ServerConfig::default(), support::Front::Plain, rtdb_auth::AuthConfig::InsecureLocalRoot,
        None, |_| {}, isolated,
    ).await;
    let port = running.server.address().as_tcp().expect("a TCP listener").port();
    std::fs::write(ready, port.to_string()).expect("write fixture readiness");
    tokio::signal::ctrl_c().await.expect("wait for fixture shutdown");
    running.stop().await;
}
