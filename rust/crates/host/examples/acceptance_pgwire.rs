#![recursion_limit = "256"]
#![allow(dead_code)]

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
#[path = "../tests/wire_support/mod.rs"]
mod support;

#[tokio::main]
async fn main() {
    let ready = std::env::args_os().nth(1).expect("a path for the ready port");
    let running = support::Running::start(rtdb_pgwire::ServerConfig::default(), None).await;
    let port = running.server.address().as_tcp().expect("a TCP listener").port();
    std::fs::write(ready, port.to_string()).expect("write fixture readiness");
    tokio::signal::ctrl_c().await.expect("wait for fixture shutdown");
    running.stop().await;
}
