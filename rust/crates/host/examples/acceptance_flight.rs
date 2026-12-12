#![recursion_limit = "256"]
#![allow(dead_code)]

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
#[path = "../tests/flight_support/multi.rs"]
mod support;

#[tokio::main]
async fn main() {
    let mut args = std::env::args_os().skip(1);
    let ready = args.next().expect("a path for the ready port");
    let isolated = args.next().expect("an isolated database count");
    let isolated: u32 = isolated.to_str().unwrap().parse().expect("an isolated database count");
    let names: Vec<_> = (1..=isolated).map(|index| format!("rtdb_case_{index}")).collect();
    let placements: Vec<_> = names.iter().map(String::as_str).collect();
    let running = support::Running::start_with_placements(None, rtdb_flight_sql::FlightTransport::default(), &placements).await;
    let port = running.server.address().as_tcp().expect("a TCP listener").port();
    std::fs::write(ready, port.to_string()).expect("write fixture readiness");
    tokio::signal::ctrl_c().await.expect("wait for fixture shutdown");
    running.stop().await;
}
