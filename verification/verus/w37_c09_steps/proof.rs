#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/connections/connections_step.rs"]
mod connections_step;
#[path = "../../../rust/crates/client/src/feed/feed_step.rs"]
mod feed_step;
#[path = "../../../rust/crates/client-api/src/client_api_step.rs"]
mod client_api_step;
#[path = "../../../rust/crates/client-api/src/retry_key/retry_step.rs"]
mod retry_step;
#[path = "../../../rust/crates/client-api/src/lease/pin_step.rs"]
mod pin_step;
#[path = "../../../rust/crates/log/src/database_scope/pool_clocks/pool_clocks_step.rs"]
mod pool_clocks_step;

mod laws;

fn main() {}
