#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/request/request_step.rs"]
mod request_step;
#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/route_feed/route_feed_step.rs"]
mod route_feed_step;
#[path = "../../../rust/crates/history/src/lineage/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/host/src/maintenance/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/sql-indexes/src/vector/read/read_step.rs"]
mod read_step;

mod laws;

fn main() {}
