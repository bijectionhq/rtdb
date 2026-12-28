#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/statement_read_step.rs"]
mod statement_read_step;
#[path = "../../../rust/crates/session/src/connection/attached_connection/attached_connection_step.rs"]
mod attached_connection_step;
#[path = "../../../rust/crates/unit-store/src/cache/cache_step.rs"]
mod cache_step;
#[path = "../../../rust/crates/database/src/replica/replica_step.rs"]
mod replica_step;
#[path = "../../../rust/crates/adapter-feeds/src/read_progress/read_progress_step.rs"]
mod read_progress_step;
#[path = "../../../rust/crates/cell/src/decide/decide_step.rs"]
mod decide_step;
#[path = "../../../rust/crates/cell/src/head_access/head_access_step.rs"]
mod head_access_step;
#[path = "../../../rust/crates/cell/src/observed_line/observed_line_step.rs"]
mod observed_line_step;
#[path = "../../../rust/crates/cell-registers/src/feed_standing/step.rs"]
mod feed_standing_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/birth/birth_step.rs"]
mod birth_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_step.rs"]
mod swap_step;

mod laws;

fn main() {}
