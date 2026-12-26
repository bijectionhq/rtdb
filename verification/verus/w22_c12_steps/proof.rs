#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/host/src/peer_cache_server_step.rs"]
mod peer_cache_server_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/verbs_step.rs"]
mod verbs_step;
#[path = "../../../rust/crates/lang/src/like_step.rs"]
mod like_step;
#[path = "../../../rust/crates/lang/src/like_runs.rs"]
mod like_runs;
#[path = "../../../rust/crates/tx/src/decide_step.rs"]
mod decide_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/fences_step.rs"]
mod fences_step;
#[path = "../../../rust/crates/fold-persisted/src/history/staging/body_step.rs"]
mod body_step;

mod laws;

fn main() {}
