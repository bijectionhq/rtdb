#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_changes_w40_step.rs"]
mod adapter_changes_w40_step;
#[path = "../../../rust/crates/embedded/src/database/database_w40_step.rs"]
mod database_w40_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/durable_roots_w40_step.rs"]
mod durable_roots_w40_step;
#[path = "../../../rust/crates/query/src/sections/query/rank_windows/rank_windows_w40_step.rs"]
mod rank_windows_w40_step;
#[path = "../../../rust/crates/log/src/refusal/refusal_w40_step.rs"]
mod refusal_w40_step;
#[path = "../../../rust/crates/embedded/src/session/session_w40_step.rs"]
mod session_w40_step;

#[path = "../../../rust/crates/embedded/src/submission.rs"]
mod submission;

mod laws;

fn main() {}
