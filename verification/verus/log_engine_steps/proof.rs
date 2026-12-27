#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/scope_step.rs"]
pub mod scope_step;

#[path = "../../../rust/crates/log/src/segment_step.rs"]
pub mod segment_step;

#[path = "../../../rust/crates/log/src/head_step.rs"]
pub mod head_step;

#[path = "../../../rust/crates/log/src/seat_step.rs"]
pub mod seat_step;

#[path = "../../../rust/crates/log/src/database_scope/boundary_step.rs"]
pub mod boundary_step;

#[path = "../../../rust/crates/log/src/recovery_history/window_step.rs"]
pub mod window_step;

#[path = "../../../rust/crates/log/src/segment_log/record_step.rs"]
pub mod record_step;

#[path = "../../../rust/crates/log/src/seat/opening_step.rs"]
pub mod opening_step;

#[path = "../../../rust/crates/log/src/segment_continuity/prior_step.rs"]
pub mod prior_step;

mod laws;

fn main() {}
