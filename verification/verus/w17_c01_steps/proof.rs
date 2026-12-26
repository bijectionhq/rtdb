#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/history_pin_rule_step.rs"]
mod history_pin_rule_step;
#[path = "../../../rust/crates/keys/src/bucket/file_step.rs"]
mod file_step;
#[path = "../../../rust/crates/log/src/deadline/append_step.rs"]
mod append_step;
#[path = "../../../rust/crates/cell/src/peer/control_client_step.rs"]
mod control_client_step;
#[path = "../../../rust/crates/columnar/src/parts_step.rs"]
mod parts_step;
#[path = "../../../rust/crates/sql/src/column_bindings_step.rs"]
mod column_bindings_step;

mod laws;

fn main() {}
