#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/paid/paid_step.rs"]
mod paid_step;
#[path = "../../../rust/crates/columnar/src/ipc/ipc_step.rs"]
mod ipc_step;
#[path = "../../../rust/crates/typed-model/src/interest/interest_step.rs"]
mod interest_step;
#[path = "../../../rust/crates/query/src/sections/read/select_step.rs"]
mod select_step;
#[path = "../../../rust/crates/geometry/src/space/space_step.rs"]
mod space_step;
#[path = "../../../rust/crates/host/src/key_births/births_step.rs"]
mod births_step;

mod laws;

fn main() {}
