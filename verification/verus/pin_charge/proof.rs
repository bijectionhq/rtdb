#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod error;
#[path = "../../../rust/crates/history/src/history_pin_follow_step.rs"]
mod history_pin_follow_step;
#[path = "../../../rust/crates/history/src/history_pin_order_step.rs"]
mod history_pin_order_step;
#[path = "../../../rust/crates/history/src/history_pin_w29_step.rs"]
mod history_pin_w29_step;
#[path = "../../../rust/crates/history/src/history_pin/policy.rs"]
mod policy;

#[path = "../../../rust/crates/value/src/budget.rs"]
mod budget;
#[path = "../../../rust/crates/history/src/pin_charge.rs"]
mod production;
use production as pin_charge;
mod laws;

fn main() {}
