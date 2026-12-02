#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/types/src/timestamp.rs"]
mod timestamp;
pub use timestamp::Timestamp;

#[path = "../../../rust/crates/temporal/src/event_step.rs"]
mod events;
#[path = "../../../rust/crates/temporal/src/order_step.rs"]
mod ordering;
#[path = "../../../rust/crates/temporal/src/basis_step.rs"]
mod basis;
#[path = "../../../rust/crates/temporal/src/ceiling_step.rs"]
mod ceiling;

#[path = "../../../rust/crates/temporal/src/repr/steps.rs"]
mod representation;

mod laws;
mod link_projection;

fn main() {}
