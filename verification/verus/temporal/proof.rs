#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
pub use timestamp::Timestamp;

#[path = "../../../rust/crates/fold-core/src/temporal/event_step.rs"]
mod events;
#[path = "../../../rust/crates/fold-core/src/temporal/order_step.rs"]
mod ordering;
#[path = "../../../rust/crates/fold-core/src/temporal/basis_step.rs"]
mod basis;
#[path = "../../../rust/crates/fold-core/src/temporal/ceiling_step.rs"]
mod ceiling;

#[path = "../../../rust/crates/fold-core/src/temporal/repr/steps.rs"]
mod representation;

mod laws;
mod link_projection;

fn main() {}
