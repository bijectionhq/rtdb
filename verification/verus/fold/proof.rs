#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold/src/ack.rs"]
mod ack;
#[path = "../../../rust/crates/fold/src/admission_bounds.rs"]
mod admission_bounds;
#[path = "../../../rust/crates/fold/src/cover.rs"]
mod cover;
#[path = "../../../rust/crates/fold/src/ready.rs"]
mod ready;

#[path = "../../../rust/crates/fold/src/cursor_decision.rs"]
mod cursor_decision;
#[path = "../../../rust/crates/fold/src/intake.rs"]
mod intake;
#[path = "../../../rust/crates/fold/src/select.rs"]
mod select;
mod laws;
mod projections;

#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;

mod journal_checkpoint;

mod journal_pages;

fn main() {}
