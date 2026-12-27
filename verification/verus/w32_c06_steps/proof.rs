#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/decisions/attachment/attachment_step.rs"]
mod attachment_step;
#[path = "../../../rust/crates/typed-engine/src/judge/judge_w32_step.rs"]
mod judge_w32_step;
#[path = "../../../rust/crates/log/src/seat/seat_w32_step.rs"]
mod seat_w32_step;
#[path = "../../../rust/crates/log/src/scoped_head/scoped_head_w32_step.rs"]
mod scoped_head_w32_step;

mod laws;

fn main() {}
