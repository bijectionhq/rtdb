#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;

// The dependency runner supplies the same witnessed-time rules that Cargo pins.
mod witnessed_time;
pub use witnessed_time::{DeadlineVerdict, arm_deadline, judge_spec, judge_witness, witness_before};

#[path = "../../../../rust/crates/domain/src/relay_witness.rs"]
mod relay_witness;

fn main() {}
