#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/seat/opening_step.rs"]
mod opening_step;

#[path = "../../../rust/crates/writer/src/pipeline/seat/seat_step.rs"]
mod seat_step;

#[path = "../../../rust/crates/writer/src/pipeline/seat/warm_prefix.rs"]
mod warm_prefix;

#[path = "../../../rust/crates/dr-export/src/image_export/cut_step.rs"]
mod cut_step;

mod laws;

fn main() {}
