#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/portable/portable_w31_step.rs"]
mod portable_w31_step;
#[path = "../../../rust/crates/tx/src/transact/decide/decide_w31_step.rs"]
mod decide_w31_step;
#[path = "../../../rust/crates/tx/src/replay/replay_w31_step.rs"]
mod replay_w31_step;

fn main() {}
