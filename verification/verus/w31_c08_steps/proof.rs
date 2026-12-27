#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/scoped_head/birth_gate/birth_step.rs"]
mod birth_step;
#[path = "../../../rust/crates/log/src/scoped_head/installed_keepers/installed_keepers_w31_step.rs"]
mod installed_keepers_w31_step;
#[path = "../../../rust/crates/session/src/portable/portable_w31_step.rs"]
mod portable_w31_step;
#[path = "../../../rust/crates/tx/src/transact/decide/decide_w31_step.rs"]
mod decide_w31_step;
#[path = "../../../rust/crates/tx/src/replay/replay_w31_step.rs"]
mod replay_w31_step;

mod laws;

fn main() {}
