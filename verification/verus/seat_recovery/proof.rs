#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/seat/recovery_cause.rs"]
mod recovery_cause;
use recovery_cause::RecoveryCause;

#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/failure.rs"]
mod failure;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/machine.rs"]
mod machine;

mod laws;

fn main() {}
