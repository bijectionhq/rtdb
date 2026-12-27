#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/peer/image_holders_step.rs"]
mod image_holders_step;
#[path = "../../../rust/crates/database/src/delivery/cleared_step.rs"]
mod cleared_step;
#[path = "../../../rust/crates/host/src/assemble_step.rs"]
mod assemble_step;
#[path = "../../../rust/crates/identity/src/port_step.rs"]
mod port_step;
#[path = "../../../rust/crates/tx-contract/src/transaction_api/request_step.rs"]
mod request_step;
#[path = "../../../rust/crates/typed-engine/src/judge/replaced_step.rs"]
mod replaced_step;

mod laws;

fn main() {}
