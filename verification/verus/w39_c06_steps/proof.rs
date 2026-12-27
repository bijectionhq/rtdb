#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client-api/src/archive/journal/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/cell-records/src/byte_text/byte_text_step.rs"]
mod byte_text_step;
#[path = "../../../rust/crates/adapter-server/src/protocol/decode/admin/admin_step.rs"]
mod admin_step;
#[path = "../../../rust/crates/log/src/proven_root/proven_root_step.rs"]
mod proven_root_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/region_recovery_w39_step.rs"]
mod region_recovery_w39_step;

mod laws;

fn main() {}
