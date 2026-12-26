#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/keys/src/family_head/recovery/witness/authority_step.rs"]
mod authority_step;
#[path = "../../../rust/crates/keys/src/database_secret_step.rs"]
mod database_secret_step;
#[path = "../../../rust/crates/tx/src/typed/cells/columnar_step.rs"]
mod columnar_step;
#[path = "../../../rust/crates/cell/src/control/partner_node_step.rs"]
mod partner_node_step;
#[path = "../../../rust/crates/host/src/config/domain_step.rs"]
mod domain_step;

mod laws;

fn main() {}
