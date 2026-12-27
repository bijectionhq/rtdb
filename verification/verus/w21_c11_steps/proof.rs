#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/witness/authority_step.rs"]
mod authority_step;
#[path = "../../../rust/crates/columnar/src/read_rules.rs"]
mod read_rules;
#[path = "../../../rust/crates/columnar/src/run_ends.rs"]
mod run_ends;
#[path = "../../../rust/crates/columnar/src/values_step.rs"]
mod values_step;
#[path = "../../../rust/crates/columnar/src/values_funded/values_funded_step.rs"]
mod values_funded_step;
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
