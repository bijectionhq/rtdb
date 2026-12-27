#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/submit/interest/interest_w41_step.rs"]
mod interest_w41_step;
#[path = "../../../rust/crates/keys/src/key_state.rs"]
pub mod key_state;
#[path = "../../../rust/crates/keys/src/keyrings/lineage_secrets/lineage_secrets_w41_step.rs"]
mod lineage_secrets_w41_step;
#[path = "../../../rust/crates/cell/src/lifecycle/node_heads/node_heads_w41_step.rs"]
mod node_heads_w41_step;
#[path = "../../../rust/crates/query/src/operators/operators_w41_step.rs"]
mod operators_w41_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/predecessor/predecessor_w41_step.rs"]
mod predecessor_w41_step;
#[path = "../../../rust/crates/trust/src/principal/principal_w41_step.rs"]
mod principal_w41_step;
#[path = "../../../rust/crates/crypto/src/signing_domain/signing_domain_w41_step.rs"]
mod signing_domain_w41_step;
#[path = "../../../rust/crates/cell-registers/src/standing/standing_w41_step.rs"]
mod standing_w41_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/submission_w41_step.rs"]
mod submission_w41_step;
#[path = "../../../rust/crates/typed-model/src/submit/submit_w41_step.rs"]
mod submit_w41_step;

mod laws;

fn main() {}
