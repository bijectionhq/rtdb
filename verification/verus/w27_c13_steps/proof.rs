#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/changes/change_page_step.rs"]
mod change_page_step;
#[path = "../../../rust/crates/domain/src/pool/need/pool_need_step.rs"]
mod pool_need_step;
#[path = "../../../rust/crates/cell/src/fresh_step.rs"]
mod fresh_step;
#[path = "../../../rust/crates/eval/src/walk_step.rs"]
mod walk_step;
#[path = "../../../rust/crates/keys/src/keyrings/page_key_step.rs"]
mod page_key_step;
#[path = "../../../rust/crates/session/src/node_runtime/metrics_step.rs"]
mod metrics_step;

mod laws;

fn main() {}
