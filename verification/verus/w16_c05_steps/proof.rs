#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/identity/src/node/node_step.rs"]
mod node_step;
#[path = "../../../rust/crates/writer/src/pipeline/flush/flush_step.rs"]
mod flush_step;
#[path = "../../../rust/crates/columnar/src/values_funded/values_funded_step.rs"]
mod values_funded_step;
#[path = "../../../rust/crates/typed-model/src/read/series/range/range_step.rs"]
mod range_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/acts_step.rs"]
mod acts_step;
#[path = "../../../rust/crates/unit-store/src/lineage/unconfirmed_holds/unconfirmed_holds_step.rs"]
mod unconfirmed_holds_step;

mod laws;

fn main() {}
