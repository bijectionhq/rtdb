#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/control/partner_node/partner_node_w42_step.rs"]
mod partner_node_w42_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/values/values_w42_step.rs"]
mod values_w42_step;
#[path = "../../../rust/crates/unit-store/src/lineage/unconfirmed_holds/unconfirmed_holds_w42_step.rs"]
mod unconfirmed_holds_w42_step;

mod laws;

fn main() {}
