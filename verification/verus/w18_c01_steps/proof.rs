#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/history_pin_follow_step.rs"]
mod history_pin_follow_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/export_step.rs"]
mod export_step;
#[path = "../../../rust/crates/index/src/occupancy_step.rs"]
mod occupancy_step;
#[path = "../../../rust/crates/adapter-services/src/admin/cell_operator/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/sealed_changes/range_step.rs"]
mod range_step;
#[path = "../../../rust/crates/maintenance/src/unit_purge_step.rs"]
mod unit_purge_step;

mod laws;

fn main() {}
