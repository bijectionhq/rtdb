#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/host/src/metrics/carry_step.rs"]
mod carry_step;
#[path = "../../../rust/crates/xtql/src/edn_step.rs"]
mod edn_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/globals_step.rs"]
mod globals_step;
#[path = "../../../rust/crates/host/src/metric_export/points_step.rs"]
mod points_step;
#[path = "../../../rust/crates/host/src/metrics/rollover_step.rs"]
mod rollover_step;
#[path = "../../../rust/crates/host/src/metrics/turn_step.rs"]
mod turn_step;
#[path = "../../../rust/crates/sql-indexes/src/vector_step.rs"]
mod vector_step;

mod laws;

fn main() {}
