#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/publication_step.rs"]
mod publication_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/quarantine_step.rs"]
mod quarantine_step;
#[path = "../../../rust/crates/host/src/local_listener_step.rs"]
mod local_listener_step;
#[path = "../../../rust/crates/query/src/index_source/range_scan_step.rs"]
mod range_scan_step;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
mod fixed;
#[path = "../../../rust/crates/scalar/src/ordered_hex/shortest.rs"]
mod shortest;
#[path = "../../../rust/crates/adapter-services/src/protocol/renewal_step.rs"]
mod renewal_step;

mod laws;

fn main() {}
