#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/receipt_admission_step.rs"]
mod receipt_admission_step;
#[path = "../../../rust/crates/unit-store/src/publication/ending_step.rs"]
mod ending_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/history_floor_step.rs"]
mod history_floor_step;
#[path = "../../../rust/crates/fold-persisted/src/history/fence_edits_step.rs"]
mod fence_edits_step;
#[path = "../../../rust/crates/tx/src/transact/system_tables_step.rs"]
mod system_tables_step;
#[path = "../../../rust/crates/value/src/decimal_float_step.rs"]
mod decimal_float_step;

mod laws;

fn main() {}
