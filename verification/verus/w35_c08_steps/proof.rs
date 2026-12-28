#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/decimal_float_w35_step.rs"]
mod decimal_float_w35_step;
#[path = "../../../rust/crates/frame-evidence/src/historical_cut/historical_cut_w35_step.rs"]
mod historical_cut_w35_step;
#[path = "../../../rust/crates/session/src/statement_settings/statement_settings_w35_step.rs"]
mod statement_settings_w35_step;

mod laws;

fn main() {}
