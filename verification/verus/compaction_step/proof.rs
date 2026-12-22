#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/compact/decision_step.rs"]
mod decision_step;

#[path = "../../../rust/crates/maintenance/src/compact/horizon_step.rs"]
mod horizon_step;

#[path = "../../../rust/crates/maintenance/src/compact/kept_date.rs"]
mod kept_date;

#[path = "../../../rust/crates/maintenance/src/compact/row_date.rs"]
mod row_date;

#[path = "../../../rust/crates/maintenance/src/compact/account.rs"]
mod account;

mod laws;

fn main() {}
