#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-scan/src/iid_path/iid_path_step.rs"]
mod iid_path_step;
#[path = "../../../rust/crates/tx-derive/src/publication/stored_body/stored_body_step.rs"]
mod stored_body_step;

mod laws;

fn main() {}
