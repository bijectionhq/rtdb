#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/pool_watch/subscription/subscription_step.rs"]
mod subscription_step;
#[path = "../../../rust/crates/value/src/value/value_step.rs"]
mod value_step;
#[path = "../../../rust/crates/value/src/calendar/physical.rs"]
mod physical;
#[path = "../../../rust/crates/session/src/admission/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/tx/src/family/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_sql/transaction_sql_step.rs"]
mod transaction_sql_step;
#[path = "../../../rust/crates/row-deadlines/src/lanes/lanes_step.rs"]
mod lanes_step;

mod laws;

fn main() {}
