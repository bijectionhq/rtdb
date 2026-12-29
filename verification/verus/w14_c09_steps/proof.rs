#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/pool_watch/subscription/subscription_step.rs"]
mod subscription_step;
#[path = "../../../rust/crates/storage-encoding/src/value/value_step.rs"]
mod value_step;
#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
mod civil_date;
#[path = "../../../rust/crates/storage-encoding/src/calendar/physical.rs"]
mod physical;
#[path = "../../../rust/crates/session/src/admission/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/tx-derive/src/family/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_sql/transaction_sql_step.rs"]
mod transaction_sql_step;

mod laws;

fn main() {}
