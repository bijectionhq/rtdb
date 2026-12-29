#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/decimal_storage.rs"]
pub mod decimal_storage;
#[path = "../../../rust/crates/ipc/src/decimal/patch.rs"]
mod decimal_patch;
#[path = "../../../rust/crates/ipc/src/decimal_step.rs"]
mod ipc_decimal_step;
#[path = "../../../rust/crates/lang/src/regex_step.rs"]
mod regex_step;
#[path = "../../../rust/crates/lang/src/regex_work.rs"]
mod regex_work;
#[path = "../../../rust/crates/query/src/join_statistics_step.rs"]
mod join_statistics_step;
#[path = "../../../rust/crates/telemetry/src/metrics/meter_step.rs"]
mod meter_step;
#[path = "../../../rust/crates/read/src/count_contributors_step.rs"]
mod count_contributors_step;
#[path = "../../../rust/crates/host-config/src/config/authentication_step.rs"]
mod authentication_step;
#[path = "../../../rust/crates/sql/src/role_membership_step.rs"]
mod role_membership_step;

mod laws;

fn main() {}
