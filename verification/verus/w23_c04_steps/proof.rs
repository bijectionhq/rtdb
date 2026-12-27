#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/xtql/src/cast_step.rs"]
mod cast_step;
#[path = "../../../rust/crates/grpc/src/egress_step.rs"]
mod egress_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/held_keys_step.rs"]
mod held_keys_step;
#[path = "../../../rust/crates/telemetry/src/metrics/observed_step.rs"]
mod observed_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_sql/sql_argument_table_step.rs"]
mod sql_argument_table_step;

mod laws;

fn main() {}
