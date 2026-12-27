#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/cells_step.rs"]
mod cells_step;
#[path = "../../../rust/crates/flight-sql/src/auth_step.rs"]
mod auth_step;
#[path = "../../../rust/crates/pg-codec/src/pg_type_step.rs"]
mod pg_type_step;
#[path = "../../../rust/crates/pg-codec/src/bind_step.rs"]
mod bind_step;
#[path = "../../../rust/crates/typed/src/submit/wakeup_lane/layout/visibility.rs"]
mod layout_visibility;

use pg_type_step::PgType;

mod laws;

fn main() {}
