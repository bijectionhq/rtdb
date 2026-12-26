#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/arena/arena_step.rs"]
mod arena_step;
#[path = "../../../rust/crates/query-operators/src/grouped/grouped_step.rs"]
mod grouped_step;
#[path = "../../../rust/crates/sql-indexes/src/ordered/ordered_step.rs"]
mod ordered_step;
#[path = "../../../rust/crates/writer/src/pipeline/expiry/owner/owner_step.rs"]
mod owner_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/refused_open/refused_open_step.rs"]
mod refused_open_step;

#[path = "../../../rust/crates/adapter-api/src/typed/work/work_step.rs"]
mod work_step;

mod laws;

fn main() {}
