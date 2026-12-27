#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/snapshot_step.rs"]
mod snapshot_step;
#[path = "../../../rust/crates/tx/src/typed/routers/routers_step.rs"]
mod routers_step;
#[path = "../../../rust/crates/fold-persisted/src/router_rows/router_rows_step.rs"]
mod router_rows_step;
#[path = "../../../rust/crates/typed-engine/src/query/vector/vector_step.rs"]
mod vector_step;
#[path = "../../../rust/crates/value/src/error/carriage_step.rs"]
mod carriage_step;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/row_deadlines/due_step.rs"]
mod due_step;
#[path = "../../../rust/crates/adapter-services/src/cell/row_due/ticket_step.rs"]
mod ticket_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/desk_step.rs"]
mod desk_step;

mod laws;

fn main() {}
