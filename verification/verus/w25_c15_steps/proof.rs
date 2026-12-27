#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/claim/limits.rs"]
mod limits;
#[path = "../../../rust/crates/value/src/claim_step.rs"]
mod claim_step;
#[path = "../../../rust/crates/value/src/claim/range.rs"]
mod range;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/reads_step.rs"]
mod reads_step;
#[path = "../../../rust/crates/index/src/zone_map_step.rs"]
mod zone_map_step;
#[path = "../../../rust/crates/pg-codec/src/errors_step.rs"]
mod errors_step;
#[path = "../../../rust/crates/writer/src/parked_floor_step.rs"]
mod parked_floor_step;
#[path = "../../../rust/crates/adapter-api/src/typed/wakeup_step.rs"]
mod wakeup_step;

mod laws;

fn main() {}
