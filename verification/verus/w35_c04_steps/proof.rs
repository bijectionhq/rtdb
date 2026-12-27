#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
pub mod hash { pub type Digest = [u8; 32]; }

#[path = "../../../rust/crates/typed-model/src/erase/binding/unit.rs"]
pub mod unit;
#[path = "../../../rust/crates/typed-model/src/erase/binding/probe.rs"]
pub mod probe;
#[path = "../../../rust/crates/typed-model/src/erase/binding/verdict.rs"]
pub mod verdict;
#[path = "../../../rust/crates/ipc/src/record_spans/record_spans_w35_step.rs"]
mod record_spans_w35_step;
#[path = "../../../rust/crates/maintenance/src/key_tables/key_tables_w35_step.rs"]
mod key_tables_w35_step;
#[path = "../../../rust/crates/tx/src/transact/answer_replay/ranked/ranked_w35_step.rs"]
mod ranked_w35_step;
#[path = "../../../rust/crates/writer/src/pipeline/erasure/adoption/adoption_w35_step.rs"]
mod adoption_w35_step;

mod laws;

fn main() {}
