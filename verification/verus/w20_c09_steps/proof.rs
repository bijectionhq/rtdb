#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query-operators/src/sort/top_rows.rs"]
mod top_rows;
#[path = "../../../rust/crates/query-operators/src/sort/top_k/top_k_step.rs"]
mod top_k_step;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/sum_step.rs"]
mod sum_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/believed/believed_step.rs"]
mod believed_step;
#[path = "../../../rust/crates/typed-model/src/operators/query/resumable/equality/equality_step.rs"]
mod equality_step;
#[path = "../../../rust/crates/geometry/src/encounters/encounter_step.rs"]
mod encounter_step;
#[path = "../../../rust/crates/geometry/src/encounters/time_step.rs"]
mod time_step;

extern crate self as rtdb_typed_engine;
#[path = "../../../rust/crates/typed-engine/src/changes/coverage.rs"]
mod coverage;
pub mod changes { pub use crate::coverage::Reach; }
#[path = "../../../rust/crates/adapter-feeds/src/feeds/batch_order.rs"]
mod batch_order;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/page_end.rs"]
mod page_end;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/feed/change_step.rs"]
mod change_step;

mod laws;

fn main() {}
