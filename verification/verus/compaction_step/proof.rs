#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_catalog;
extern crate self as rtdb_value;
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/database/order.rs"]
mod database_order;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
pub use timestamp::Timestamp;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }
#[path = "../../../rust/crates/fold-core/src/temporal/event_step.rs"]
mod event_step;
#[path = "../../../rust/crates/fold-core/src/temporal/ceiling_step.rs"]
mod ceiling_step;
#[path = "../../../rust/crates/fold-core/src/each_step.rs"]
mod each_step;
#[path = "../../../rust/crates/fold-core/src/temporal/range_walk.rs"]
mod range_walk;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
mod coord {
    pub use crate::database::{DatabaseId, Version};
}

#[path = "../../../rust/crates/maintenance/src/compact/decision_step.rs"]
mod decision_step;

#[path = "../../../rust/crates/maintenance/src/compact/horizon_step.rs"]
mod horizon_step;

#[path = "../../../rust/crates/maintenance/src/compact/fate_step.rs"]
mod fate_step;

#[path = "../../../rust/crates/maintenance/src/compact/same_time_step.rs"]
mod same_time_step;

#[path = "../../../rust/crates/maintenance/src/compact/row_fate.rs"]
mod row_fate;

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

#[path = "../primary_walk/page_statement.rs"]
mod page_statement;

#[path = "../../../rust/crates/maintenance/src/compact/kept_date.rs"]
mod kept_date;

#[path = "../../../rust/crates/catalog/src/account.rs"]
mod account;

#[path = "../../../rust/crates/catalog/src/rebuild_account.rs"]
mod rebuild_account;

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/floor_step.rs"]
mod floor_step;

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/publication_step.rs"]
mod publication_step;

#[path = "../../../rust/crates/maintenance/src/merge/dealt.rs"]
mod dealt;

mod laws;
mod merge_order;
mod visit_cells;

fn main() {}
