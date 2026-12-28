#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/changes/src/changes/delivery.rs"]
mod delivery;

#[path = "../../../rust/crates/changes/src/changes/replaced.rs"]
mod replaced;

#[path = "../../../rust/crates/changes/src/changes/told.rs"]
mod told;

#[path = "../../../rust/crates/query/src/changes/coverage.rs"]
mod coverage;

#[path = "../../../rust/crates/changes/src/changes/scoped_number.rs"]
mod scoped_number;

#[path = "../../../rust/crates/fold-persisted/src/history/signed_line.rs"]
mod signed_line;

#[path = "../../../rust/crates/fold-persisted/src/history/signers.rs"]
mod signers;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord {
    pub use crate::database::Version;
}
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_query;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_changes;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/changes/src/changes/writer_cursor.rs"]
mod writer_cursor;
pub mod changes {
    pub use crate::coverage::Reach;
    pub use crate::delivery::is_within;
    pub use crate::replaced::PutOrigin;
}
#[path = "../../../rust/crates/adapter-feeds/src/feeds/page_start.rs"]
mod page_start;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/page_end.rs"]
mod page_end;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/line_point.rs"]
mod line_point;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/clear_history.rs"]
mod clear_history;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/row_commit.rs"]
mod row_commit;

#[path = "../../../rust/crates/session/src/visibility/page_step.rs"]
mod page_step;

mod laws;

fn main() {}
