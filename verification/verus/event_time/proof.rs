#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
pub mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/order_time.rs"]
pub mod order_time;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod line;
pub mod coord {
    pub use crate::database::Version;
}
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;
#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;
#[path = "../../../rust/crates/storage-encoding/src/time/event_position.rs"]
pub mod event_position;
#[path = "../../../rust/crates/storage-encoding/src/time/origin_bytes.rs"]
pub mod origin_bytes;
#[path = "../../../rust/crates/storage-encoding/src/time/log_cutoff.rs"]
pub mod log_cutoff;

#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
pub mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
pub mod iid;
#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
#[path = "../../../rust/crates/storage-encoding/src/time/event_order.rs"]
pub mod event_order;
#[path = "../../../rust/crates/storage-encoding/src/time/position_bytes.rs"]
pub mod position_bytes;
#[path = "../../../rust/crates/storage-encoding/src/time/row_rank.rs"]
pub mod row_rank;
#[path = "../../../rust/crates/storage-encoding/src/time_step.rs"]
pub mod time_step;
#[path = "../../../rust/crates/storage-encoding/src/time/header.rs"]
pub mod header;

pub mod id { pub use crate::iid::Iid; }
pub mod time { pub use crate::interval::Interval; }
pub use event_op::EventOp;
pub use event_position::EventPosition;

mod laws;

fn main() {}
