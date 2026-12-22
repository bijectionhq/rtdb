#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_history;

#[path = "../../../rust/crates/history/src/lineage/imported.rs"]
mod imported;

#[path = "../../../rust/crates/history/src/lineage/statement.rs"]
mod statement;

mod lineage {
    pub use crate::imported::Imported;
}

#[path = "../../../rust/crates/history/src/frame_header/version_line.rs"]
mod version_line;

#[path = "../../../rust/crates/history/src/frame_header/placement.rs"]
mod placement;

mod frame_header {
    pub(crate) use crate::version_line::alignment;
}

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/log/src/segment_log/record_frame.rs"]
mod record_frame;

#[path = "../../../rust/crates/log/src/segment_log/charge.rs"]
mod charge;

#[path = "../../../rust/crates/tx/src/replay/birth.rs"]
mod birth;

#[path = "../../../rust/crates/value/src/canonical.rs"]
mod canonical;

#[path = "../../../rust/crates/value/src/varint.rs"]
pub mod varint;

#[path = "../../../rust/crates/value/src/submessage.rs"]
pub mod submessage;

#[path = "../../../rust/crates/value/src/schema/frame.rs"]
pub mod schema;

#[path = "../../../rust/crates/history/src/entry/wire.rs"]
mod wire;

#[path = "../../../rust/crates/tx/src/transact/extension.rs"]
mod extension;

#[path = "../../../rust/crates/tx/src/transact/recorded.rs"]
mod recorded;

mod codec;

mod laws;

mod read_back;

fn main() {}
