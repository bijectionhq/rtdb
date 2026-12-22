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

mod codec;

mod laws;

fn main() {}
