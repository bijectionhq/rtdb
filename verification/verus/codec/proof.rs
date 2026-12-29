#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;
extern crate self as rtdb_history;

#[path = "../../../rust/crates/history/src/identity/imported.rs"]
mod imported;

#[path = "../../../rust/crates/domain/src/birth_terms/statement.rs"]
mod statement;

mod lineage {
    pub use crate::imported::Imported;
}

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/placement.rs"]
mod placement;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/tx-derive/src/record_codec/codec_step.rs"]
mod codec_step;

#[path = "../../../rust/crates/tx-derive/src/record_codec/fixture_step.rs"]
mod fixture_step;

#[path = "../../../rust/crates/tx-derive/src/record_codec/record_frame.rs"]
mod record_frame;

#[path = "../../../rust/crates/tx/src/replay/birth.rs"]
mod birth;

#[path = "../../../rust/crates/value/src/canonical.rs"]
mod canonical;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;

#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
pub mod submessage;

#[path = "../../../rust/crates/storage-encoding/src/schema/frame.rs"]
pub mod schema;

#[path = "../../../rust/crates/history/src/entry/wire.rs"]
mod wire;

#[path = "../../../rust/crates/tx/src/transact/recorded.rs"]
mod recorded;

mod codec;

mod laws;

mod read_back;

fn main() {}
