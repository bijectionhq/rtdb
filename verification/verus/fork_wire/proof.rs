//! The records that open a fork, and the pin that its parent holds, as shipped. Each decodes to what it encoded.
#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/value/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/value/src/proto_field.rs"]
pub mod proto_field;
#[path = "../../../rust/crates/history/src/lineage/fork_wire.rs"]
mod fork_wire;

use fork_wire::{ForkCatalogRecord, ForkFilterOpeningRecord, ForkMaterializedRecord, ForkPinnedRecord, ForkReleasedRecord};
use vstd::prelude::*;

verus! {

fn catalog(record: ForkCatalogRecord) {
    let bytes = record.encode();
    proof { record.read_back(); }
    let read = ForkCatalogRecord::decode(bytes.as_slice());
    assert(read matches Ok(found) && found.fields() == record.fields());
}

fn opening(record: ForkFilterOpeningRecord<'_>) {
    let bytes = record.encode();
    proof { record.read_back(); }
    let read = ForkFilterOpeningRecord::decode(bytes.as_slice());
    assert(read matches Ok(found) && found.fields() == record.fields());
}

fn pinned(record: ForkPinnedRecord) {
    let bytes = record.encode();
    proof { record.read_back(); }
    let read = ForkPinnedRecord::decode(bytes.as_slice());
    assert(read matches Ok(found) && found.fields() == record.fields());
}

fn released(record: ForkReleasedRecord) {
    let bytes = record.encode();
    proof { record.read_back(); }
    let read = ForkReleasedRecord::decode(bytes.as_slice());
    assert(read matches Ok(found) && found.fields() == record.fields());
}

fn materialized(record: ForkMaterializedRecord) {
    let bytes = record.encode();
    proof { record.read_back(); }
    let read = ForkMaterializedRecord::decode(bytes.as_slice());
    assert(read matches Ok(found) && found.fields() == record.fields());
}

}

fn main() {}
