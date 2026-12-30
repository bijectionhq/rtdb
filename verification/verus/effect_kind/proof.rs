#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

#[path = "../../../rust/crates/tx-derive/src/record_effect/kind.rs"]
mod effect_kind;
use effect_kind::EffectKind;

extern crate self as rtdb_fold_core;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_read;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_submit;

// Only the production enum's discriminant is observed. Keep the payload types distinct.
pub struct KeptCount(pub Vec<u8>);

pub mod history {
    pub struct CountedGroup(pub Vec<u8>);
    pub struct GroupCount(pub Vec<u8>);
}
pub mod id {
    pub struct EntityId(pub Vec<u8>);
    pub struct Iid(pub Vec<u8>);
    pub struct TableRef(pub Vec<u8>);
    pub struct PlacementClass(pub Vec<u8>);
}
pub mod ordered {
    pub struct StructFields<T>(pub Vec<T>);
}
pub mod time {
    pub struct Interval(pub Vec<u8>);
}
pub mod value {
    pub struct Value(pub Vec<u8>);
}
pub mod erasure {
    pub struct EraseMark(pub Vec<u8>);
}
pub mod model {
    pub struct TableName(pub Vec<u8>);
}
pub mod submit {
    pub struct ExpiredEvent(pub Vec<u8>);
}

#[path = "../../../rust/crates/tx-derive/src/record_effect/recorded.rs"]
mod recorded;

extern crate self as rtdb_value;
extern crate self as rtdb_domain;
#[path = "../../../rust/crates/domain/src/table_versions/advance_step.rs"]
mod advance_step;
pub mod table_versions { pub use crate::advance_step::Entry; }

mod laws;

fn main() {}
