#![feature(proc_macro_hygiene)]

extern crate self as rtdb_history;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;

#[path = "../reply_inputs/hashing.rs"]
mod hashing;

mod leaf;

// The declarations of the parts `layout.rs` reads, with the names and types of production. Only a leaf's carrier differs.
mod hash { pub type Digest = [u8; 32]; }
mod row_deadline {
    pub struct Armed { pub at_micros: i64, pub event_id: crate::leaf::Event }
}
mod fence {
    pub struct FenceNamespace(pub crate::hash::Digest);
    pub struct FenceLineage { pub ledger: crate::coord::DatabaseId, pub marker: u64, pub epoch: u32 }
    pub struct FenceKey { pub lineage: FenceLineage, pub slot: u32 }
    pub struct FenceId { pub namespace: FenceNamespace, pub key: FenceKey }
    pub enum FenceValue { At(crate::leaf::Raised), Sealed }
    pub struct FenceState { pub fence: FenceId, pub value: FenceValue, pub raised_at: crate::coord::Version }
}
mod coord {
    pub struct DatabaseId(pub [u8; 16]);
    pub struct Version(pub u64);
}
mod id { pub struct TableRef { pub schema: crate::leaf::Text, pub table: crate::leaf::Text } }
mod model { pub struct TableName { pub schema: crate::leaf::Text, pub name: crate::leaf::Text } }
mod submit {
    use crate::leaf::{Double, Fields, RowKey, Single, Text};
    use crate::row_deadline::Armed;
    pub use crate::evidence::Evidence;

    pub struct Head(());
    pub struct Refusal(());
    pub enum Branch { Primary, Alternative }
    pub struct AddResult { pub mutation_ordinal: u32, pub effective_delta: i64 }
    use crate::{id::TableRef, model::TableName};
    pub struct Key { pub table: TableRef, pub bytes: RowKey }
    pub struct RowDeadlineAddress { pub key: Key, pub role: Text }
    pub enum DeadlineMinimumArm { Absolute, CommitRelative }
    pub struct RowDeadlineEdited {
        pub mutation_ordinal: u32,
        pub address: RowDeadlineAddress,
        pub armed: Option<Armed>,
        pub minimum_arm: Option<DeadlineMinimumArm>,
    }
    pub struct RowDeadlineCancelled { pub mutation_ordinal: u32, pub address: RowDeadlineAddress, pub armed: Armed }
    pub struct BoundGroup { pub table: TableName, pub index: Text, pub scope: Vec<TypedValue> }
    pub enum TypedValue {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(Double),
        Utf8(Text),
        Binary(Vec<u8>),
        Timestamp(i64),
        Id(Vec<u8>),
        Vector(Vec<Single>),
        Point { lon: Double, lat: Double },
        List(Vec<TypedValue>),
        Struct(Fields),
        Decimal { scale: u8, unscaled: i128 },
        Geometry(Vec<u8>),
    }
}

#[path = "../../../rust/crates/typed/src/submit/evidence.rs"]
mod evidence;

#[path = "../../../rust/crates/typed/src/submit/decision/layout.rs"]
mod layout;

fn main() {}
