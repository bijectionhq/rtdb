#![feature(proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

extern crate self as rtdb_schema;

extern crate self as rtdb_client_api;
extern crate self as rtdb_value;

use std::collections::{BTreeMap, BTreeSet};
use vstd::prelude::*;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;

use vstd::laws_cmp::{obeys_cmp, obeys_cmp_deep_eq};
use byte_order_keys::byte_strings_are_ordered;

verus! {
proof fn places_are_ordered()
    ensures obeys_cmp::<Vec<u8>>(), obeys_cmp_deep_eq::<Vec<u8>>(),
{
    byte_strings_are_ordered();
    assert forall|name: Vec<u8>| #[trigger] name.deep_view() == name@ by {
        assert(name.deep_view() =~= name@);
    }
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_deep_eq);
}
}

// Opaque payloads are passed through unchanged. Only fields used by the
// builders are projected, with a separate token for the rest of a schema.
pub type Mark = &'static str;
pub struct Batch(pub Vec<u8>);
pub struct Stage(pub Vec<u8>);
pub enum Database { Parent, Fork }
pub struct Check { pub operation: Operation, pub expected: Expected }
pub enum Operation {
    Read { database: Database, at: Option<Mark>, query: query::Query },
    Submit(Batch),
}
pub enum Expected {
    Applied { mark: Mark, adds: Vec<i64> },
    Read(ReadAnswer),
    Described { def: model::TableDef, added: BTreeMap<String, Mark>, stage: Option<Stage> },
    Other(Vec<u8>),
}
pub enum ReadAnswer { Total { count: u64, sums: Vec<i128> }, Other(Vec<u8>) }
pub mod timestamp {
    #[derive(Clone, Copy)]
    pub struct Timestamp(pub i64);
}
pub mod lifecycle { pub struct StageLease { pub owner: Vec<u8>, pub expires_at_micros: i64 } }
pub mod total {
    use super::timestamp::Timestamp;
    use vstd::prelude::*;
    #[derive(Clone, Copy)]
    pub enum Overflow { Refuse, Clamp }
    verus! {
        impl Default for Overflow {
            fn default() -> (out: Self)
                ensures out is Refuse
            { Self::Refuse }
        }
    }
    pub struct TotalFrame {
        pub live_at: Timestamp,
        pub moving_valid_time: bool,
    }
}
pub mod model {
    pub struct PrimaryKey { pub prefix: Vec<u8>, pub suffix: Vec<u8> }
    use super::*;
    #[derive(Clone, Copy)]
    pub enum OnExpire { Drop, Fold }
    pub struct ColumnType(pub Vec<u8>);
    pub enum Value { Geometry(Vec<u8>), Other(Vec<u8>) }
    pub struct ColumnDef {
        pub name: String, pub ty: ColumnType, pub nullable: bool, pub backfill: Option<Value>,
    }
    #[derive(Clone, Copy)]
    pub enum Analyzer { Simple, Other }
    verus! {
        impl Analyzer {
            pub open spec fn is_simple(self) -> bool { self == Analyzer::Simple }
        }
        impl Default for Analyzer {
            fn default() -> (out: Self)
                ensures out.is_simple()
            { Self::Simple }
        }
    }
    #[derive(Clone)]
    pub struct IndexDef { pub name: String, pub kind: IndexKind }
    #[derive(Clone)]
    pub enum IndexKind {
        Text { column: String, analyzer: Analyzer, filter_fields: Vec<String> },
        Total { group_by: Vec<String>, sums: Vec<String>, keeps_erased: bool,
            overflow: total::Overflow, on_expire: OnExpire, bound: Option<Vec<u8>> },
        Other(Vec<u8>),
    }
    #[derive(Clone)]
    pub struct TableDef { pub table: Vec<u8>, pub indexes: Vec<IndexDef>, pub rest: Vec<u8> }
}
pub mod submit {
    use super::*;
    pub struct AtomicAdd {
        pub table: Vec<u8>, pub key: model::PrimaryKey, pub column: String,
        pub delta: i64, pub min: Option<i64>, pub max: Option<i64>,
    }
    pub enum Mutation {
        Define(model::TableDef),
        PrepareIndex { def: model::TableDef, lease: lifecycle::StageLease },
    }
}
pub mod filter {
    use super::*;
    pub enum ValidSelect { All, At(i64), Other(Vec<u8>) }
    pub struct Predicate {
        pub table: Vec<u8>, pub partition_in: BTreeSet<Vec<u8>>, pub partition_prefixes: BTreeSet<Vec<u8>>,
        pub valid: ValidSelect, pub filter: Option<Vec<u8>>,
    }
}
pub mod query {
    use super::*;
    pub enum Projection { All, Other(Vec<u8>) }
    pub enum Shape {
        Rows { project: Projection, order: Vec<Vec<u8>>, limit: u32, after: Option<Vec<u8>> },
        Text { index: String, query: String, project: Projection, limit: u32, after: Option<Vec<u8>> },
        Total { index: String, group: Vec<Vec<u8>>, frame: Option<total::TotalFrame> },
        Other(Vec<u8>),
    }
    pub struct Staged(pub Vec<u8>);
    verus! {
        impl Staged {
            pub open spec fn is_empty(self) -> bool { self.0@.len() == 0 }
        }
        impl Default for Staged {
            fn default() -> (out: Self)
                ensures out.is_empty()
            { Self(Vec::new()) }
        }
    }
    pub struct Query {
        pub predicate: filter::Predicate, pub shape: Shape, pub staged: Staged,
        pub section_after: Option<Vec<u8>>,
    }
}

#[path = "../../../rust/crates/conformance/src/vectors/builders.rs"]
mod builders;

fn main() {}
