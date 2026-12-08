use std::collections::BTreeMap;

use {
    rtdb_value::{id::{EntityId, TableRef}, logical::LogicalType, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    crate::transact::ValidTime,
    rtdb_keys::claims::Claim,
};

pub struct Transact {
    pub key: Vec<u8>,
    pub require: Vec<String>,
    pub window: Window,
    pub requires: Vec<Guard>,
    pub guards: Vec<Guard>,
    pub ops: Vec<Op>,
    pub otherwise: Vec<Op>,
    /// The locality value the request anchors its receipt at (SHARD-v1 §3, §11 F8); `None` anchors it at `Home`.
    pub anchor: Option<Anchor>,
}

/// A request's anchor as a client names it: a locality value, under the locality group that places it, or the empty
/// group of an ungrouped `PLACE BY`. A client cannot derive a place, which is keyed by the lineage's `K_place`, so the
/// database's writer turns the anchor into its place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anchor {
    pub group: String,
    pub locality: EntityId,
}

impl Anchor {
    /// The place this anchor names in a lineage keyed by `keys`: the place every row placed under its group with its
    /// locality value takes.
    pub fn place(&self, keys: &rtdb_keys::lineage::LineageKeys) -> rtdb_value::id::Place {
        rtdb_value::id::Place::At(keys.place(&self.group, &self.locality))
    }
}

#[derive(Default)]
pub struct Window {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
    pub not_after: Option<Timestamp>,
}

pub enum Guard {
    Unchanged(Claim),
    Version { table: TableRef, id: EntityId, valid_at: Option<Timestamp>, expect: Version },
    CountAtMost { range: CountRange, when: When },
}

pub enum Version { Absent, Present, Written(Basis) }

pub enum When { Before, After }

pub struct CountRange {
    pub table: TableRef,
    pub index: String,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

pub enum Op {
    Put { table: TableRef, rows: Vec<Row>, if_absent: bool },
    Delete { table: TableRef, ids: Vec<EntityId>, valid: Option<ValidTime> },
    Erase { table: TableRef, ids: Vec<EntityId> },
    Declare { table: TableRef, change: Declaration },
}

#[derive(Debug)]
pub struct Row {
    pub id: EntityId,
    pub valid: Option<ValidTime>,
    pub cells: StructFields<Cell>,
}

#[derive(Debug)]
pub enum Cell { Value(Value), TxTime, TxBasis }

pub enum Declaration {
    Schema(StructFields<LogicalType>),
    Index { name: String, column: String, additional_columns: Vec<String> },
    RankedIndex { name: String, columns: Vec<String>, kind: RankedIndexKind },
    Ttl(Option<u64>),
    Constraint { name: String, range: Option<CountRange> },
    GroupedConstraint { name: String, rule: GroupedCount },
    Drop,
    Visibility { column: String },
    SingleLabelPerTx,
    Erasable,
    History(HistoryAccess),
}

/// A table's declared history readability, as a native request states it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryAccess {
    Current,
    Archive,
}

pub enum RankedIndexKind {
    Search { analyzer: String, history: bool },
    Spatial,
    Ivf { dimensions: u32, recall_bits: u64 },
}

pub struct GroupedCount {
    pub column: String,
    pub prefix_bytes: Option<u32>,
    pub equals: BTreeMap<String, Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}
