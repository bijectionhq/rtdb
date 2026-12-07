//! A sharded workload: single-place transactions over declared `PLACE BY` tables and undeclared tables, keyed by the
//! iids and places the lineage keys derive (SHARD-v1 §7), and the serial fold every law compares against.
//!
//! Cross-shard transactions are built later (§6), so every transaction here touches one place, whose owner runs it.
//! An undeclared table's rows are all at `HOME`.

use std::collections::BTreeMap;

use rtdb_value::id::{EntityId, Iid, Place, PlacementClass, TableRef};
use rtdb_value::coord::Version;

use super::rng::Rng;

/// A table of the workload and its immutable placement class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub table: TableRef,
    pub class: PlacementClass,
}

/// The workload's tables: one undeclared, one `PLACE BY (customer)`, and one in the `customer` locality group.
pub fn tables() -> Vec<Table> {
    vec![
        Table { table: TableRef::new("public", "settings"), class: PlacementClass::Home },
        Table { table: TableRef::new("public", "orders"), class: PlacementClass::PlaceBy { column: "customer".into() } },
        Table {
            table: TableRef::new("public", "lines"),
            class: PlacementClass::Group { name: "customer".into(), column: "customer".into() },
        },
    ]
}

/// A row: its iid and the place it lives at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    pub place: Place,
    pub iid: Iid,
}

impl Key {
    /// The row `id` of `table` whose locality value is `locality`, as the lineage keys place and key it.
    pub fn of(table: &Table, locality: i64, id: i64) -> Self {
        let keys = rtdb_keys::memory::lineage_keys();
        let place = keys.place_of(&table.class, &EntityId::Integer(locality));
        let iid = keys.table(&table.table).at(place, &EntityId::Integer(id));
        Self { place, iid }
    }
}

/// One write. `Add` and `Toggle` read the row, so the order of transactions on a row decides the answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Put { key: Key, value: i64 },
    Add { key: Key, delta: i64 },
    Delete { key: Key },
    /// Puts the row at 1 when it is absent and deletes it otherwise, answering 1 or 0: what the runtime runs as a
    /// transaction guarded on the row's absence, with a delete as its `otherwise`.
    Toggle { key: Key },
}

impl Op {
    pub fn key(self) -> Key {
        match self {
            Self::Put { key, .. } | Self::Add { key, .. } | Self::Delete { key } | Self::Toggle { key } => key,
        }
    }
}

/// A client's idempotency key: a retried transaction keeps its id, and its receipt answers the retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TxnId(pub u64);

/// A transaction anchored at one place; every op is on a row of that place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Txn {
    pub id: TxnId,
    pub anchor: Place,
    pub ops: Vec<Op>,
}

/// What a transaction answers: each op's result, `Add` its new value and `Delete` the value it removed.
pub type Results = Vec<Option<i64>>;

/// A committed transaction's receipt, placed at its anchor (SHARD-v1 §7, F8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub anchor: Place,
    pub version: Version,
    pub results: Results,
}

/// Rows and receipts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct State {
    pub rows: BTreeMap<Key, i64>,
    pub receipts: BTreeMap<TxnId, Receipt>,
}

impl State {
    /// The rows and receipts at the places `holds` admits.
    pub fn filtered(&self, holds: impl Fn(Place) -> bool) -> Self {
        Self {
            rows: self.rows.iter().filter(|(key, _)| holds(key.place)).map(|(key, value)| (*key, *value)).collect(),
            receipts: self.receipts.iter().filter(|(_, receipt)| holds(receipt.anchor))
                .map(|(id, receipt)| (*id, receipt.clone())).collect(),
        }
    }

    /// Replaces the rows and receipts at the places `holds` admits with `other`'s there.
    pub fn adopt(&mut self, other: &Self, holds: impl Fn(Place) -> bool) {
        self.rows.retain(|key, _| !holds(key.place));
        self.receipts.retain(|_, receipt| !holds(receipt.anchor));
        let adopted = other.filtered(holds);
        self.rows.extend(adopted.rows);
        self.receipts.extend(adopted.receipts);
    }
}

/// Rows a transaction reads and writes.
pub trait Rows {
    fn get(&self, key: &Key) -> Option<i64>;
    fn set(&mut self, key: Key, value: Option<i64>);
}

impl Rows for BTreeMap<Key, i64> {
    fn get(&self, key: &Key) -> Option<i64> {
        BTreeMap::get(self, key).copied()
    }

    fn set(&mut self, key: Key, value: Option<i64>) {
        match value {
            Some(value) => { self.insert(key, value); }
            None => { self.remove(&key); }
        }
    }
}

/// Speculative writes over committed rows: a shard resolves a batch here, and applies the writes once home acks.
pub struct Overlay<'a> {
    pub base: &'a BTreeMap<Key, i64>,
    pub writes: BTreeMap<Key, Option<i64>>,
}

impl<'a> Overlay<'a> {
    pub fn over(base: &'a BTreeMap<Key, i64>) -> Self {
        Self { base, writes: BTreeMap::new() }
    }
}

impl Rows for Overlay<'_> {
    fn get(&self, key: &Key) -> Option<i64> {
        match self.writes.get(key) {
            Some(written) => *written,
            None => self.base.get(key).copied(),
        }
    }

    fn set(&mut self, key: Key, value: Option<i64>) {
        self.writes.insert(key, value);
    }
}

/// Runs `txn` on `rows` and answers its results.
pub fn execute(txn: &Txn, rows: &mut impl Rows) -> Results {
    txn.ops.iter().map(|op| match *op {
        Op::Put { key, value } => {
            rows.set(key, Some(value));
            None
        }
        Op::Add { key, delta } => {
            let value = rows.get(&key).unwrap_or(0).wrapping_add(delta);
            rows.set(key, Some(value));
            Some(value)
        }
        Op::Delete { key } => {
            let old = rows.get(&key);
            rows.set(key, None);
            old
        }
        Op::Toggle { key } => {
            let present = rows.get(&key).is_some();
            rows.set(key, if present { None } else { Some(1) });
            Some(if present { 0 } else { 1 })
        }
    }).collect()
}

/// The shape of a generated workload.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub transactions: usize,
    /// Locality values per placed table: fewer means hotter places.
    pub localities: i64,
    /// Row ids per place.
    pub rows: i64,
    pub max_ops: usize,
}

impl Default for Shape {
    fn default() -> Self {
        Self { transactions: 160, localities: 24, rows: 4, max_ops: 3 }
    }
}

/// `shape.transactions` transactions drawn from `rng`, each on the rows of one place of one table.
pub fn generate(shape: Shape, rng: &mut Rng) -> Vec<Txn> {
    let tables = tables();
    (0..shape.transactions as u64).map(|index| {
        let table = &tables[rng.index(tables.len())];
        let locality = rng.below(shape.localities.max(1) as u64) as i64;
        let ops = (0..1 + rng.index(shape.max_ops.max(1))).map(|_| {
            let key = Key::of(table, locality, rng.below(shape.rows.max(1) as u64) as i64);
            match rng.below(6) {
                0 => Op::Put { key, value: rng.below(1_000) as i64 },
                1 => Op::Delete { key },
                _ => Op::Add { key, delta: 1 + rng.below(9) as i64 },
            }
        }).collect::<Vec<_>>();
        let anchor = ops[0].key().place;
        Txn { id: TxnId(index), anchor, ops }
    }).collect()
}

/// `shape.transactions` transactions of one `Toggle` each, on a row of one place of one table, drawn from `rng`: the
/// workload the runtime recorder runs, since one guarded transaction toggles one row (`shape.max_ops` is not read).
pub fn generate_toggles(shape: Shape, rng: &mut Rng) -> Vec<Txn> {
    let tables = tables();
    (0..shape.transactions as u64).map(|index| {
        let table = &tables[rng.index(tables.len())];
        let locality = rng.below(shape.localities.max(1) as u64) as i64;
        let key = Key::of(table, locality, rng.below(shape.rows.max(1) as u64) as i64);
        Txn { id: TxnId(index), anchor: key.place, ops: vec![Op::Toggle { key }] }
    }).collect()
}
