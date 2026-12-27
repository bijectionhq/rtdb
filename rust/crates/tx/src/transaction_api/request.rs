use std::collections::BTreeMap;

use {
    rtdb_value::{id::{EntityId, TableRef}, logical::LogicalType, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    rtdb_value::error::{Anomaly, Result},
    crate::{errors::DEFINITION_AFTER_ROWS, valid_time::ValidTime},
    rtdb_domain::claim::evidence::Claim,
};

#[path = "request_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_step;

/// A native guarded write as a client states it: guards, then the `then` [`Branch`] when they hold and the `otherwise`
/// [`Branch`] when they do not.
pub struct ClientWrite {
    pub key: rtdb_value::retry_identity::RetryIdentity,
    pub require: Vec<String>,
    pub window: Window,
    pub requires: Vec<Guard>,
    pub guards: Vec<Guard>,
    pub then: Branch,
    pub otherwise: Branch,
    /// The locality value the request anchors its receipt at (SHARD-v1 §3, §11 F8); `None` anchors it at `Home`.
    pub anchor: Option<Anchor>,
    pub client_admission_tag: Option<rtdb_value::admission::ClientAdmissionTag>,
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

/// One branch of a [`ClientWrite`]: its declarations, which apply first (pass E §2), then its row writes, each in the
/// order the client stated them. A branch is built in the client's order through [`Branch::declare`] and
/// [`Branch::write`], so it never holds a declaration of a table the client wrote rows of before declaring it.
#[derive(Default)]
pub struct Branch {
    declarations: Vec<Declare>,
    rows: Vec<RowWrite>,
}

impl Branch {
    /// Appends a declaration, refused [`DEFINITION_AFTER_ROWS`] when this branch already writes rows of its table:
    /// declarations apply before rows, so applying it would reorder the client's branch.
    pub fn declare(&mut self, table: TableRef, change: Declaration) -> Result<()> {
        let written = self.rows.iter().any(|row| {
            let other = row.table();
            request_step::same_table(&table.schema, &table.table, &other.schema, &other.table)
        });
        let (table, change) = request_step::declaration(table, change, written).map_err(|table| {
            Anomaly::from_code(DEFINITION_AFTER_ROWS, format!("Table {table} is declared after rows were written to it"))
        })?;
        request_step::append_declaration(&mut self.declarations, Declare { table, change });
        Ok(())
    }

    /// Appends a row write.
    pub fn write(&mut self, row: RowWrite) { request_step::append_write(&mut self.rows, row); }

    pub fn is_empty(&self) -> bool { request_step::empty(self.declarations.len(), self.rows.len()) }

    /// The branch's declarations, then its row writes.
    pub fn into_parts(self) -> (Vec<Declare>, Vec<RowWrite>) { request_step::parts(self.declarations, self.rows) }
}

pub struct Declare {
    pub table: TableRef,
    pub change: Declaration,
}

pub enum RowWrite {
    Put { table: TableRef, rows: Vec<Row>, if_absent: bool },
    Delete { table: TableRef, ids: Vec<EntityId>, valid: Option<ValidTime> },
    Erase { table: TableRef, ids: Vec<EntityId> },
}

impl RowWrite {
    pub fn table(&self) -> &TableRef {
        match self { Self::Put { table, .. } | Self::Delete { table, .. } | Self::Erase { table, .. } => table }
    }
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
    SideIndex {
        name: String,
        kind: rtdb_schema_vocab::index_declaration::KindId,
        columns: Vec<String>,
        partition_columns: Vec<String>,
        spec: Vec<u8>,
    },
    Ttl(Option<u64>),
    Constraint { name: String, range: Option<CountRange> },
    GroupedConstraint { name: String, rule: GroupedCount },
    Drop,
    Visibility { column: String },
    SingleScopePerTx,
    Erasable,
    History(HistoryAccess),
}

/// A table's declared history readability, as a native request states it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryAccess {
    Current,
    Archive,
}

pub struct GroupedCount {
    pub column: String,
    pub prefix_bytes: Option<u32>,
    pub equals: BTreeMap<String, Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(table: &TableRef) -> RowWrite {
        RowWrite::Put { table: table.clone(), rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: StructFields::default() }], if_absent: false }
    }

    #[test]
    fn a_branch_refuses_a_declaration_after_rows_of_its_table_and_keeps_one_of_another() {
        let events = TableRef::new("public", "events");
        let other = TableRef::new("public", "other");
        let mut branch = Branch::default();
        branch.declare(events.clone(), Declaration::Erasable).unwrap();
        branch.write(put(&events));
        branch.declare(other.clone(), Declaration::Erasable).unwrap();
        assert_eq!(branch.declare(events.clone(), Declaration::Drop).unwrap_err().code, DEFINITION_AFTER_ROWS);
        let (declarations, rows) = branch.into_parts();
        assert_eq!(declarations.iter().map(|declare| declare.table.clone()).collect::<Vec<_>>(), [events.clone(), other]);
        assert!(matches!(&rows[..], [RowWrite::Put { table, .. }] if *table == events));
    }
}

