//! A payload-free row lookup by row id on a head (SHARD-v2 R44).
//!
//! An inherited family mask ends rows the owner holds. The kept totals those rows count are settled from the identity of each
//! counted event and its expiry evidence, which only the owner's head holds and which the mask makes unreachable. This reads
//! that evidence off the head **before** the mask applies, and returns no content: the row's version and ordinal, its cell and
//! place, its admitted deadline and the kept-total sections counting it, with the payload-free group of each grouped one. The
//! row's cells are read inside the lookup to find its place, deadline and groups and never leave it.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::Slot;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_history::row_deadline::{armings::FoldedRow, ended_slot::Slice, removal, restored_wake::{Told, told_of}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{ error::{FaultKind, Kind, Result}, id::{EntityId, Iid, TableRef}, logical::TimeUnit, timestamp::Timestamp, value::Value,
};
use rtdb_value::{cell::Cell, coord::TimedCut as Cut, time::EventOp};

use crate::{history::{MaskedGroup, MaskedRow}, persisted::{ReadKey, read_with_limit}};

use super::HeadState;

/// The typed decoding of a stored row version into a grouped kept total's payload-free group (SHARD-v2 R44): what the row
/// contributes to `projection`'s ordered place, group and sums, read only from the fields its table's birth declaration
/// leaves uncovered. A staged projection can read the columns that its stage `added`. A count-only projection answers `None`.
/// The stored typed row encoding lives above this crate, so the caller that captures the evidence supplies it.
pub trait StoredKeptGroups: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn group(
        &self, defined: &rtdb_typed::model::Defined, projection: &rtdb_index::projection::Projection,
        added: &[rtdb_typed::model::ColumnDef], key: &[u8],
        valid: rtdb_value::time::Interval, version: rtdb_index::projection::VersionId,
        cells: &rtdb_value::ordered::StructFields<Value>,
    ) -> Result<Option<rtdb_index::kept_total::KeptGroup>>;
}

/// What a head still tells of a row that an inherited mask ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowEvidence {
    /// The head shows no such row, or no total of its table can count it.
    Uncounted,
    /// A total can count the row, but the erase job has already emptied its image, so nothing tells which count it had.
    Gone,
    Held(RowLookup),
}

/// The evidence of the rows that inherited masks end.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaskedEvidence {
    pub rows: Vec<MaskedRow>,
    /// The rows whose image is gone ([`RowEvidence::Gone`]).
    pub gone: u64,
    /// The rows that were not looked up, because the evidence before them filled the room.
    pub unread: u64,
}

/// What a head holds of one row, without its content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowLookup {
    /// The visible version: its system time, transaction version and event ordinal.
    pub version: (i64, u64, u64),
    /// The row's cell.
    pub cell: Cell,
    /// The row's logical place.
    pub place: Vec<u8>,
    /// The row's admitted expiry deadline in microseconds, `None` where its table does not expire or the row has none.
    pub deadline: Option<i64>,
    /// The total sections that keep the row's count after the erase, by projection identity.
    pub projections: Vec<[u8; 32]>,
    /// The payload-free group of each grouped projection among `projections`.
    pub groups: Vec<MaskedGroup>,
}

impl HeadState {
    /// The valid time of each version of one row of `table`, the oldest commit first, with the time from which an erase takes it:
    /// what [`rtdb_history::row_deadline::ended_slot::has_ended`] asks about at `cut`. `events` are the versions of the row at
    /// or below `cut`, in any order, as they are stored or as the masks leave them. A version that an erase of the whole row or
    /// a drop of its table took is left out, since each of them is a removal of its own.
    pub fn row_slices(&self, table: &TableRef, events: &[StoredEvent], cut: Cut) -> Vec<Slice> {
        let masks = self.snapshot().lineage_erasures().table(table);
        let shown_from = self.meta.shown_from(table, cut.basis.version());
        let mut events: Vec<&StoredEvent> = events.iter().collect();
        events.sort_by_key(|event| event.header().precedence());
        let mut slices = Vec::with_capacity(events.len());
        for event in events {
            let header = event.header();
            if header.op == EventOp::Erase {
                slices.clear();
                continue;
            }
            let (at, ordinal) = (header.version().transaction_version().0, header.version().ordinal());
            if at < shown_from || masks.is_some_and(|masks| masks.slot(event.iid, event.system_from, at, ordinal) == Some(Slot::Erased)) {
                continue;
            }
            let taken = match header.op {
                EventOp::Delete | EventOp::Erase => None,
                EventOp::Put | EventOp::Redacted => masks.and_then(|masks| masks.tombstoned_at(event.iid, event.system_from, at, ordinal))
                    .map(|(time, _)| time.0).or_else(|| (header.op == EventOp::Redacted).then_some(i64::MIN)),
            };
            slices.push(Slice {
                from: event.valid_time.lower().0, until: event.valid_time.upper().0, written: event.system_from.0, taken,
            });
        }
        slices
    }

    /// The row of an application's deadline as the folded deadline table names it, if an erase names a version of it. Of any
    /// other row, no version is erased, so none of its deadlines has ended by the clock.
    pub fn erased_deadline_row(&self, row: &rtdb_history::row_deadline::RowAddress) -> Result<Option<FoldedRow>> {
        let Some(masks) = self.snapshot().lineage_erasures().table(&row.table) else { return Ok(None) };
        let (_, iid) = self.deadline_row_ids(row)?;
        Ok(masks.names_version_of(iid).then(|| FoldedRow { table: row.table.clone(), iid }))
    }

    /// Whether `masks`, one of which names a version of `row`, leave the row without a version, so that a deadline of it would
    /// be all that still names its key ([`removal::names_row`]). The census says it only for the version that the row shows
    /// now; another can lie before or after this instant of valid time. A row of which no erase names a version costs no read.
    ///
    /// Where the erase destroyed the key of the page before this history followed its successor, nothing tells, and the
    /// answer is no.
    pub async fn deadline_row_gone_under(
        &self, storage: &Arc<BufferPool>, row: &rtdb_history::row_deadline::RowAddress,
        masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<bool> {
        let Some(masks) = masks.table(&row.table) else { return Ok(false) };
        let (_, iid) = self.deadline_row_ids(row)?;
        if !masks.names_version_of(iid) { return Ok(false); }
        let open = self.without_masks();
        let keys: BTreeSet<ReadKey> = [ReadKey::Point { table: row.table.clone(), iid }].into();
        let rows = match read_with_limit(&open, storage, &keys, open.cut(), 64 << 20).await {
            Err(error) if error.is(&Kind::Fault(FaultKind::KeyLost)) => return Ok(false),
            read => read?,
        };
        let shown_from = self.meta.shown_from(&row.table, self.cut().basis.version());
        let mut events: Vec<&StoredEvent> = rows.point(&row.table, iid)?.iter().collect();
        events.sort_by_key(|event| event.header().precedence());
        let mut taken = Vec::new();
        for event in events {
            let header = event.header();
            let (at, ordinal) = (header.version().transaction_version().0, header.version().ordinal());
            match header.op {
                EventOp::Erase => taken.clear(),
                EventOp::Put if at >= shown_from => taken.push(masks.slot(event.iid, event.system_from, at, ordinal).is_some()),
                EventOp::Put | EventOp::Delete | EventOp::Redacted => {}
            }
        }
        Ok(!removal::names_row(&taken))
    }

    /// The row `iid` of `table`, which an erase at `erased_at` ends. The read is made under no lineage mask, so a row a mask will
    /// end is still found, and returns no content: `groups` derives each grouped projection's payload-free group from the
    /// fields the table leaves uncovered. A row alive at the erase stays in the totals that keep erased rows, and one that had
    /// expired by then in the totals that fold expired rows, as at the database that issued the erase.
    pub async fn row_lookup(
        &self, storage: &Arc<BufferPool>, table: &TableRef, iid: Iid, erased_at: Timestamp, groups: &dyn StoredKeptGroups,
    ) -> Result<RowEvidence> {
        use rtdb_index::{kept_total::{AdmittedKeptTotal, ErasedColumns}, projection::VersionId};
        use rtdb_typed::{index_projection::{counts_ended, folds_expired, maintained_keys}, model::{EXPIRES, TableName}};

        use crate::typed_definition::{decode_definition, definition_id, definitions};

        let registry = definitions();
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(RowEvidence::Uncounted) };
        if !self.snapshot().contains_table(&registry) || !self.snapshot().contains_table(table) {
            return Ok(RowEvidence::Uncounted);
        }
        let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
        let Some(version) = self.meta.census_fold().visible_version(table_id, iid) else { return Ok(RowEvidence::Uncounted) };
        let definition_iid = self.snapshot().row_iid(&registry, &EntityId::Binary(definition_id(&name)), None)?;
        let open = self.without_masks();
        let keys: BTreeSet<ReadKey> = [
            ReadKey::Point { table: registry.clone(), iid: definition_iid },
            ReadKey::Point { table: table.clone(), iid },
        ].into();
        let rows = match read_with_limit(&open, storage, &keys, open.cut(), 64 << 20).await {
            // The erase destroyed the key of the page before this history followed its successor. The mask does not wait for it.
            Err(error) if error.is(&Kind::Fault(FaultKind::KeyLost)) =>
                return Ok(if self.counts_ended_rows(storage, table).await? { RowEvidence::Gone } else { RowEvidence::Uncounted }),
            read => read?,
        };

        let invalid = || rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, "A typed row or its definition does not decode");
        let Some(StoredOperation::Put(definition)) = rows.point(&registry, definition_iid)?.iter()
            .max_by_key(|event| event.header().precedence()).map(|event| &event.operation)
            else { return Ok(RowEvidence::Uncounted) };
        let defined = decode_definition(definition)?;
        if defined.def.table != name { return Err(invalid()); }
        let (from, version, ordinal) = version;
        let Some((cells, valid)) = rows.point(table, iid)?.iter()
            .filter(|event| event.system_from == from && event.header().version().transaction_version().0 == version
                && event.header().ordinal() == ordinal)
            .find_map(|event| match &event.operation { StoredOperation::Put(cells) => Some((cells, event.valid_time)), _ => None })
        else {
            return Ok(if self.keeps_ended_counts(&defined) { RowEvidence::Gone } else { RowEvidence::Uncounted });
        };
        let Some(Value::Binary(key) | Value::FixedSizeBinary(key)) = cells.get("_id") else { return Ok(RowEvidence::Gone) };
        let Some((place, _)) = rtdb_value::place::split_key(key) else { return Ok(RowEvidence::Gone) };
        let deadline = if defined.def.expires {
            match cells.get(EXPIRES) {
                Some(Value::Timestamp { value, unit, .. }) => Some(unit.rescale_ticks(*value, TimeUnit::Microsecond).map_err(|_| invalid())?),
                Some(_) => return Err(invalid()),
                None => None,
            }
        } else {
            None
        };
        // SHARD-v2 R44: every such total that the table's birth declaration admits, grouped and staged ones included.
        let kept: Vec<_> = maintained_keys(&defined, 0, self.cut().system_time.0).filter(|(_, projection, ..)| {
            counts_ended(projection, deadline, erased_at.0)
                && AdmittedKeptTotal::admit(projection, ErasedColumns::Except(&defined.uncovered_fields)).is_ok()
        }).collect();
        let projections: Vec<[u8; 32]> = kept.iter().map(|(.., key)| key.identity).collect();
        let stored = VersionId { iid: iid.0, system_from: from.0, version, ordinal };
        let mut grouped = Vec::new();
        for (_, projection, added, section) in &kept {
            if let Some(group) = groups.group(&defined, projection, added, key, valid, stored, cells)? {
                grouped.push(MaskedGroup { projection: section.identity, expiry_folded: folds_expired(projection), group });
            }
        }
        let cell = if self.snapshot().placement(table).is_home() { Cell::Home } else { Cell::At(iid.cell()) };
        Ok(RowEvidence::Held(RowLookup {
            version: (from.0, version, ordinal), cell, place: place.to_vec(), deadline, projections, groups: grouped,
        }))
    }

    /// Whether a total of `table` keeps the count of a row that an erase or its expiry ended.
    pub async fn counts_ended_rows(&self, storage: &Arc<BufferPool>, table: &TableRef) -> Result<bool> {
        use crate::typed_definition::{decode_definition, definition_id, definitions};

        let registry = definitions();
        let Some(name) = rtdb_typed::model::TableName::new(&table.schema, &table.table) else { return Ok(false) };
        if !self.snapshot().contains_table(&registry) { return Ok(false); }
        let iid = self.snapshot().row_iid(&registry, &EntityId::Binary(definition_id(&name)), None)?;
        let keys: BTreeSet<ReadKey> = [ReadKey::Point { table: registry.clone(), iid }].into();
        let rows = read_with_limit(self, storage, &keys, self.cut(), 64 << 20).await?;
        let Some(StoredOperation::Put(definition)) = rows.point(&registry, iid)?.iter()
            .max_by_key(|event| event.header().precedence()).map(|event| &event.operation)
            else { return Ok(false) };
        Ok(self.keeps_ended_counts(&decode_definition(definition)?))
    }

    fn keeps_ended_counts(&self, defined: &rtdb_typed::model::Defined) -> bool {
        use rtdb_typed::index_projection::{folds_expired, keeps_on_erase, maintained_keys};

        maintained_keys(defined, 0, self.cut().system_time.0)
            .any(|(_, projection, ..)| keeps_on_erase(&projection) || folds_expired(&projection))
    }

    /// The evidence of the rows the inherited `masks` end on this head, captured before they apply: for each row a mask erases
    /// whose visible version the census counts, its [`MaskedRow`] where a total keeps its count. No content. A row that this
    /// database changed or deleted itself is none of them, and neither is one that an earlier mask took out of the census.
    /// No further row is looked up once the evidence takes `room` bytes.
    pub async fn capture_masked_rows(
        &self, storage: &Arc<BufferPool>, masks: &rtdb_fold_core::erasure::LineageErasures, groups: &dyn StoredKeptGroups,
        room: u64,
    ) -> Result<MaskedEvidence> {
        let masks = self.meta.source_erasures(masks);
        let mut captured = MaskedEvidence::default();
        let mut spent = 0u64;
        for entry in self.snapshot().table_catalog().entries() {
            let table = &entry.table;
            if !masks.inherits_erase_of(table) { continue; }
            let (Some(erased), Some(definition)) = (masks.table(table), self.meta.table(table)) else { continue };
            let table_id = crate::census::table_id(self.snapshot().lineage_keys(), table);
            let subjects: BTreeSet<_> = erased.marks().map(|(iid, _)| iid)
                .chain(erased.exact().map(|(iid, _, _)| iid)).collect();
            for iid in subjects {
                let Some((from, version, ordinal)) = self.meta.census_fold().visible_version(table_id, iid) else { continue };
                if !erased.erases(iid, from, version, ordinal) { continue; }
                let named = erased.tombstoned_at(iid, from, version, ordinal).map(|(time, _)| time);
                let Some(erased_at) = named.or_else(|| erased.t_e(iid)) else { continue };
                if spent >= room {
                    captured.unread += 1;
                    continue;
                }
                let row = match self.row_lookup(storage, table, iid, erased_at, groups).await? {
                    RowEvidence::Uncounted => continue,
                    RowEvidence::Gone => {
                        captured.gone += 1;
                        continue;
                    }
                    RowEvidence::Held(row) if row.projections.is_empty() => continue,
                    RowEvidence::Held(row) => row,
                };
                spent = spent.saturating_add(evidence_bytes(table, &row));
                captured.rows.push(MaskedRow {
                    table: table.clone(), generation: definition.generation, place: row.place, cell: row.cell, row: iid.0,
                    version: row.version, deadline: row.deadline, projections: row.projections, groups: row.groups,
                });
            }
        }
        Ok(captured)
    }

    /// The rows of `tables` that the inherited `masks` take a version from, read before the masks apply. A reaction that
    /// consumed such a version can keep a copy of it, also where the row has changed since, so the visible version decides
    /// nothing here. A subject that this history never held names no row.
    pub async fn rows_under_masks(
        &self, storage: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        masks: &rtdb_fold_core::erasure::LineageErasures, tables: &BTreeSet<TableRef>,
    ) -> Result<Vec<ErasedRow>> {
        let masks = self.meta.source_erasures(masks);
        let mut rows = Vec::new();
        for table in tables {
            if !masks.inherits_erase_of(table) || !self.snapshot().contains_table(table) { continue; }
            let Some(erased) = masks.table(table) else { continue };
            let subjects: BTreeSet<_> = erased.marks().map(|(iid, _)| iid).chain(erased.exact().map(|(iid, _, _)| iid)).collect();
            let keys = crate::persisted::unmasked_row_keys(self, storage, memory, table, &subjects).await?;
            rows.extend(keys.into_iter().map(|key| ErasedRow { table: table.clone(), key }));
        }
        Ok(rows)
    }

    /// What the masks of this head take from the rows of `tables` at `cut` ([`told_of`]). A restore to `cut` wakes the
    /// reactions of the rows that are named, as each erase above it did in the history that the restore undoes.
    pub async fn rows_consumed_at(
        &self, storage: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        tables: &BTreeSet<TableRef>, cut: rtdb_value::coord::TimedCut,
    ) -> Result<ConsumedRows> {
        let (masks, _left) = self.snapshot().whole_masks(Some(tables), memory).await?;
        let mut consumed = ConsumedRows::default();
        for table in tables {
            if !self.snapshot().contains_table(table) { continue; }
            let Some(erased) = masks.table(table) else { continue };
            let subjects: BTreeSet<_> = erased.affected_rows().collect();
            let keys = crate::persisted::consumed_row_keys(self, storage, memory, table, &subjects, cut).await?;
            for (iid, row) in keys {
                match told_of(row.consumed, row.key.is_some(), erased.erased_since(iid, cut.basis.position())) {
                    Told::Place => consumed.rows.extend(row.key.map(|key| ErasedRow { table: table.clone(), key })),
                    Told::Enrollments => { consumed.unnamed.insert(table.clone()); }
                    Told::Nobody => {}
                }
            }
        }
        Ok(consumed)
    }
}

/// About how many bytes the record of a mask takes for the evidence of one row.
fn evidence_bytes(table: &TableRef, row: &RowLookup) -> u64 {
    let groups: usize = row.groups.iter().map(|group| 48 + group.group.key().len() + 18 * group.group.sums().len()).sum();
    (96 + table.schema.len() + table.table.len() + row.place.len() + 34 * row.projections.len() + groups) as u64
}

/// What the erases took from the rows that the reactions had consumed at a cut.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConsumedRows {
    pub rows: Vec<ErasedRow>,
    /// The tables that lost a row whose place nothing names any more. How many rows, and which, is told to nobody.
    pub unnamed: BTreeSet<TableRef>,
}

/// The address of one row an erase ends at its owner without a row effect naming it (SHARD-v2 R73): its table and typed storage
/// key, which locate the reaction interests whose selection holds it. No content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ErasedRow {
    pub table: TableRef,
    pub key: Vec<u8>,
}
