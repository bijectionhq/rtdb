//! A record checked against the head it follows, which is the only record a transaction state applies.
//!
//! The head is one value. Its cut, its census floor, counters, definitions and placements cannot come from two
//! different prefixes. Each frame of a group is checked against the head that the frame before it left, as one frame alone is.
//!
//! A decision passes the same check at the head it is made over, and again where it moves to another position. A record that
//! only the check after its append refuses is in the log, and no holder of the log can open it again. So the check before the
//! append is the strict one, and only [`Appendable`] makes it: a [`super::PreparedAppend`] cannot be made without one.
//! [`Checked`] is for a record that the log holds, and it is the only thing a state applies. What only a newer build finds in
//! such a record is an incident and no refusal.
//!
//! What stays with the caller: that `before` is the head of the state that applies the record, and that the metadata handed to
//! [`Checked::left`] is what folding the record gives. The cuts of both are compared again when the state installs the
//! records ([`super::held`]).

#[path = "checked_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checked_step;
use checked_step as step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::history::DbHead;
use rtdb_bounds::client_write::posts_units;
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::{Cut as Basis, DatabaseId};
use rtdb_value::error::{Anomaly, FaultKind, Kind, Result};

use super::{HeadState, Outcome, ResolvedTransact, adapter_resolve::{AuthorSubmission, Piece}, held::Records, record_shape};
use crate::{errors::{EVIDENCE_NOT_READ, invalid_record}, record_effect::Effect};
use rtdb_tx_contract::errors::{STORED_CONTRADICTION, UNRECORDABLE_DECISION};

/// The proof that the record of a decision was checked before its append, over the head it follows.
pub(super) struct Appendable {
    records: Records,
}

impl Appendable {
    pub(super) fn after(before: &HeadState, tx: &ResolvedTransact) -> Result<Self> {
        Self::after_with_author(before, tx, None)
    }

    pub(super) fn after_with_author(
        before: &HeadState, tx: &ResolvedTransact, author: Option<&AuthorSubmission<'_>>,
    ) -> Result<Self> {
        let refused = |cause| unrecordable(before, cause);
        units_are_posted(&tx.effects).map_err(refused)?;
        check_with_author(before, tx.receipt.basis.position(), tx, None, author)
            .map(|records| Self { records })
            .map_err(refused)
    }
}

/// What the caller hears where the record of a decision over `before` cannot be made or appended. The judge and the check
/// disagree, so it is a fault of this build and an incident. Nothing was written, and the decision had found no receipt of the
/// key. An error that is no fault keeps its meaning, such as a limit or a read that is still to come.
pub(super) fn unrecordable(before: &HeadState, cause: Anomaly) -> Anomaly {
    let internal = cause.is(&Kind::Fault(FaultKind::Internal));
    let code = cause.code.name;
    if let Some(original) = step::preserved_cause(internal, cause) { return original; }
    let basis = before.cut().basis;
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(basis.database_id()), after = basis.position(),
        code = UNRECORDABLE_DECISION.name, cause = code,
        "The check before the append refuses the record of a decision that this writer made. Nothing was written");
    Anomaly::from_code(UNRECORDABLE_DECISION, step::writer_message())
}

/// What the caller hears where the stored rows of `table` contradict each other after `basis`. Nothing was written, and only this
/// decision fails: the database stays open, and a request that does not read those rows is decided as before.
pub(super) fn stored_contradiction(basis: Basis, table: &TableName) -> Anomaly {
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(basis.database_id()), after = basis.position(),
        code = STORED_CONTRADICTION.name, table = %table,
        "The stored rows of a table contradict each other. The decision that read them wrote nothing");
    Anomaly::from_code(STORED_CONTRADICTION, step::contradiction_message(&table.to_string()))
}

/// What the caller hears where the writer did not read a piece of `table` that its decision needs. Nothing was written. The
/// caller is told the table only if its request names it, because no right to see another one was checked.
pub(super) fn evidence_not_read(basis: Basis, piece: Piece, table: &TableName, named: &BTreeSet<TableName>) -> Anomaly {
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(basis.database_id()), after = basis.position(),
        code = EVIDENCE_NOT_READ.name, table = %table, piece = %piece,
        "A decision lacks a read that it needs. It wrote nothing");
    let visible = step::visible_table(named.contains(table), table);
    let name = visible.map(ToString::to_string);
    let message = step::evidence_message(&piece.to_string(), name.as_deref());
    let refused = Anomaly::from_code(EVIDENCE_NOT_READ, message).with_missing_evidence(piece);
    match visible {
        Some(table) => refused.with_table(table),
        None => refused,
    }
}

/// Refuses a row or a delete with a unit in a table that posts none. An erase by unit names the rows that it finds in the unit
/// index, so it would hide such a row and tell no reader. A record of an earlier build can hold one, and it still replays. The
/// units of a receipt are what the receipt depends on, and no index has them. In every table the cell has to list its units, since a
/// reader refuses a stored cell of another form.
fn units_are_posted(effects: &[Effect]) -> Result<()> {
    if effects.iter().all(is_posted) { Ok(()) } else { Err(invalid_record()) }
}

fn is_posted(effect: &Effect) -> bool {
    use crate::erased_units::posting;
    match effect {
        Effect::Put { table, cells, .. } => posting::put_units(
            rtdb_storage_encoding::key_id::attached(cells.get(rtdb_schema::model::UNITS), |_| ()).map(|listed| listed.len()),
            rtdb_fold_core::temporal::time_map::is_receipts_table(table), posts_units(table),
        ),
        Effect::Delete { table, units, .. } | Effect::DeletePlaced { table, units, .. } =>
            posting::delete_units(units.len(), posts_units(table)),
        _ => true,
    }
}

/// Whether the batch committed before its census moment. A grant starts at that moment, so no writer makes one, and
/// [`crate::model::RecordOrder`] compares the moments of two records and not the two times of one.
pub(super) fn is_early(tx: &ResolvedTransact) -> bool { step::early(tx.receipt.system_time.0, tx.census_moment.0) }

/// One record that the log holds and that passed every check a holder without its read set can make, over one head.
pub(super) struct Checked<'a> {
    tx: &'a ResolvedTransact,
    records: Records,
}

impl<'a> Checked<'a> {
    /// The record that the log holds at `position`, right after `before`.
    pub(super) fn after(before: &HeadState, position: u64, tx: &'a ResolvedTransact, reports: &crate::unexplained::Reports) -> Result<Self> {
        let records = check(before, position, tx, Some(reports))?;
        if is_early(tx) {
            reports.report_early(
                tx.receipt.basis.database_id(), position, tx.receipt.system_time, tx.census_moment,
            );
        }
        Ok(Self { tx, records })
    }

    /// Reuses an `Appendable` proof already checked under the strictly stronger
    /// `Occasion::BeforeAppend` rules over the exact same `before` cut and `position`.
    pub(super) fn from_appendable(
        before: &HeadState, position: u64, tx: &'a ResolvedTransact, appendable: &Appendable,
        reports: &crate::unexplained::Reports,
    ) -> Option<Self> {
        if !step::proof_stands(before.cut() == appendable.records.from_cut(), tx.receipt.basis.position(), position) {
            return None;
        }
        if is_early(tx) {
            reports.report_early(
                tx.receipt.basis.database_id(), position, tx.receipt.system_time, tx.census_moment,
            );
        }
        Some(Self { tx, records: appendable.records.copy_span() })
    }

    pub(super) fn tx(&self) -> &'a ResolvedTransact { self.tx }

    pub(super) fn into_records(self) -> Records { self.records }

    /// The head the next record of a group is checked against: `before` under the metadata this record leaves, with the
    /// placements it declares. It keeps the rows of `before`, which no check reads, so no state may install it.
    pub(super) fn left(&self, before: &HeadState, meta: &Arc<DbHead>) -> Result<HeadState> {
        let placements = self.tx.declared_placements();
        let snapshot = before.snapshot().with_declared_placements(&placements)?;
        Ok(HeadState::new(snapshot, Arc::clone(before.catalog()), Arc::clone(meta)))
    }
}

/// The checks a record must pass at `position`, right after `before`. A follower holds no read set, so a check that
/// needs prior rows or receipts is the leader's, made when it resolved.
fn check(before: &HeadState, position: u64, tx: &ResolvedTransact, reports: Option<&crate::unexplained::Reports>) -> Result<Records> {
    check_with_author(before, position, tx, reports, None)
}

fn check_with_author(
    before: &HeadState, position: u64, tx: &ResolvedTransact, reports: Option<&crate::unexplained::Reports>,
    author: Option<&AuthorSubmission<'_>>,
) -> Result<Records> {
    tx.check_owner_sections()?;
    let receipt = &tx.receipt;
    check_text_updates(before, tx)?;
    check_text_erase(before, tx, tx.effects.iter().any(Effect::is_erase))?;
    check_row_addresses(position, tx)?;
    let order = crate::model::RecordOrder::check(
        before.cut(), position, receipt.timed_cut(), receipt.is_request_local(),
        before.meta.census_fold().moment_time(), tx.census_moment,
    ).ok_or_else(invalid_record)?;
    check_outcome(tx)?;
    // A typed refusal can carry R95 reclamation. The frame check verifies its exact effects.
    let records = Records::of(&order);
    super::adapter_resolve::check_record_with_author(tx, before, order, reports, author)?;
    Ok(records)
}

/// Whether the receipt states what the record does: its erasure, and for a refusal that it keeps nothing else.
fn check_outcome(tx: &ResolvedTransact) -> Result<()> {
    let refused = matches!(&tx.receipt.outcome, Outcome::Refused { .. });
    let kept = record_shape::is_outcome_kept(refused, !tx.metadata.is_empty(), tx.adapter_frame.is_some(), !tx.effects.is_empty());
    if erasure_statement(tx) && kept { Ok(()) } else { Err(invalid_record()) }
}

fn erasure_statement(tx: &ResolvedTransact) -> bool {
    let receipt = &tx.receipt;
    let records_erasure = tx.effects.iter().any(Effect::records_erasure);
    record_shape::is_erasure_stated(receipt.erasure.map(|deadline| deadline.0), records_erasure, receipt.system_time.0)
}

/// Whether the folded head admits the schema of a section.
fn admits_schema<T: rtdb_storage_encoding::schema::Schema>(before: &HeadState) -> bool {
    before.meta.admitted_schemas().schemas().any(|(family, id)| family == T::NAME && id == T::ID)
}

fn check_text_updates(before: &HeadState, tx: &ResolvedTransact) -> Result<()> {
    let Some(updates) = tx.text_writes() else { return Ok(()) };
    let admitted = admits_schema::<rtdb_fold_persisted::sections::TextWriteUpdates>(before);
    if !record_shape::text_section_allowed(updates.cut() == tx.receipt.timed_cut(), admitted) { return Err(invalid_record()); }
    Ok(())
}

fn check_text_erase(before: &HeadState, tx: &ResolvedTransact, has_erase: bool) -> Result<()> {
    let Some(evidence) = tx.text_erase() else { return Ok(()) };
    let tables = erased_tables(tx);
    let covered = evidence.tables().all(|table| tables.contains(table));
    let admitted = admits_schema::<rtdb_fold_persisted::sections::TextEraseCorrections>(before);
    let same_cut = evidence.cut() == tx.receipt.timed_cut();
    if !record_shape::text_erase_allowed(has_erase, same_cut, admitted, covered) { return Err(invalid_record()); }
    Ok(())
}

fn erased_tables(tx: &ResolvedTransact) -> BTreeSet<&rtdb_storage_encoding::id::TableRef> {
    tx.effects.iter().filter(|effect| effect.is_erase()).filter_map(Effect::written_table).collect()
}

fn check_row_addresses(position: u64, tx: &ResolvedTransact) -> Result<()> {
    let receipt = &tx.receipt;
    // The addresses a share or an adopted copy carries are the commit's own (SHARD-v2 R61): a record never applies the addresses of
    // another version or another database.
    if tx.row_addresses().is_some_and(|addresses| {
        !record_shape::addresses_match(
            position, addresses.version().0, u128::from_be_bytes(receipt.basis.database_id()), u128::from_be_bytes(addresses.database()),
        )
    }) {
        return Err(invalid_record());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_schema::model::UNITS;
    use {rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_value::time::Interval};

    use super::*;

    #[test]
    fn a_missing_read_names_only_a_requested_table() {
        for (named, subject) in [(true, "app.docs"), (false, "a table")] {
            let visible = step::visible_table(named, "app.docs");
            assert_eq!(step::evidence_message("rows", visible), format!(
                "Nothing was written. The writer did not read the rows of {subject} that this decision needs, which is a fault of the server and not of the request"
            ));
        }
    }

    #[test]
    fn a_record_names_units_only_where_a_reader_finds_them() {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let (typed, untyped) = (TableRef::new("app", "docs"), TableRef::new("public", "docs"));
        let delete = |table: &TableRef, units: &[&[u8]]| [Effect::Delete {
            table: table.clone(), id: EntityId::Integer(1), valid: Interval::ALL, units: units.iter().map(|unit| unit.to_vec()).collect(),
        }];
        assert!(units_are_posted(&delete(&typed, &[b"unit"])).is_ok());
        for table in [&receipts, &untyped] {
            assert!(units_are_posted(&delete(table, &[])).is_ok());
            assert!(units_are_posted(&delete(table, &[b"unit"])).is_err(), "{table}");
        }
        let put = |table: &TableRef, cell: Value| [Effect::Put {
            table: table.clone(), valid: Interval::ALL, cells: StructFields::from([(UNITS.to_owned(), cell)]),
        }];
        let listed = Value::list(vec![Value::Binary(b"unit".to_vec())]);
        let same_name = TableRef::new("public", receipts.table.clone());
        let [system] = put(&receipts, listed.clone());
        let [ordinary] = put(&same_name, listed.clone());
        assert!(units_are_posted(&[system, ordinary]).is_err());
        for (table, takes) in [(&typed, true), (&receipts, true), (&untyped, false), (&same_name, false)] {
            assert_eq!(units_are_posted(&put(table, listed.clone())).is_ok(), takes, "{table}");
            assert!(units_are_posted(&put(table, Value::Null)).is_ok(), "{table}");
            for damaged in [Value::Binary(b"unit".to_vec()), Value::list(vec![Value::I64(1)])] {
                assert!(units_are_posted(&put(table, damaged)).is_err(), "{table}");
            }
        }
    }
}
