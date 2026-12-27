//! What each record of a burst does with the change interests of its database.

use rtdb_fold_persisted::head::ErasedRow;
use rtdb_history::row_deadline::RowAddress;
use rtdb_row_deadlines::RowRemovals;
use rtdb_row_deadline_store::RestoredDeadlines;
use rtdb_tx::{adapter::SubmitFrame, record_effect::Effect, transact::ResolvedTransact};
use rtdb_typed_model::{
    judge::BatchOutcome, submit::{interest::{InterestDecision, InterestRegistry}, Mutation, RowDeadlineAddress},
};
use rtdb_value::{coord::Version, error::Result, hash::Digest, id::TableRef};

use super::{Append, invalid_frame};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interests_w40_step;

/// What an erase of an ancestor takes from this database, by the places that the interests follow. The mask that records the
/// erase is no transaction, and no effect of it names a row.
#[derive(Clone, Debug, Default)]
pub struct MaskedPlaces {
    pub rows: Vec<ErasedRow>,
    /// The places of instant series that lose a sample.
    pub series: Vec<(TableRef, Vec<u8>)>,
}

impl MaskedPlaces {
    pub fn is_empty(&self) -> bool { interests_w40_step::takes_nothing(self.rows.len(), self.series.len()) }
}

/// The decision of one record, with the interests that stood before it and do not after it.
pub(super) struct InterestEdits {
    pub decision: InterestDecision,
    pub ended: Vec<RowDeadlineAddress>,
}

impl InterestEdits {
    pub fn is_empty(&self) -> bool { self.decision.is_empty() }
}

/// The interests of one owner below the next record that it decides.
///
/// The append authority of a burst holds them. No other writer can change them while it owns the burst, and a burst that fails
/// is given up with them.
pub(in crate::pipeline::writer) struct OwnerInterests(InterestRegistry);

impl OwnerInterests {
    pub fn new(registry: InterestRegistry) -> Self { Self(registry) }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Takes the interests that a restore brings back.
    pub(super) fn rewind(&mut self, restored: &RestoredDeadlines) { self.0 = restored.interests.clone(); }

    /// Decides the transaction `tx`, which `write` appends. Its operations are read only where the request may edit an interest.
    pub(super) fn decide_transaction(&mut self, tx: &ResolvedTransact, write: &Append) -> Result<InterestEdits> {
        let frame = if write.interest_edits { tx.adapter_frame().map(SubmitFrame::decode).transpose()? } else { None };
        let request;
        let selected = match frame.as_ref().map(SubmitFrame::outcome) {
            Some(BatchOutcome::Writes { branch, .. }) => {
                request = tx.recorded_request().ok_or_else(invalid_frame)?.decode()?;
                let submission = request.submission().ok_or_else(invalid_frame)?;
                let ops = submission.applied_ops().ok_or_else(invalid_frame)?;
                Some((*submission.principal(), ops))
            }
            Some(BatchOutcome::Refused(_)) | None => None,
        };
        let mut removals = tx.row_removals();
        removals.rows.extend(write.emptied_rows.iter().cloned());
        self.decide(tx.receipt().basis.version(), &removals, selected, |interests, decision| {
            if interests.is_empty() { return Ok(()); }
            // A series edit is no row effect. The transaction carries it beside them.
            let series: Vec<_> = tx.metadata().instant_edits().iter().map(|edit| (edit.table.table_ref(), edit.row_key())).collect();
            interests.observe_rows(decision, tx.effects().iter().filter_map(Effect::changed_row)
                .chain(series.iter().map(|(table, key)| (table, key.as_slice()))));
            interests.observe_places(decision, write.erased_series.iter().map(|(table, place)| (table, place.as_slice())));
            // A drop names none of the rows that it takes.
            interests.observe_tables(decision, &removals.tables);
            Ok(())
        })
    }

    /// The decision of a control record at `at`, which removes `removals` and takes `masked`.
    pub(super) fn decide_mask(&mut self, at: Version, removals: &RowRemovals, masked: &MaskedPlaces) -> Result<InterestEdits> {
        self.decide(at, removals, None, |interests, decision| {
            interests.observe_rows(decision, masked.rows.iter().map(|row| (&row.table, row.key.as_slice())));
            interests.observe_places(decision, masked.series.iter().map(|(table, place)| (table, place.as_slice())));
            Ok(())
        })
    }

    /// Decides one record and goes on from it. The interests that end with a row are gone before `observe` names the changes.
    pub(super) fn decide(
        &mut self, at: Version, removals: &RowRemovals, selected: Option<(Digest, &[Mutation])>,
        observe: impl FnOnce(&InterestRegistry, &mut InterestDecision) -> Result<()>,
    ) -> Result<InterestEdits> {
        let decision = self.0.decide(at, |row| self.removes(removals, row), selected, observe)?;
        let Some(next) = decision.registry().cloned() else { return Ok(InterestEdits { decision, ended: Vec::new() }); };
        let ended = self.0.declared().map(|entry| &entry.interest.deadline).filter(|deadline| next.get(deadline).is_none()).cloned().collect();
        self.0 = next;
        Ok(InterestEdits { decision, ended })
    }

    /// Whether the interests of `row` end. A write can find that the row was gone before it, and then it names the slots that
    /// ended. One of an interest says so of every interest of the row.
    fn removes(&self, removals: &RowRemovals, row: &RowAddress) -> bool {
        removals.removes(row) || removals.slots.iter().any(|(ended, role)| {
            ended == row && self.0.declared().any(|entry| interests_w40_step::is_slot_of(
                entry.interest.deadline.row() == *row, entry.interest.deadline.role == *role,
            ))
        })
    }
}
