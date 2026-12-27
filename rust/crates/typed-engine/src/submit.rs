#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod erase_only;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod distinct;
pub mod global_changes;

use rtdb_typed_model::{
    filter::Predicate, model::{Defined, Row, TableName},
    submit::{
        ChangeError, FamilyHoldVersion, GlobalRef, Head, HeldDeadline, IndexedGuardError, IndexedGuardSelection, Key,
        Recorded, Refusal, RetainedReceipt, RowEnds, SubmitWorkReport, TableChanges, UniqueRead, UnitVersion, VersionAt,
        WitnessError,
    },
};
pub use erase_only::erases_only;

use std::borrow::Cow;
use std::{collections::BTreeSet, sync::Arc};

use parking_lot::Mutex;
use sha2::Digest as _;

use rtdb_value::{coord::Version, counter::count, hash::Digest, timestamp::Timestamp};
use rtdb_domain::retry_identity::RetryIdentity;

use rtdb_index::lifecycle::SectionCoverage;

/// Work performed for this attempt, excluded from receipts and the ordered request encoding.
#[derive(Clone, Debug, Default)]
pub struct SubmitWork(Arc<Mutex<SubmitWorkReport>>);

impl SubmitWork {
    pub fn report(&self) -> SubmitWorkReport { *self.0.lock() }

    pub fn witness_checked(&self) { count(&mut self.0.lock().witness_checks); }

    pub(crate) fn receipt_checked(&self) { count(&mut self.0.lock().receipt_checks); }

    pub(crate) fn guard_checked(&self) { count(&mut self.0.lock().guard_checks); }

    pub(crate) fn mutation_checked(&self) { count(&mut self.0.lock().mutation_checks); }
}

/// The immutable authorized view of one confirmed predecessor.
/// `changes` certifies complete coverage of `(after, head]` at the predicate's places or returns an error.
/// The receipt view applies retention at the last assigned batch time of this predecessor.
/// Its [`ErasedUnits`](crate::erase::ErasedUnits) port answers for every unit of each row the submission puts
/// and of each row it reads, as the erases ordered at or before the head closed them.
/// Its rows are the stored versions, whatever their `_expires`: the judge reads them only through its view at the
/// commit's time, which applies [`Row::live_at`](crate::model::Row::live_at) to every one.
pub trait Predecessor: crate::erase::ErasedUnits {
    fn head(&self) -> Head;
    fn global_generation(&self, record: &GlobalRef) -> Option<Version>;
    /// Attributes a common guard at an owner that judged the complete submission order.
    fn global_guard_ordinal(&self, index: usize) -> Option<usize> { Some(index) }
    fn binding_time(&self) -> rtdb_typed_model::erase::binding::BindingTime;
    fn binding_adoption(&self) -> Option<&rtdb_typed_model::erase::binding::AdoptionEvidence>;
    fn unit_binding(&self, _binding: &rtdb_typed_model::erase::binding::BindingRef, _carrier: &Key)
        -> Result<rtdb_typed_model::erase::binding::BindingEvidence, Refusal>
    {
        Err(Refusal::EvidenceUnavailable)
    }
    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed_model::generation_floor::GenerationFloor;
    fn label_column(&self, table: &TableName) -> Option<&str>;
    /// Check every live label the edit would displace, including a put's implicit point removal.
    fn require_series_labels(
        &self, _edit: &rtdb_typed_model::instant::Edit, _admits: &dyn Fn(&rtdb_typed_model::instant::Sample) -> bool,
    ) -> Result<(), Refusal> { Err(Refusal::EvidenceUnavailable) }
    fn receipt(&self, principal: &Digest, key: &RetryIdentity) -> Result<Option<RetainedReceipt<Recorded>>, Refusal>;
    /// The table's definition at the head; `None` for a table never defined or dropped.
    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal>;
    /// The version of a row visible at the head, at the head's time in valid time.
    fn row(&self, table: &TableName, id: &[u8]) -> Result<Option<Row>, Refusal>;
    /// Every visible version of a row at the head, one per valid-time segment.
    fn versions(&self, table: &TableName, id: &[u8]) -> Result<Cow<'_, [Row]>, Refusal>;
    /// The columns that the versions of a row do not tell, because no reader decodes their cells. Only a row that nothing but an
    /// erase takes has any: its bounds that need such a column stay charged, since no group and no amount is guessed.
    fn unread_cells(&self, _table: &TableName, _key: &[u8]) -> Option<&BTreeSet<String>> { None }
    /// Physical identity of the predecessor event visible at `time`, even after its expiry.
    fn expiry_version(&self, table: &TableName, key: &[u8], time: i64) -> Result<rtdb_index::projection::VersionId, Refusal>;
    /// Live holders of one complete logical key prefix of a signed ordered index.
    fn unique_holders(&self, read: &UniqueRead) -> Result<u64, Refusal>;
    /// Every version visible at the head that a guard's predicate may match, sought at the predicate's places alone.
    fn visible(&self, table: &TableName, predicate: &Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal>;
    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> Result<&IndexedGuardSelection, IndexedGuardError>;
    /// What changed at the predicate's places after `after`, read from its table's change index.
    fn changes(&self, predicate: &Predicate, after: Version) -> Result<&TableChanges, ChangeError>;
    /// First conflicting commit or expiry for this authenticated derived read.
    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError>;
    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError>;
    /// Every stored version, in every typed table, that carries one of the submission's erased units, sought through
    /// each table's unit index.
    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal>;
    /// How many versions of a row that carry an erased unit [`Self::unit_versions`] leaves out. Only a store that
    /// [erases in parts](Self::erases_in_parts) leaves any out, and only of a row with more than one record names.
    fn unnamed_versions(&self, _table: &TableName, _key: &[u8]) -> usize { 0 }
    /// The ends of the versions of a row that [`Self::unit_versions`] names, and which of them another stored version has.
    fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<RowEnds, Refusal>;
    /// Whether an erase of more versions than one record names may close its units and leave versions to later records
    /// ([`crate::erase::parts`]). Only a store that writes those records by itself answers true.
    fn erases_in_parts(&self) -> bool;
    /// Additional versions the selected erase must capture under a hold, from a complete family cut held through the decision.
    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> Result<Vec<FamilyHoldVersion>, Refusal>;
    /// A prefetched predecessor loads generated hold destinations before the judge reads their versions.
    fn require_hold_destinations(&self, keys: BTreeSet<Vec<u8>>) -> Result<(), Refusal>;
    /// Whether any ancestor can still accept writes, which prevents this database from issuing an erase.
    fn has_open_ancestor(&self) -> bool;
    /// Section coverage for a projection of the table's generation at the decision cut.
    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal>;
    /// The row deadlines armed at the head (fired or not) on the row at storage key `key` of `table`, or with no key on
    /// every row of `table`, read for each row and table a branch may remove: the deadlines a removal cancels.
    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>, Refusal>;
    /// Those of [`Self::row_deadlines`] on the row at `key` that ended before this batch by the clock alone, because the row
    /// showed an erased version since they were armed ([`rtdb_history::row_deadline::ended_slot::has_ended`]). An erase of
    /// `erased` that leaves the row without a version that stands ends them all: nothing would name its key afterwards.
    fn ended_deadlines(&self, table: &TableName, key: &[u8], erased: &[VersionAt]) -> Result<Vec<HeldDeadline>, Refusal>;
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::submit::{EraseUnits, Mutation};
    use super::*;

    fn erase() -> Mutation { Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None }) }

    fn delete() -> Mutation {
        Mutation::Delete { table: TableName { schema: "public".into(), name: "notes".into() }, place: b"p".to_vec(), id: b"a".to_vec(), units: BTreeSet::new() }
    }

    #[test]
    fn only_a_nonempty_list_of_erases_is_an_erasure() {
        assert!(!erases_only(&[]));
        assert!(erases_only(&[erase()]));
        assert!(!erases_only(&[erase(), delete()]));
    }
}
