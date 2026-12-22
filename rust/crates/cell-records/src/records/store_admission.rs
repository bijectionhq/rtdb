//! Control-owned admission of the RTDB builds that may write in one cell.
//!
//! Every process of the cell reads the record and stops writing once its own build is not listed
//! (`rtdb_cell::store_admission`). A caller's `ServedRevisions` never reaches it.

use rtdb_domain::revision::RevisionSet;
use serde::{Deserialize, Serialize};

use super::{Anomaly, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Register, RegisterKey, Result, UpdateOutcome};
use crate::timing::ForkTimeWitness;

/// How far past the keeper time of one observation of the record an append made under it may be accepted.
/// Each append carries that instant as its keeper ceiling, so it bounds a process that pauses after its last check.
pub const STORE_ADMISSION_TERM_MICROS: i64 = 20_000_000;

/// The builds admitted to write. A cell without a record is at generation 0, which admits every build.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreAdmissionRecord {
    pub generation: u64,
    pub revisions: RevisionSet,
    /// Keepers accept no new append made under an observation of a generation below this one.
    pub floor: u64,
    /// The keeper instant after which `floor` may become `generation`. Absent until a keeper round begun after the
    /// generation was recorded has bounded it, and again once the floor is there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closes_after_micros: Option<i64>,
}

impl StoreAdmissionRecord {
    pub fn admits(&self, revision: &str) -> bool {
        self.revisions.contains(revision)
    }

    /// The record after `witness`, a keeper round begun after this record was read, or `None` when it changes nothing.
    ///
    /// An observation of an older generation began before this one was recorded, so its keeper time is at most the
    /// round's upper bound and its ceiling at most one term later. A keeper that runs behind accepts it for
    /// `max_behind_us` more. Only a round that starts beyond that instant moves the floor.
    fn settled(&self, witness: ForkTimeWitness) -> Option<Self> {
        if self.floor == self.generation {
            return None;
        }
        match self.closes_after_micros {
            None => {
                let behind = i64::try_from(witness.effective_bounds().into_inner().max_behind_us).unwrap_or(i64::MAX);
                let closes = witness.hi_micros().saturating_add(STORE_ADMISSION_TERM_MICROS).saturating_add(behind);
                Some(Self { closes_after_micros: Some(closes), ..self.clone() })
            }
            Some(closes) if witness.lo_micros() > closes => {
                Some(Self { floor: self.generation, closes_after_micros: None, ..self.clone() })
            }
            Some(_) => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum StoreAdmissionEdit {
    Recorded(StoreAdmissionRecord),
    Conflict(Option<StoreAdmissionRecord>),
}

impl ControlRecords {
    fn store_admissions(&self) -> Register<StoreAdmissionRecord> {
        self.store.family(ControlFamily::StoreAdmission.declaration())
    }

    pub async fn read_store_admission(&self, cell: &Cell) -> Result<Option<StoreAdmissionRecord>> {
        Ok(self.store_admissions().read(&key(cell)?).await?.map(|record| record.value))
    }

    /// Records `revisions` as the generation after `expected`. Repeating a recorded edit answers its record.
    /// A rollback is a later generation that lists the earlier build again.
    pub async fn set_store_admission(
        &self, cell: &Cell, expected: u64, revisions: RevisionSet,
    ) -> Result<StoreAdmissionEdit> {
        let generation = expected.checked_add(1)
            .ok_or_else(|| Anomaly::from_code(crate::errors::CONFIGURATION, "The admission generation is exhausted"))?;
        let repeats = |record: &StoreAdmissionRecord| record.generation == generation && record.revisions == revisions;
        let outcome = self.store_admissions().cas_update(&key(cell)?, DEFAULT_CAS_BUDGET, |current| {
            if current.map_or(0, |record| record.generation) != expected {
                return Ok(None);
            }
            Ok(Some(StoreAdmissionRecord {
                generation, revisions: revisions.clone(), floor: current.map_or(0, |record| record.floor), closes_after_micros: None,
            }))
        }).await?;
        match outcome {
            UpdateOutcome::Applied(record) => Ok(StoreAdmissionEdit::Recorded(record.value)),
            UpdateOutcome::Unchanged(Some(record)) if repeats(&record.value) => Ok(StoreAdmissionEdit::Recorded(record.value)),
            UpdateOutcome::Unchanged(current) => Ok(StoreAdmissionEdit::Conflict(current.map(|record| record.value))),
            UpdateOutcome::Contended => Err(contended()),
        }
    }

    /// Advances the floor of `generation` by one step from `witness`, a keeper round begun after `generation` was read.
    /// A record that moved to another generation is answered unchanged.
    pub async fn settle_store_admission(
        &self, cell: &Cell, generation: u64, witness: ForkTimeWitness,
    ) -> Result<Option<StoreAdmissionRecord>> {
        let outcome = self.store_admissions().cas_update(&key(cell)?, DEFAULT_CAS_BUDGET, |current| {
            Ok(current.filter(|record| record.generation == generation).and_then(|record| record.settled(witness)))
        }).await?;
        match outcome {
            UpdateOutcome::Applied(record) => Ok(Some(record.value)),
            UpdateOutcome::Unchanged(current) => Ok(current.map(|record| record.value)),
            UpdateOutcome::Contended => Err(contended()),
        }
    }
}

fn contended() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CONTENDED, "Store admission edit contended")
}

fn key(cell: &Cell) -> Result<RegisterKey> {
    ControlFamily::StoreAdmission.key(cell.as_str(), &["current"])
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::RegisterStore;

    use super::*;
    use crate::timing::ValidatedClockBounds;

    fn set(digits: &[char]) -> RevisionSet {
        RevisionSet::new(digits.iter().map(|digit| String::from(*digit).repeat(40))).unwrap()
    }

    fn round(lo: i64, hi: i64) -> ForkTimeWitness {
        ForkTimeWitness::from_validated(lo, hi, ValidatedClockBounds::DEFAULT, ValidatedClockBounds::DEFAULT).unwrap()
    }

    fn recorded(edit: StoreAdmissionEdit) -> StoreAdmissionRecord {
        let StoreAdmissionEdit::Recorded(record) = edit else { panic!("the edit was not recorded: {edit:?}") };
        record
    }

    #[tokio::test]
    async fn each_edit_is_the_next_generation_and_an_older_one_changes_nothing() {
        let (records, cell) = (ControlRecords::on(RegisterStore::in_memory()), Cell::new("one"));
        assert_eq!(records.read_store_admission(&cell).await.unwrap(), None);
        assert_eq!(records.set_store_admission(&cell, 3, set(&['a'])).await.unwrap(), StoreAdmissionEdit::Conflict(None));

        let first = recorded(records.set_store_admission(&cell, 0, set(&['a', 'b'])).await.unwrap());
        assert_eq!((first.generation, first.floor), (1, 0));
        assert_eq!(recorded(records.set_store_admission(&cell, 0, set(&['b', 'a'])).await.unwrap()), first);
        assert_eq!(records.set_store_admission(&cell, 0, set(&['b'])).await.unwrap(), StoreAdmissionEdit::Conflict(Some(first)));

        let narrowed = recorded(records.set_store_admission(&cell, 1, set(&['b'])).await.unwrap());
        assert!(!narrowed.admits(&"a".repeat(40)));
        assert_eq!(records.set_store_admission(&cell, 0, set(&['a', 'b'])).await.unwrap(), StoreAdmissionEdit::Conflict(Some(narrowed)));
        let rolled_back = recorded(records.set_store_admission(&cell, 2, set(&['a'])).await.unwrap());
        assert_eq!(rolled_back.generation, 3);
        assert!(rolled_back.admits(&"a".repeat(40)));
    }

    #[tokio::test]
    async fn the_floor_waits_out_every_append_an_older_generation_could_allow() {
        let (records, cell) = (ControlRecords::on(RegisterStore::in_memory()), Cell::new("one"));
        recorded(records.set_store_admission(&cell, 0, set(&['a'])).await.unwrap());
        let settle = async |generation, witness| records.settle_store_admission(&cell, generation, witness).await.unwrap().unwrap();

        let behind = i64::try_from(ValidatedClockBounds::DEFAULT.into_inner().max_behind_us).unwrap();
        let closes = 200 + STORE_ADMISSION_TERM_MICROS + behind;
        assert_eq!(settle(1, round(100, 200)).await.closes_after_micros, Some(closes));
        assert_eq!(settle(1, round(closes, closes + 9)).await.floor, 0, "at equality one append is still accepted");

        // A newer generation starts its own wait, and a round for the older one no longer settles anything.
        recorded(records.set_store_admission(&cell, 1, set(&['b'])).await.unwrap());
        let moved = settle(1, round(closes + 1, closes + 9)).await;
        assert_eq!((moved.generation, moved.floor, moved.closes_after_micros), (2, 0, None));

        let closes = settle(2, round(closes + 1, closes + 9)).await.closes_after_micros.unwrap();
        let settled = settle(2, round(closes + 1, closes + 2)).await;
        assert_eq!((settled.floor, settled.closes_after_micros), (2, None));
        assert_eq!(settle(2, round(closes + 50, closes + 60)).await, settled);
        assert_eq!(recorded(records.set_store_admission(&cell, 2, set(&['a'])).await.unwrap()).floor, 2);
    }
}
