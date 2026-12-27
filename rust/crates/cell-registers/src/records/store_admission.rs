//! Control-owned admission of the RTDB builds that may write in one cell.
//!
//! Every process of the cell reads the record and stops writing once its own build is not listed
//! (`rtdb_cell::store_admission`). What a caller requires of a process never reaches it.

use rtdb_domain::revision::RevisionSet;
use rtdb_store::register::{Attempts, NumberedEdit};
use serde::{Deserialize, Serialize};

use self::store_admission_step::{Numbers, exhausted, opening, round, settled, unchanged, written};
use super::admission_floor_step::{self, generation_available, replay_candidate};
use super::{Anomaly, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Register, RegisterKey, Result, UpdateOutcome};
use crate::timing::ForkTimeWitness;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod store_admission_step;

/// How far past the keeper time of one observation of the record an append made under it may be acknowledged.
/// The process judges that instant itself before each send and each acknowledgement. No keeper does.
pub const STORE_ADMISSION_TERM_MICROS: i64 = TERM_MICROS as i64;
const TERM_MICROS: u32 = 20_000_000;

/// The builds admitted to write. Neither `floor` nor the time in it permits a deletion, a cutover or the answer that nothing more
/// is written. Late writes of an excluded build end in a log only with the fence that the seal of an admitted successor places. A cell without a record is at generation 0, which admits every build.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreAdmissionRecord {
    pub generation: u64,
    pub revisions: RevisionSet,
    /// No append made under an observation of a generation below this one is acknowledged any more. One can still become durable
    /// until the seal of an admitted successor has fenced its segment.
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
        if !generation_available(expected) {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "The admission generation is exhausted"));
        }
        let repeats = |record: &StoreAdmissionRecord| replay_candidate(record.generation, expected, record.revisions == revisions);
        let edit = self.store_admissions().edit_numbered(
            &key(cell)?, expected, |record| record.generation, repeats,
            |current, generation| {
                let next = opening(generation.get(), current.map(|record| record.floor));
                StoreAdmissionRecord {
                    generation: next.generation, revisions: revisions.clone(),
                    floor: next.floor, closes_after_micros: next.closes_after_micros,
                }
            },
        ).await?;
        Ok(match edit {
            NumberedEdit::Recorded(record) => StoreAdmissionEdit::Recorded(record),
            NumberedEdit::Moved(current) => StoreAdmissionEdit::Conflict(current),
        })
    }

    /// Advances the floor of `generation` by one step from `witness`, a keeper round begun after `generation` was read.
    /// A record that moved to another generation is answered unchanged.
    pub async fn settle_store_admission(
        &self, cell: &Cell, generation: u64, witness: ForkTimeWitness,
    ) -> Result<Option<StoreAdmissionRecord>> {
        let key = key(cell)?;
        let behind = witness.effective_bounds().into_inner().max_behind_us;
        let outcome = self.store_admissions().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            let numbers = held.map(|record| (record, Numbers {
                generation: record.generation, floor: record.floor, closes_after_micros: record.closes_after_micros,
            }));
            round(numbers, generation, witness.lo_micros(), witness.hi_micros(), TERM_MICROS, behind)
                .map(|(record, next)| StoreAdmissionRecord {
                    generation: next.generation, revisions: record.revisions.clone(),
                    floor: next.floor, closes_after_micros: next.closes_after_micros,
                })
        }).await?.into_update(&key)?;
        settled(match outcome {
            UpdateOutcome::Applied(record) => written(record.value),
            UpdateOutcome::Unchanged(current) => unchanged(current.map(|record| record.value)),
            UpdateOutcome::Contended => exhausted(),
        }).map_err(|()| contended())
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
        let same = recorded(records.set_store_admission(&cell, 3, set(&['a'])).await.unwrap());
        assert_eq!(same.generation, 4);
        assert_eq!(recorded(records.set_store_admission(&cell, 3, set(&['a'])).await.unwrap()), same);
        assert_eq!(records.set_store_admission(&cell, u64::MAX, set(&['a'])).await.unwrap_err().code,
            crate::errors::CONFIGURATION);
        assert_eq!(records.read_store_admission(&cell).await.unwrap(), Some(same));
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
