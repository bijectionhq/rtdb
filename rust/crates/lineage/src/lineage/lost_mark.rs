//! The durable record of a masking mark that was lost.
//!
//! The incident lives at `lineage/<database>/lost-mark`. The writer that owns the database stores it before it puts a mark
//! back, and also where it cannot say how far the lost one had come. Then every descendant keeps refusing until a person
//! decides.

#[path = "lost_mark_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_mark_step;

use super::{*, unread::{read_record, write_record}};

const RECORD_FORMAT: u8 = 1;

/// The last loss that a writer of `database` found. A later one replaces it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostMark {
    pub database: Uuid,
    pub writer_epoch: u64,
    /// The log shows that the lost mark had reached every erase through this version.
    pub told_through: u64,
    /// The newest erase that the writer had folded, if any. It may stand above `told_through`.
    pub owed: Option<u64>,
    /// The newest entry that the ledger held.
    pub newest_entry: Option<u64>,
    /// The ledger retired its entries through this position.
    pub retired: Option<u64>,
    /// The erase that the head names although the ledger held no entry and had retired none. A descendant that opened after
    /// the loss shows the rows of that erase, and no refusal says so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silent: Option<u64>,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    /// The writer was about to put the mark back at this erase, or at none. It publishes the erase first where that is owed.
    Restored { erase: Option<u64> },
    /// The ledger lacks the entry of an erase that was told, or holds one of which nobody knows whether it was.
    Undecided,
}

fn incident_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/lost-mark", database.simple()))?.key().clone())
}

impl LostMark {
    pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        let Some((record, _)) = read_record::<Self>(store, &incident_key(database)?, RECORD_FORMAT).await? else { return Ok(None) };
        if !lost_mark_step::belongs_to(record.database.as_u128(), database.as_u128()) { return Err(malformed()); }
        Ok(Some(record))
    }

    /// The erase whose rows a descendant can show, until its entry is back or a person removes this record.
    pub fn unsettled_silence(&self) -> Option<u64> {
        lost_mark_step::unsettled(self.outcome == Outcome::Undecided, self.silent)
    }

    // The lookup already checked the database. Only an undecided incident can repeat.
    fn repeats(&self, known: &Self) -> bool {
        lost_mark_step::repeat_loss(
            lost_mark_step::same_writer(self.writer_epoch, known.writer_epoch),
            lost_mark_step::same_log(self.told_through, known.told_through, self.owed, known.owed),
            lost_mark_step::same_ledger(self.newest_entry, known.newest_entry, self.retired, known.retired),
            lost_mark_step::same_erase(self.silent, known.silent),
            known.outcome == Outcome::Undecided,
        )
    }

    /// Stores the incident and answers whether its writer has to report it. A loss that no writer can decide is found again
    /// at every attempt, and each writer reports it once. The next writer reports it again, because a process can stop
    /// between this record and the count that an alert reads, and because nobody records a repair after which the same
    /// loss comes back. A mark that a writer puts back is a new incident each time, because it was there in between.
    pub async fn record(&self, store: &UnitStore) -> Result<bool> {
        // A stored record that does not read is replaced or refused by the write, as before a first one.
        let undecided = self.outcome == Outcome::Undecided;
        let repeated = undecided && Self::of(store, self.database).await
            .is_ok_and(|known| known.is_some_and(|previous| self.repeats(&previous)));
        if !lost_mark_step::report(undecided, repeated) { return Ok(false); }
        write_record(store, &incident_key(self.database)?, RECORD_FORMAT, self).await?;
        Ok(true)
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_lost_mark_is_on_record_with_what_its_writer_made_of_it() {
    let store = rtdb_unit_store::memory::units();
    let database = Uuid::from_u128(1);
    assert_eq!(LostMark::of(&store, database).await.unwrap(), None);
    let undecided = LostMark {
        database, writer_epoch: 3, told_through: 7, owed: Some(9), newest_entry: Some(5), retired: None, silent: None, outcome: Outcome::Undecided,
    };
    assert!(undecided.record(&store).await.unwrap());
    assert!(!undecided.record(&store).await.unwrap());
    let next_writer = LostMark { writer_epoch: 4, ..undecided.clone() };
    assert!(next_writer.record(&store).await.unwrap(), "the earlier writer may have stopped before it was counted");
    assert!(!next_writer.record(&store).await.unwrap());
    assert_eq!(LostMark::of(&store, database).await.unwrap(), Some(next_writer));
    let shorter = LostMark { newest_entry: None, ..undecided.clone() };
    assert!(shorter.record(&store).await.unwrap(), "one more entry is gone");
    let silent = LostMark { silent: Some(7), ..shorter };
    assert!(silent.record(&store).await.unwrap());
    let read = LostMark::of(&store, database).await.unwrap().unwrap();
    assert_eq!((read.unsettled_silence(), undecided.unsettled_silence()), (Some(7), None));
    assert_eq!(LostMark { outcome: Outcome::Restored { erase: Some(7) }, ..silent }.unsettled_silence(), None, "its entry is back");
    let restored = LostMark { newest_entry: Some(7), outcome: Outcome::Restored { erase: Some(7) }, ..undecided };
    assert!(restored.record(&store).await.unwrap());
    assert!(restored.record(&store).await.unwrap(), "the mark was there in between");
    assert_eq!(LostMark::of(&store, database).await.unwrap(), Some(restored));
}
