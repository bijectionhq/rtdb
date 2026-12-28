//! The stored record that ends a database, as the evidence that its log and its root register may go.

use rtdb_value::error::Result;
use uuid::Uuid;

use super::{CollectionRecords, DisposalEnd, Tombstone, disposal_step, lost_cut::ContinuedLoss, malformed_disposal};

/// Evidence of a durable release. Only the disposal reader can issue it.
pub struct HistoryRelease {
    pub(super) database: Uuid,
    pub(super) end: u64,
    pub(super) successor: Option<Uuid>,
}

/// The ending of `database` that its disposal recorded. Only [`CollectionRecords::stored_ending`] makes one, from the
/// final retirement or the tombstone it read back, so no caller ends a database on its own belief.
///
/// It says nothing of what the database's log or roots still cover: a dropped log can leave that unknown for good.
///
/// ```compile_fail
/// use rtdb_reclaim_ledger::collection::{DisposalEnd, StoredEnding};
/// let ended = StoredEnding { database: uuid::Uuid::nil(), ending: DisposalEnd::Unborn };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredEnding {
    database: Uuid,
    ending: DisposalEnd,
}

impl StoredEnding {
    pub fn database(&self) -> Uuid { self.database }

    pub fn ending(&self) -> DisposalEnd { self.ending }
}

/// The local history that a tombstone gives up. An unborn database has none, and a declared loss is released through
/// [`CollectionRecords::released_loss`], which also needs the cut that the log proved.
pub(super) fn given_up(tombstone: &Tombstone) -> Option<HistoryRelease> {
    tombstone.ending().log_end().map(|end| HistoryRelease { database: tombstone.database, end, successor: None })
}

impl CollectionRecords<'_> {
    /// The ending that disposal recorded for `database`. Read in handoff order: a sweep removes the final retirement only
    /// under a tombstone, so an ending that stands throughout the call is never missed. Records that disagree are refused.
    pub async fn stored_ending(&self, database: Uuid) -> Result<Option<StoredEnding>> {
        let retired = self.final_retirement(database).await?.map(|record| record.ending);
        let tombstones = self.tombstones(database).await?;
        let endings: Vec<DisposalEnd> = retired.into_iter().chain(tombstones.iter().map(Tombstone::ending)).collect();
        let ending = disposal_step::agreed(&endings).map_err(|_| malformed_disposal())?;
        Ok(ending.map(|ending| StoredEnding { database, ending }))
    }

    /// The stored release of a declared loss. Its successor then rests on its own published root or has ended, so no read
    /// goes to the lost log again. A record of any other ending is refused.
    pub async fn released_loss(&self, lost: ContinuedLoss) -> Result<Option<HistoryRelease>> {
        let Some(stored) = self.stored_ending(lost.database()).await? else { return Ok(None) };
        let end = stored.ending.loss_end(lost.end().0).map_err(|_| malformed_disposal())?;
        Ok(Some(HistoryRelease { database: stored.database, end, successor: Some(lost.successor()) }))
    }
}
