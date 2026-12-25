//! The stored record that ends a database, as the evidence that its log and its root register may go.

use logkeeper_contract::Lsn;
use rtdb_log::lost_end::LostEnd;
use rtdb_log_release::{HistoryGivenUp, ending};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{CollectionRecords, DisposalEnd, Tombstone, disposal_step, malformed_disposal};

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
/// [`CollectionRecords::released_loss`], which also needs its checked `End`.
pub(super) fn given_up(tombstone: &Tombstone) -> Option<HistoryGivenUp> {
    tombstone.ending().log_end().map(|end| ending::recorded(tombstone.database, Lsn(end)))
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
    pub async fn released_loss(&self, lost: LostEnd) -> Result<Option<HistoryGivenUp>> {
        let Some(stored) = self.stored_ending(lost.db()).await? else { return Ok(None) };
        match stored.ending {
            DisposalEnd::DeclaredLoss => Ok(Some(ending::recorded(stored.database, Lsn(lost.end())))),
            DisposalEnd::Dropped { .. } | DisposalEnd::UnsealedFork { .. } | DisposalEnd::Unborn => Err(malformed_disposal()),
        }
    }
}
