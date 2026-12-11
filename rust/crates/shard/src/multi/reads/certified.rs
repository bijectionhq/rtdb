//! The home-certified cut across owners (SHARD-v2 R49).
//!
//! A read at the **head** of a database of shards must see every decision acknowledged before it began, whichever owner decided it.
//! The version line is home's, so one number covers every owner: home reads its newest granted version first, then appends a durable
//! Mark covering it ([`Home::certified_cut`](crate::Home::certified_cut)). Only the current home tenure can append the Mark, so a
//! deposed home certifies nothing, and every decision acknowledged before the call lies at or below the answered version.
//!
//! - **One round per batch.** Callers that arrive while a round forms share it ([`CertifiedRounds`]): the round starts once the
//!   one before it ended, after every caller that joined it arrived, so its cut covers each of their prior acknowledged decisions.
//!   Callers that arrive after it started form the next round. Home coalesces the Marks beneath, so a batch costs home one Mark.
//! - **A follower pins the owner parts at that exact cut** ([`ShardReads::pin_certified_cut`]): each owner is waited complete through
//!   the certified version (V5'), pinned under the live retention floor ([`ShardReads::require_not_retired`]) or held by a read
//!   lease at home, and admitted under the committed family mask the cut read at the family's publication boundary
//!   ([`FamilyClosure::admit`](crate::FamilyClosure::admit), SHARD-v2 R52), never waiting on a resolution. An owner that
//!   is not complete in the readers' patience refuses Busy `rtdb.shard/incomplete`, never a shorter answer.
//!
//! At N = 1 the certified version is the writer's own head and the cut is home's single part: the unsharded certification
//! (`ReadIndex`) answers it and nothing here runs.

use std::{collections::BTreeSet, sync::{Arc, Mutex}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result, id::Place};
use tokio::sync::OnceCell;

use crate::{
    owner::reads::pinned::PinnedCut,
    owner::reads::fresh::{ShardReads, not_running},
};

/// One certification round: its answer, set by the first caller to run it.
#[derive(Default)]
struct Round {
    answer: OnceCell<Result<Version>>,
}

/// The rounds of certification a node shares among the reads that ask for one at once.
#[derive(Default)]
pub struct CertifiedRounds {
    /// The round that has not started yet: a caller arriving now joins it.
    forming: Mutex<Option<Arc<Round>>>,
    /// Held while a round runs, so the next round starts after it ended.
    running: tokio::sync::Mutex<()>,
}

#[derive(Default)]
pub(crate) struct PrincipalRounds(Mutex<BTreeSet<[u8; 32]>>);

pub(crate) struct PrincipalRound<'a> {
    principals: &'a Mutex<BTreeSet<[u8; 32]>>,
    principal: [u8; 32],
}

impl Drop for PrincipalRound<'_> {
    fn drop(&mut self) {
        self.principals.lock().unwrap_or_else(|error| error.into_inner()).remove(&self.principal);
    }
}

impl PrincipalRounds {
    pub(crate) fn enter(&self, principal: Option<[u8; 32]>) -> Result<Option<PrincipalRound<'_>>> {
        let Some(principal) = principal else { return Ok(None) };
        let mut principals = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if !principals.insert(principal) {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "This principal already holds a certification round for this database"));
        }
        Ok(Some(PrincipalRound { principals: &self.0, principal }))
    }

}

impl CertifiedRounds {
    pub fn new() -> Self { Self::default() }

    /// The certified head, with one outstanding Mark round per epoch-free principal.
    pub async fn certify_for(&self, reads: &ShardReads, principal: Option<[u8; 32]>) -> Result<Version> {
        match principal {
            Some(_) => reads.mark(Version(u64::MAX), principal).await,
            None => self.certify(reads).await,
        }
    }

    /// Ensures a specific cut is covered, sharing the principal bound with certified head reads.
    pub async fn mark_for(&self, reads: &ShardReads, through: Version, principal: Option<[u8; 32]>) -> Result<()> {
        if reads.placement.mark_w().unwrap_or(0) >= through.0 {
            return Ok(());
        }
        reads.mark(through, principal).await?;
        Ok(())
    }

    /// The version home certifies for the batch this call joins, through `reads`' readers' port to home.
    pub async fn certify(&self, reads: &ShardReads) -> Result<Version> {
        let round = {
            let mut forming = self.forming.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(forming.get_or_insert_with(|| Arc::new(Round::default())))
        };
        round.answer.get_or_init(|| async {
            let _turn = self.running.lock().await;
            {
                // The round starts here: a caller arriving from now on joins the next one.
                let mut forming = self.forming.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                if forming.as_ref().is_some_and(|formed| Arc::ptr_eq(formed, &round)) {
                    *forming = None;
                }
            }
            reads.certify().await
        }).await.clone()
    }
}

impl ShardReads {
    /// Asks home, through a reader's port, for a cut it certifies under its current tenure ([`ShardPort::certify_cut`](crate::ShardPort::certify_cut)).
    /// Home's own reader is asked where there is one. Refused Busy `rtdb.shard/incomplete` where no writer runs here to reach home through.
    pub async fn certify(&self) -> Result<Version> {
        let reader = self.readers.get(&ShardId::HOME).or_else(|| self.readers.values().next()).ok_or_else(|| not_running(ShardId::HOME))?;
        reader.certify_cut().await
    }

    /// A follower's pinned cut over the owners of `places`, at the cut one shared round of `rounds` certified (SHARD-v2 R49): every owner
    /// is waited complete through it and pinned there under the live floor, and every part is admitted under the one committed family
    /// mask the cut read ([`ShardReads::pin_cut`], SHARD-v2 R52). The certified version is never below an acknowledged decision, so the
    /// cut shows every one of them.
    pub async fn pin_certified_cut(&self, rounds: &CertifiedRounds, places: &BTreeSet<Place>) -> Result<PinnedCut> {
        let at = rounds.certify(self).await?;
        self.pin_cut_for(places, at).await
    }
}


#[cfg(test)]
mod tests {
    use super::PrincipalRounds;

    #[test]
    fn epoch_free_mark_rounds_are_bounded_by_principal_and_database() {
        let database = PrincipalRounds::default();
        let other_database = PrincipalRounds::default();
        let first = database.enter(Some([1; 32])).unwrap().unwrap();
        assert!(database.enter(Some([1; 32])).is_err());
        assert!(database.enter(Some([2; 32])).unwrap().is_some());
        assert!(other_database.enter(Some([1; 32])).unwrap().is_some());
        assert!(database.enter(None).unwrap().is_none());
        drop(first);
        assert!(database.enter(Some([1; 32])).unwrap().is_some());
    }
}
