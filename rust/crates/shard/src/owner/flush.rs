//! A shard's flush (SHARD-v1 §8 "Flush") and the `U` gate over its own log (SHARD-v2 §2).
//!
//! - [`ShardFlush`] is the seam a shard's flush runs behind: before a merge whose receiver is past the giver's tail,
//!   before a fork or a restore takes every shard from its roots, and when a shard's own frames exceed its `U`.
//! - [`UnpublishedGate`] is one shard's account of its own log: the bytes of its frames above its newest root. The
//!   shard flushes once they exceed `U`, as at N = 1, and no other shard's traffic enters the count (V10). Each shard,
//!   home included, owns its Logkeeper database, so there is no shared log to bound and nothing to refuse.
//!
//! At N = 1 none of it runs: the one stream's log is trimmed below its root as today.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::WriterEpoch;
use rtdb_value::{error::Result, coord::{Lsn, Version}, timestamp::Timestamp};

use crate::{Bound, FrameBatch, Forwarded, GrantAsk, Granted, Reopened, ShardWriter, StreamRound};

/// Flushes one shard writer into its own catalog (SHARD-v1 §8 "Flush").
#[async_trait::async_trait]
pub trait ShardFlush: Send + Sync {
    /// Flushes `writer`'s live index into its catalog, publishes the root and rebases `writer` on it.
    /// The caller checks whether the returned root covers its requested `through`.
    /// An unsettled fold can leave the root frontier below that version (X.33).
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot>;
}

/// One shard's own frames above its newest root, by log position of the shard's own database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unpublished {
    /// `U`, the bound on the shard's own frames above its root.
    limit: u64,
    /// The last log position the shard's newest root covers.
    through: Lsn,
    /// The bytes of each frame or batch above the root, entered at its last log position.
    frames: BTreeMap<Lsn, u64>,
}

impl Unpublished {
    /// The account of a log no root covers yet.
    pub fn new(limit: u64) -> Self { Self { limit, through: Lsn(0), frames: BTreeMap::new() } }

    /// Enters `bytes` bytes of frames whose last lies at `last`.
    pub fn appended(&mut self, last: Lsn, bytes: u64) {
        if last > self.through {
            self.frames.insert(last, bytes);
        }
    }

    /// Records that the shard's newest root covers its log through `through`. A root never moves back.
    pub fn rooted(&mut self, through: Lsn) {
        self.through = self.through.max(through);
        self.frames = self.frames.split_off(&Lsn(self.through.0.saturating_add(1)));
    }

    /// The bytes of the shard's own frames above its root.
    pub fn above(&self) -> u64 { self.frames.values().fold(0, |sum, bytes| sum.saturating_add(*bytes)) }

    /// Whether the shard's own frames above its root exceed `U`: the shard flushes.
    pub fn due(&self) -> bool { self.above() > self.limit }
}

/// A shard's port with its own-log account in front of it: every batch the shard submits is entered in the account once
/// it landed. Nothing is refused here.
pub struct UnpublishedGate<P: crate::OwnerPort + ?Sized> {
    port: Arc<P>,
    account: Mutex<Unpublished>,
}

/// The bytes of the frame's canonical log entry.
pub(crate) fn frame_bytes(record: &rtdb_format::log_record::Record, sections: &rtdb_history::Entry) -> u64 {
    rtdb_tx::log_entry::encode_continuing(record, sections).map_or(0, |bytes| bytes.len() as u64)
}

impl<P: crate::OwnerPort + ?Sized> UnpublishedGate<P> {
    pub fn new(port: Arc<P>, limit: u64) -> Self { Self { port, account: Mutex::new(Unpublished::new(limit)) } }

    /// The account as it stands.
    pub fn account(&self) -> Unpublished { self.lock().clone() }

    /// Records `root` as its shard's newest.
    pub fn rooted(&self, root: &ShardRoot) { self.lock().rooted(root.through); }

    /// Records that the shard's newest root covers its log through `through`.
    pub fn rooted_at(&self, through: Lsn) { self.lock().rooted(through); }

    /// Whether the shard's own frames above its root exceed `U`, so it flushes before more is admitted.
    pub fn must_flush(&self) -> bool { self.lock().due() }

    fn lock(&self) -> std::sync::MutexGuard<'_, Unpublished> {
        self.account.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[path = "../multi/flush_port.rs"]
mod coordination;

#[async_trait::async_trait]
impl<P: crate::OwnerPort + ?Sized> crate::OwnerPort for UnpublishedGate<P> {
    fn hold_gate(&self) -> Option<Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>> { self.port.hold_gate() }

    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let bytes = batch.frames.iter().map(|frame| frame_bytes(&frame.record, &frame.sections)).sum();
        let bound = self.port.submit(batch).await?;
        if let Some(bound) = bound.as_ref() {
            self.lock().appended(Lsn(bound.lsn.0), bytes);
        }
        Ok(bound)
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }

    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> { self.port.confirm_lease_epoch().await }

    async fn confirm_home_read(&self) -> Result<()> { self.port.confirm_home_read().await }

    fn witnessed_lower(&self) -> rtdb_value::timestamp::Timestamp { self.port.witnessed_lower() }

    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.port.stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.port.stage_automatic_expiries(edits).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&rtdb_fold_persisted::row_deadlines::ExpiryDeadline>) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.port.fired_automatic_expiries(through, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { self.port.next_automatic_expiry().await }

    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        self.port.custody_firing(custodian, interest, place).await
    }

    async fn keeper_lower(&self) -> Result<rtdb_value::timestamp::Timestamp> { self.port.keeper_lower().await }


    async fn order_turn(&self, ask: crate::TurnAsk<'_>) -> Result<crate::TurnOrder> { self.port.order_turn(ask).await }

    async fn check_turn(&self, ask: crate::TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> { self.port.check_turn(ask).await }

    async fn reserve(&self, ask: crate::ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.port.reserve(ask).await }

    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { self.port.finish_turn(ticket).await }

    async fn cut_time(&self, cut: Version) -> Result<Option<rtdb_value::timestamp::Timestamp>> { self.port.cut_time(cut).await }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shard_flushes_once_its_own_frames_above_its_root_exceed_u() {
        let mut account = Unpublished::new(100);
        account.appended(Lsn(1), 60);
        assert!(!account.due(), "60 bytes is under U");
        account.appended(Lsn(2), 60);
        assert!(account.due(), "120 bytes is over U");
        account.rooted(Lsn(1));
        assert_eq!(account.above(), 60, "the root covers the first frame only");
        assert!(!account.due());
        account.rooted(Lsn(2));
        assert_eq!(account.above(), 0);
    }

    #[test]
    fn a_root_never_moves_back_and_a_frame_below_it_counts_nothing() {
        let mut account = Unpublished::new(10);
        account.rooted(Lsn(5));
        account.rooted(Lsn(3));
        account.appended(Lsn(4), 100);
        assert_eq!(account.above(), 0, "a frame at or below the root is covered");
        account.appended(Lsn(6), 100);
        assert!(account.due());
    }
}
