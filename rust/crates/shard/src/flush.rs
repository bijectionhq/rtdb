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
use rtdb_value::schema::Schema;
use rtdb_value::coord::WriterEpoch;
use rtdb_value::{error::Result, coord::{Lsn, Version}};

use super::{Bound, FrameBatch, Forwarded, GrantAsk, Granted, Registration, Reopened, ShardPort, ShardWriter, StreamRound};

/// Flushes one shard writer into its own catalog (SHARD-v1 §8 "Flush").
#[async_trait::async_trait]
pub trait ShardFlush: Send + Sync {
    /// Flushes `writer`'s live index through at least the version `through` into its catalog, named under its catalog
    /// id with its places' level-0 parts, publishes the root, rebases `writer` on it, and returns the root as the root
    /// of roots lists it: its frontier at or above `through`, and the log position its replay resumes after.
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
pub struct UnpublishedGate {
    port: Arc<dyn ShardPort>,
    account: Mutex<Unpublished>,
}

/// The bytes a frame of `record` and `sections` counts: the larger of its two encodings.
pub(super) fn frame_bytes(record: &rtdb_format::log_record::Record, sections: &rtdb_history::Entry) -> u64 {
    let record_bytes = record.encode().map_or(0, |bytes| bytes.len() as u64);
    let section_bytes = sections.encode().map_or(0, |bytes| bytes.len() as u64);
    record_bytes.max(section_bytes)
}

impl UnpublishedGate {
    pub fn new(port: Arc<dyn ShardPort>, limit: u64) -> Self { Self { port, account: Mutex::new(Unpublished::new(limit)) } }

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

#[async_trait::async_trait]
impl ShardPort for UnpublishedGate {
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

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }

    fn witnessed_lower(&self) -> rtdb_value::timestamp::Timestamp { self.port.witnessed_lower() }

    /// Forwarded, so the slots a handoff carries reach the database the port appends to (SHARD-v2 R12).
    async fn adopt_slots(&self, moved: &super::MovedPlaces, slots: super::DeadlineSlots) -> Result<()> { self.port.adopt_slots(moved, slots).await }

    async fn adopt_expiries(&self, moved: &super::MovedPlaces, expiries: super::HandedExpiries) -> Result<()> {
        self.port.adopt_expiries(moved, expiries).await
    }

    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.port.stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.port.stage_automatic_expiries(edits).await
    }

    /// Forwarded, so a handoff's enrollments, and a restore's reading and rewinding of the reaction custody, reach the database
    /// the port appends to (SHARD-v2 R73, R60 §4).
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        self.port.adopt_reaction_enrollments(enrollments).await
    }

    async fn reaction_restore_basis(&self, cut: rtdb_value::coord::Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.port.reaction_restore_basis(cut).await
    }

    async fn restore_reactions(
        &self, cut: rtdb_value::coord::Version, cap: rtdb_value::timestamp::Timestamp, marker: rtdb_value::coord::Version, shard: ShardId,
    ) -> Result<()> {
        self.port.restore_reactions(cut, cap, marker, shard).await
    }

    async fn fired_automatic_expiries(&self, through: i64, limit: std::num::NonZeroUsize) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.port.fired_automatic_expiries(through, limit).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<i64>> { self.port.next_automatic_expiry().await }

    /// Forwarded, so a coordinator behind the gate places a cursor's guard at the custody slot holding its firing (SHARD-v2 R73).
    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { self.port.reaction_enrollments().await }

    async fn moved_slots(&self, moved: &super::MovedPlaces) -> Result<super::DeadlineSlots> { self.port.moved_slots(moved).await }

    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        self.port.custody_firing(custodian, interest, place).await
    }

    async fn keeper_lower(&self) -> Result<rtdb_value::timestamp::Timestamp> { self.port.keeper_lower().await }

    async fn mark(&self, through: Version) -> Result<Version> { self.port.mark(through).await }

    async fn register(&self, held: Option<u64>) -> Result<Registration> { self.port.register(held).await }

    async fn take_read_lease(&self, shards: std::collections::BTreeSet<ShardId>, at: Version) -> Result<super::port::ReadLeaseGrant> {
        self.port.take_read_lease(shards, at).await
    }

    async fn renew_read_lease(&self, id: u64) -> Result<super::port::ReadLeaseGrant> { self.port.renew_read_lease(id).await }


    async fn order_turn(&self, ask: super::port::TurnAsk<'_>) -> Result<super::TurnOrder> { self.port.order_turn(ask).await }

    async fn check_turn(&self, ask: super::port::TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> { self.port.check_turn(ask).await }

    async fn reserve(&self, ask: super::port::ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.port.reserve(ask).await }

    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { self.port.finish_turn(ticket).await }

    async fn release_read_lease(&self, id: u64) -> Result<()> { self.port.release_read_lease(id).await }

    async fn cut_time(&self, cut: Version) -> Result<Option<rtdb_value::timestamp::Timestamp>> { self.port.cut_time(cut).await }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }

    async fn grant_xact(&self, ask: super::XactAsk) -> Result<Granted> { self.port.grant_xact(ask).await }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.port.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<super::XactEnd> { self.port.xact_end(v).await }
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
