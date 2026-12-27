//! The only ways in which history of this database leaves Logkeeper.
//!
//! Logkeeper destroys, and RTDB decides. A live log gives up a prefix below a [`TrimBasis`] that the archive accounts for
//! ([`DatabaseLog::trim_through`]). An ended one goes as a whole, once its ending is on record and nothing reads it any more
//! ([`DatabaseLog::dispose`]). A shred retires the keys alone, so an erase does not wait for a keeper that is away.
//!
//! Nothing here is final on its first answer. A receipt that still owes a segment is asked for again, by any node of the
//! domain, until it owes none.

use {logkeeper_proto::{
    Cause, Disposed, EndCause, Head, Owed, Predecessor, ReadResult, SegmentRef, ShredAttestation, StoreDestroyed, Trimmed,
    UnreadableProof, Versioned, WriteFailure, WriteResult,
}, logkeeper_contract::{Lsn, LogRef, NodeId, SegmentId}};
use rtdb_value::error::Result;

use crate::{AccountedHistory, KeeperTime, TrimBasis, WitnessedDeadline, log_address, settled_children::SettledChildren};

use super::{DatabaseLog, HistoryGivenUp};

#[path = "retirement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retirement_step;

/// The keys of a history that was given up are retired in both regions, and this is when nobody can still use one.
#[derive(Clone, Debug)]
#[must_use]
pub struct ShreddedHistory {
    attestation: ShredAttestation,
    unusable_from: WitnessedDeadline,
}

impl ShreddedHistory {
    pub fn attestation(&self) -> &ShredAttestation { &self.attestation }

    /// The attested time and [`ShredAttestation::LEASE`], and never less than the same lease after a round of the keepers'
    /// clocks that began once the keys were gone. An erase is told complete only from here on.
    pub fn unusable_from(&self) -> WitnessedDeadline { self.unusable_from }
}

/// Where one segment lies, as the chain names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSpan {
    pub segment: uuid::Uuid,
    pub base: u64,
    pub end: u64,
}

impl SegmentSpan {
    fn of(segment: &SegmentRef, end: Lsn) -> Self {
        Self { segment: uuid::Uuid::from_u128(segment.id.0), base: segment.genesis.base.0, end: end.0 }
    }
}

impl DatabaseLog {
    /// Refuses a log whose head reads go through a restore's staged head. That one can still be given up.
    pub(super) fn require_public_head(&self) -> ReadResult<()> {
        if retirement_step::head_is_public(self.restore_turn().is_some()) { Ok(()) } else { Err(Cause::InvalidBasis) }
    }

    /// Gives up the history of this live log at or below `through`: the keys of its segments first, then their copies. Attempts
    /// that lost their compare-and-set go too. Repeat it until [`logkeeper_proto::Retirement::is_complete`].
    ///
    /// `basis` lets the records go below a stored root that the register selects, and `accounted` says that the archive has
    /// whatever anybody can still ask of them. Logkeeper reads the public head and refuses [`Cause::Needed`] where it still
    /// needs one of the segments.
    pub async fn trim_through(&self, basis: &TrimBasis, accounted: &AccountedHistory, through: Lsn) -> WriteResult<Trimmed> {
        self.require_public_head()?;
        let log = self.log_ref();
        if !retirement_step::may_trim(basis.covers(&log, through), accounted.covers(self.database(), through)) {
            return Err(Cause::InvalidBasis.into());
        }
        let trimmed = self.view.maintenance.trim_through(&log, through, basis.named()).await?;
        if !trimmed.retirement.log_ref.same_log(&log) || trimmed.through != through { return Err(Cause::Corrupted.into()); }
        Ok(trimmed)
    }

    /// Retires the keys of every record at or below `through` and asks no keeper. The log itself must rest on a checkpoint
    /// at or above `through`, and no segment may reach across it. `None` where it does not yet: then the keys go with
    /// [`Self::trim_through`], or the writer rolls first.
    pub async fn shred_through(&self, basis: &TrimBasis, accounted: &AccountedHistory, through: Lsn) -> Result<Option<ShreddedHistory>> {
        self.require_public_head().map_err(crate::log_error)?;
        let log = self.log_ref();
        if !retirement_step::may_trim(basis.covers(&log, through), accounted.covers(self.database(), through)) {
            return Err(crate::log_error(Cause::InvalidBasis));
        }
        match self.view.maintenance.shred_through(&log, through).await {
            Ok(shred) => self.shredded(shred, through).await.map(Some),
            Err(WriteFailure::Definite(Cause::Needed { .. })) => Ok(None),
            Err(error) => Err(crate::write_error(error)),
        }
    }

    /// Erases this ended log: every segment and every attempt. Repeat it until
    /// [`logkeeper_proto::Retirement::is_complete`].
    ///
    /// `given_up` is the stored record that nothing holds the database, and `children` that no successor reads its log. Both
    /// are read before the first key goes, because an ended log can still serve its history. [`Cause::Busy`] where the head
    /// does not show that very end yet.
    pub async fn dispose(&self, given_up: &HistoryGivenUp, children: &SettledChildren) -> WriteResult<Disposed> {
        self.require_ended_as(given_up, children).await?;
        self.dispose_log().await
    }

    /// Retires every key of this ended log and asks no keeper, under the same evidence as [`Self::dispose`].
    pub async fn shred_ended(&self, given_up: &HistoryGivenUp, children: &SettledChildren) -> Result<ShreddedHistory> {
        self.require_ended_as(given_up, children).await.map_err(crate::log_error)?;
        let shred = self.view.maintenance.shred_ended(&self.log_ref()).await.map_err(crate::write_error)?;
        self.shredded(shred, given_up.end()).await
    }

    /// [`Self::dispose`] for one of the two logs that `node` kept for itself. The row that says that the node has ended is the
    /// record of its drop, and nobody but the node ever read them.
    pub async fn dispose_node_log(&self, node: NodeId) -> Result<Disposed> {
        self.require_ended_own_log(node)?;
        self.require_public_head().map_err(crate::log_error)?;
        self.dispose_log().await.map_err(crate::write_error)
    }

    async fn dispose_log(&self) -> WriteResult<Disposed> {
        let log = self.log_ref();
        let disposed = self.view.maintenance.dispose_log(&log).await?;
        if !disposed.retirement.log_ref.same_log(&log) { return Err(Cause::Corrupted.into()); }
        Ok(disposed)
    }

    /// Proves that no record from `from` to `through` can be read again. [`Cause::Needed`] where a store showed a copy whose key
    /// is still there, and [`Cause::Unreachable`] where one gave no answer. Neither is a proof of the opposite. `words` are
    /// an operator's signed words about destroyed stores, beside the ones that [`Self::attest_store_destroyed`] recorded.
    pub async fn certify_unreadable(&self, from: Lsn, through: Lsn, words: &[StoreDestroyed]) -> ReadResult<UnreadableProof> {
        let log = self.log_ref();
        let proof = self.view.maintenance.certify_unreadable(&log, from..=through, words).await?;
        if !proof.covers(&log, from, through) { return Err(Cause::Corrupted); }
        Ok(proof)
    }

    /// Records an operator's signed word that a keeper's store was destroyed, for every log of the cell.
    pub async fn attest_store_destroyed(&self, word: &StoreDestroyed) -> WriteResult<()> {
        self.view.maintenance.attest_store_destroyed(word).await
    }

    /// The keepers' clocks are asked after the keys are gone, so a node whose own clock is behind promises nothing early.
    async fn shredded(&self, attestation: ShredAttestation, through: Lsn) -> Result<ShreddedHistory> {
        if !attestation.covers(&self.log_ref(), through) || !attestation.verify(self.verifier.now()) {
            return Err(crate::log_error(Cause::Corrupted));
        }
        let unusable_from = self.unusable_from(attestation.at_ms()).await?;
        Ok(ShreddedHistory { attestation, unusable_from })
    }

    /// From when nobody can use a key that `trimmed` retired, or `None` while it owes one. A receipt that owes nothing but
    /// stores says that every key is gone: each segment loses its key before a keeper is asked.
    pub async fn trimmed_keys_unusable_from(&self, trimmed: &Trimmed) -> Result<Option<WitnessedDeadline>> {
        if !trimmed.retirement.log_ref.same_log(&self.log_ref()) { return Err(crate::log_error(Cause::InvalidBasis)); }
        if trimmed.retirement.owed.iter().any(|owed| matches!(owed.why, Owed::Key(_))) { return Ok(None); }
        self.unusable_from(trimmed.retirement.at_ms).await.map(Some)
    }

    async fn unusable_from(&self, retired_at_ms: u64) -> Result<WitnessedDeadline> {
        let lease = u64::try_from(ShredAttestation::LEASE.as_micros()).map_err(|_| crate::log_error(Cause::Exhausted))?;
        let attested = retirement_step::lease_end(retired_at_ms, lease).ok_or_else(|| crate::log_error(Cause::Exhausted))?;
        let witnessed = WitnessedDeadline::after_segment_key(KeeperTime::new(self).witness().await?)?;
        Ok(witnessed.max(WitnessedDeadline::from_micros(attested)))
    }

    async fn require_ended_as(&self, given_up: &HistoryGivenUp, children: &SettledChildren) -> ReadResult<()> {
        self.require_public_head()?;
        if given_up.db() != self.database() { return Err(Cause::InvalidBasis); }
        let head = self.head().await?;
        self.check_head(&head.value)?;
        let end = match &head.value {
            Head::Ended { cut, .. } => Some(cut.through.0),
            Head::Open { .. } | Head::Sealed { .. } => None,
        };
        match retirement_step::ended_as(end, given_up.end().0, children.settles(self.database(), &head)) {
            retirement_step::Ending::Same => Ok(()),
            retirement_step::Ending::NotYet => Err(Cause::Busy),
            retirement_step::Ending::Other => Err(Cause::InvalidBasis),
        }
    }

    /// The segments that end above `above` and at or below `through`, newest first. The first of them ends where a trim at
    /// `through` stops, and the caller names the copies of all in the recovery history before Logkeeper forgets them.
    ///
    /// Logkeeper keeps a segment on record until it is gone, so a chain that breaks above `above` is refused and nothing is left
    /// behind unnamed.
    pub async fn ended_segments(&self, above: Lsn, through: Lsn) -> Result<Vec<(SegmentRef, Lsn)>> {
        self.require_public_head().map_err(crate::log_error)?;
        let head = self.head().await.map_err(crate::log_error)?;
        self.check_head(&head.value).map_err(crate::log_error)?;
        self.ended_from(&head, above, through).await.map_err(crate::log_error)
    }

    /// The places of [`Self::ended_segments`], by which their copies are named.
    pub async fn ended_spans(&self, above: Lsn, through: Lsn) -> Result<Vec<SegmentSpan>> {
        Ok(self.ended_segments(above, through).await?.iter().map(|(segment, end)| SegmentSpan::of(segment, *end)).collect())
    }

    /// Whether this cell copies sealed segments to the recovery history.
    pub fn ships_history(&self) -> bool { self.recovery.is_some() }

    /// The segments above `above` that can have a copy in the recovery history, of the log that ended as `given_up` records, or
    /// `None` while its head does not show that end yet. The lost segment of a declared loss is not among them: no successor fenced it, so nothing of it was shipped.
    pub async fn given_up_segments(
        &self, given_up: &HistoryGivenUp, children: &SettledChildren, above: Lsn,
    ) -> Result<Option<Vec<SegmentSpan>>> {
        match self.require_ended_as(given_up, children).await {
            Ok(()) if self.recovery.is_none() => Ok(Some(Vec::new())),
            Ok(()) => self.ended_spans(above, given_up.end()).await.map(Some),
            Err(Cause::Busy) => Ok(None),
            Err(error) => Err(crate::log_error(error)),
        }
    }

    async fn ended_from(&self, head: &Versioned<Head>, above: Lsn, through: Lsn) -> ReadResult<Vec<(SegmentRef, Lsn)>> {
        let mut ended = Vec::new();
        let mut at = self.newest_segment(head, above).await?;
        while let Some((segment, end)) = at {
            let below = match &segment.genesis.predecessor {
                Predecessor::Segment { id, end, .. } => self.segment_below(segment.log_ref(), *id, *end, above).await?,
                Predecessor::Checkpoint(checkpoint) if log_address::names(&checkpoint.log_ref, &self.db) => {
                    let header = checkpoint.genesis();
                    self.segment_below(&header.log_ref, header.id(), checkpoint.through, above).await?
                }
                Predecessor::Checkpoint(_) | Predecessor::Empty { .. } => None,
            };
            if let Some(end) = end && retirement_step::in_cut(end.0, above.0, through.0) { ended.push((segment, end)); }
            at = below;
        }
        Ok(ended)
    }

    /// The segment that `head` stands on, and where it ends if it does.
    async fn newest_segment(&self, head: &Versioned<Head>, above: Lsn) -> ReadResult<Option<(SegmentRef, Option<Lsn>)>> {
        match &head.value {
            Head::Open { genesis, .. } => Ok(Some((SegmentRef::new(genesis.clone()), None))),
            Head::Ended { cut, cause: EndCause::Closed { last: Some(last), .. } } =>
                Ok(Some((SegmentRef::new((**last).clone()), Some(cut.through)))),
            // No successor fenced it, so nothing of it was shipped.
            Head::Ended { cause: EndCause::Lost { .. }, .. } => Ok(self.lost_segment(head).await?.map(|lost| (lost, None))),
            Head::Sealed { .. } | Head::Ended { .. } => match head.value.checkpoint() {
                Some(checkpoint) if log_address::names(&checkpoint.log_ref, &self.db) => {
                    let header = checkpoint.genesis();
                    self.segment_below(&header.log_ref, header.id(), checkpoint.through, above).await
                }
                Some(_) | None => Ok(None),
            },
        }
    }

    /// `None` once the walk is at or below `above`, where the segments are gone.
    async fn segment_below(
        &self, log: &LogRef, id: SegmentId, end: Lsn, above: Lsn,
    ) -> ReadResult<Option<(SegmentRef, Option<Lsn>)>> {
        if end <= above { return Ok(None); }
        let segment = self.recorded_segment(log, id).await?.ok_or(Cause::Needed { through: end })?;
        Ok(Some((segment, Some(end))))
    }

    /// The segment `id` on Logkeeper's own record of this log, which asks no keeper. `None` once a trim or a disposal finished
    /// it. Being on record is no sign that its records are there.
    pub(crate) async fn recorded_segment(&self, log: &LogRef, id: SegmentId) -> ReadResult<Option<SegmentRef>> {
        if !log.same_log(&self.log_ref()) { return Err(Cause::InvalidBasis); }
        match self.segments().recorded_genesis(log, id).await? {
            Some(segment) if segment.id != id || !segment.consistent() || !segment.log_ref().same_log(log)
                || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()) => Err(Cause::Corrupted),
            recorded => Ok(recorded),
        }
    }

    /// Whether the pool of this handle still has something of the log: the head, or a segment on Logkeeper's own record that the
    /// pool wrote. No keeper is asked. A head that is missing is an error, because a database that left the pool had one.
    ///
    /// The head goes first. Once it is another pool's, no attempt of this one can be installed any more.
    pub async fn is_on_record_here(&self) -> ReadResult<bool> {
        self.require_public_head()?;
        let head = self.head().await?;
        self.check_head(&head.value)?;
        if retirement_step::stands_here(self.holds_pool(&head), matches!(&head.value, Head::Ended { .. })) { return Ok(true); }
        let registers = self.scoped_heads().ok_or(Cause::InvalidBasis)?;
        let here = log_address::group_id(&self.db.pool);
        Ok(registers.segments_on_record(&self.log_ref()).await?.entries().iter().any(|entry| entry.owner == here))
    }

    /// Retires one bounded window of the recovery history's copy of `span`. `true` once nothing of it is left, and at once where
    /// this cell ships none.
    pub async fn retire_shipped(&self, span: SegmentSpan) -> Result<bool> {
        match &self.recovery {
            Some(recovery) => recovery.retire(&self.log_ref(), SegmentId(span.segment.as_u128()), Lsn(span.base), Lsn(span.end)).await,
            None => Ok(true),
        }
    }
}
