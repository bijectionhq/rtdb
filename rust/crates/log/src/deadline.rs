use logkeeper_contract::{Digest32, EndCause, Head, Lsn, ReadResult, Record, Refusal, SealSends, SegmentReads, Versioned, WriteResult, plain_root};
use rtdb_domain::placement::DbRef;
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;

use crate::{DatabaseLog, head_annex::HeadAnnex, staged::Staged};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use append_step::{Cancelling, Reserving};
use step::{Placed, Step};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowDeadlineRoots {
    pub slots: Option<Digest32>,
    pub fired: Option<Digest32>,
}

/// The history a database still answers from while an erase of it is reviewed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeptHistory {
    /// The oldest root it keeps. No restore selects a version below it.
    pub oldest: rtdb_value::coord::Version,
    /// The version at or above which every kept root reflects the erase.
    pub erased: rtdb_value::coord::Version,
}

/// What is left of the copies a database's ended row deadlines made.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use = "a copy that is left keeps its erase owed"]
pub enum EndedCopies {
    Cleared,
    /// A copy is still stored. A later review finds the rest.
    Stored,
    /// The copies are gone, and the live expiry index still names rows that the erase reached, each here with the end that it
    /// is named at. A row may stay named at the end of a version that is left. Any other end holds the erase. Where nothing
    /// tells which rows the erase reached, it is one entry of the index.
    Named { ends: std::collections::BTreeSet<(rtdb_history::row_deadline::RowAddress, i64)> },
}

/// What a review of a database's ended row deadlines left.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewedCopies {
    pub left: EndedCopies,
    /// The stored roots of the deadline index that this review had to delete and could not open. They name no row, so they
    /// hold no erase, and an operator is told of each.
    pub damaged: std::collections::BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowDeadlineAppend {
    at: Lsn,
    commitment: Digest32,
    next: RowDeadlineRoots,
}

impl RowDeadlineAppend {
    pub fn new(at: Lsn, commitment: Digest32, next: RowDeadlineRoots) -> Option<Self> {
        append_step::names_group(at.0, append_step::is_stated(&commitment)).then_some(Self { at, commitment, next })
    }

    pub fn at(self) -> Lsn { self.at }

    /// Binds the resulting roots to the whole atomic keeper append.
    pub fn for_group(records: &[(Lsn, Record)], next: RowDeadlineRoots) -> Option<Self> {
        let &(last, _) = records.last()?;
        let (first, record) = records.first()?;
        let commitment = if append_step::commits_alone(records.len()) {
            record.plain_commit
        } else {
            plain_root(*first, records.iter().map(|(_, record)| record.plain_commit))?
        };
        Self::new(last, commitment, next)
    }

    pub fn commitment(self) -> Digest32 { self.commitment }

    pub fn next(self) -> RowDeadlineRoots { self.next }
}

/// A database that nothing reads again, so its whole deadline index can go. It is built from a record of that and never from
/// a head: a database with no head yet can be a birth that staged its pages, and an End can keep a root that a restore or a
/// successor still reads.
///
/// ```compile_fail
/// let unread = rtdb_log::deadline::UnreadHead { database: uuid::Uuid::nil() };
/// ```
#[derive(Clone, Copy, Debug)]
pub struct UnreadHead {
    database: uuid::Uuid,
}

impl UnreadHead {
    /// The database was dropped, or it was retired before its birth.
    pub fn of_ended(ended: &crate::ended::LogEnded) -> Self { Self { database: ended.db() } }

    /// The disposal of `database` is settled, or its declared loss released its roots, and the leases of its writer end by
    /// `leases`. `None` until the last write of that writer can no longer land, so a listing under this value finds every
    /// copy. Lean `RTDB.Erase.MovedCopies.a_listing_after_the_wait_finds_the_last_copy`.
    pub fn of_settled(database: uuid::Uuid, leases: crate::WitnessedDeadline, now: crate::Witnessed) -> Option<Self> {
        leases.after_late_writes().filter(|landed| landed.judge(now) == crate::DeadlineVerdict::Past).map(|_| Self { database })
    }

    pub fn database(self) -> uuid::Uuid { self.database }
}

/// Why a review may take stored deadline copies.
#[derive(Clone, Copy, Debug)]
pub enum CopyBasis<P> {
    /// The database still answers from this history. `P` names the places of the rows that its erase ended.
    Kept(KeptHistory, P),
    /// Nothing reads the database again.
    Unread(UnreadHead),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowDeadlineHead {
    Open(RowDeadlineRoots),
    Frozen { through: Lsn, fired: Option<Digest32> },
    Gone,
}

impl RowDeadlineHead {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        if annex.has_pending_row_deadline_append() { return Err(Refusal::Busy); }
        Ok(Self::at_head(&head.value, annex.row_deadlines))
    }

    fn at_head(head: &Head, roots: RowDeadlineRoots) -> Self {
        let end = match head {
            Head::Ended { cut, cause: EndCause::Closed { .. } } => Some((cut.through.0, false)),
            Head::Ended { cut, cause: EndCause::Lost { .. } } => Some((cut.through.0, true)),
            Head::Open { .. } | Head::Sealed { .. } => None,
        };
        match pending::stands(end) {
            pending::Stands::Open => Self::Open(roots),
            pending::Stands::Frozen(end) => Self::Frozen { through: Lsn(end), fired: roots.fired },
            pending::Stands::Gone => Self::Gone,
        }
    }
}

/// New roots with the roots that they were computed from.
pub type RootsStep = Step<RowDeadlineRoots>;

/// The end of `step`, if it began at `decided`, the roots of a head whose pending append is decided.
pub(crate) fn step_over(step: RootsStep, decided: RowDeadlineRoots) -> Option<RowDeadlineRoots> {
    match step.over(decided, false) {
        Placed::Names(next) => Some(next),
        Placed::Undecided | Placed::Elsewhere => None,
    }
}

/// The deadline roots that a head names, or a step away from them ([`HeadRoots::step`]). It is published over that head only,
/// and only if the head names the roots that the step began at.
pub type HeadRoots = Staged<Versioned<Head>, RootsStep>;

impl HeadRoots {
    /// The roots in the annex of `head`. A pending append is not looked at: a publication over it is refused.
    pub fn of(head: Versioned<Head>) -> Result<Self, Refusal> {
        let roots = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?.row_deadlines;
        Ok(Self::read(head, Step::same(roots)))
    }

    /// The roots to publish.
    pub fn roots(&self) -> RowDeadlineRoots { self.value().to() }

    /// `to`, computed from the roots `from`.
    pub fn step(self, from: RowDeadlineRoots, to: RowDeadlineRoots) -> Self { self.with(Step::new(from, to)) }

    /// `next`, for tests that make their roots by hand.
    #[cfg(any(test, feature = "test-fixtures"))]
    fn to(self, next: RowDeadlineRoots) -> Self {
        let from = self.roots();
        self.step(from, next)
    }
}

impl DatabaseLog {
    /// Commits already durable index roots over the head that they were staged over. Roots that nothing changed move the head
    /// only. The exact head version fences publication against terminal seals.
    pub async fn publish_head_roots(&self, staged: HeadRoots) -> WriteResult<Versioned<Head>> {
        let (observed, step) = staged.into_parts();
        self.check_head(&observed.value)?;
        self.require_not_moving(&observed).await?;
        if matches!(observed.value, Head::Ended { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut open = self.open_annex(observed).await?;
        let annex = open.value_mut();
        annex.row_deadlines = match step.over(annex.row_deadlines, annex.row_deadline_append.is_some()) {
            Placed::Names(next) => next,
            Placed::Undecided => return Err(Refusal::Busy.into()),
            Placed::Elsewhere => return Err(Refusal::InvalidBasis.into()),
        };
        self.update_annex(open).await
    }

    /// Commits the row-deadline firing into the head annex via the same head CAS.
    pub async fn publish_fired_roots(&self, staged: HeadRoots) -> WriteResult<Versioned<Head>> {
        let (observed, next) = (staged.over(), staged.roots());
        self.require_not_moving(observed).await?;
        if matches!(observed.value, Head::Ended { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed.clone()) }.into());
        }
        let current = self.read_annex(observed).await?.row_deadlines;
        if !step::fires(next.fired.is_some(), next.fired == current.fired, next.slots == current.slots) {
            return Err(Refusal::InvalidBasis.into());
        }
        self.publish_head_roots(staged).await
    }

    /// Publishes `next` over `observed`, for tests that prepare a head by hand.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn compare_row_deadline_roots(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.publish_head_roots(HeadRoots::of(observed)?.to(next)).await
    }

    /// Publishes the fire `next` over `observed`, for tests that prepare a head by hand.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn publish_row_deadline_fire(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.publish_fired_roots(HeadRoots::of(observed)?.to(next)).await
    }

    /// Reserves the exact atomic group that decides the row-deadline transitions before sending it to the keepers.
    pub async fn reserve_row_deadline_append(
        &self, observed: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        match &observed.value {
            Head::Ended { .. } => return Err(Refusal::Ended { current: Box::new(observed) }.into()),
            Head::Sealed { .. } => return Err(Refusal::NotWriter.into()),
            Head::Open { genesis, .. } if !append_step::within_segment(append.at.0, genesis.base.0) => return Err(Refusal::InvalidBasis.into()),
            Head::Open { .. } => {}
        }
        let mut open = self.open_annex(observed).await?;
        match append_step::reserving(open.value().row_deadline_append.map(|held| held == append)) {
            Reserving::Holds => return Ok(open.into_parts().0),
            Reserving::Waits => return Err(Refusal::Busy.into()),
            Reserving::Takes => open.value_mut().row_deadline_append = Some(append),
        }
        self.update_annex(open).await
    }

    /// Takes back the reservation of an append that no keeper holds. Another write of the head is retried over the head it
    /// left, and an unknown send is settled by a read: a head that reserves nothing owes no cancellation. A reservation left
    /// behind would keep its writer from recovering on this segment, because the log never says what its position holds.
    pub async fn cancel_unwritten_row_deadline_append(&self, observed: Versioned<Head>, append: RowDeadlineAppend) -> WriteResult<Versioned<Head>> {
        let mut sends = SealSends::default();
        let cancelled = self.cancel_unwritten_over(&mut sends, observed, append).await;
        cancelled.map_err(|error| sends.conclude(error))
    }

    async fn cancel_unwritten_over(
        &self, sends: &mut SealSends, observed: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Versioned<Head>> {
        let mut head = observed;
        for _ in 0..crate::database_scope::MAX_ANNEX_RETRY {
            if let Some(cancelled) = self.cancel_over_head(sends, head, append).await? { return Ok(cancelled); }
            head = self.observe_head().await?.into_head();
        }
        Err(Refusal::Busy.into())
    }

    /// The head without the reservation of `append`, or none where another write of the head came first.
    async fn cancel_over_head(
        &self, sends: &mut SealSends, head: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Option<Versioned<Head>>> {
        if !matches!(head.value, Head::Open { .. }) { return Err(Refusal::InvalidBasis.into()); }
        let mut open = self.open_annex(head).await?;
        match append_step::cancelling(open.value().row_deadline_append.map(|held| held == append)) {
            Cancelling::Nothing => return Ok(Some(open.into_parts().0)),
            Cancelling::Other => return Err(Refusal::InvalidBasis.into()),
            Cancelling::Clears => open.value_mut().row_deadline_append = None,
        }
        self.resend_annex(sends, open).await
    }

    /// Selects the index roots from the exact append. A sealed head can resolve its frozen index without a new CAS.
    pub async fn read_row_deadline_head(&self, observed: &Versioned<Head>) -> ReadResult<RowDeadlineHead> {
        self.check_head(&observed.value)?;
        let annex = self.read_annex(observed).await?;
        let roots = self.roots_decided_at(&observed.value, &annex).await?;
        Ok(RowDeadlineHead::at_head(&observed.value, roots))
    }

    /// The deadline roots that `observed` names or can come to name: its own, and those its pending append reserved. A
    /// writer and a restore reserve before they tell the pool of a deadline, so an event in none of these roots belongs to
    /// no publication in progress. Empty for an ended head.
    pub async fn nameable_row_deadline_roots(&self, observed: &Versioned<Head>) -> ReadResult<Vec<RowDeadlineRoots>> {
        self.check_head(&observed.value)?;
        let ended = matches!(observed.value, Head::Ended { .. });
        if ended { return Ok(Vec::new()); }
        let annex = self.read_annex(observed).await?;
        let append = annex.row_deadline_append;
        match pending::nameable(ended, append.is_some(), annex.has_pending_row_deadline_append()) {
            pending::Nameable::Nothing => Ok(Vec::new()),
            pending::Nameable::Current => Ok(vec![annex.row_deadlines]),
            pending::Nameable::CurrentAndReserved =>
                Ok(std::iter::once(annex.row_deadlines).chain(append.map(|append| append.next)).collect()),
            pending::Nameable::NotNow => Err(Refusal::Busy),
        }
    }

    /// Historical slot evidence for a fork, including at a retained terminal cut.
    pub async fn retained_deadline_slots(&self, observed: &Versioned<Head>) -> ReadResult<Option<Digest32>> {
        self.check_head(&observed.value)?;
        let annex = self.read_annex(observed).await?;
        if let Some(slots) = annex.retained_deadline_slots {
            return Ok(Some(slots));
        }
        Ok(self.roots_decided_at(&observed.value, &annex).await?.slots)
    }

    /// The slots that the successor of a declared loss takes, where `durable` is the last position of this database's own
    /// log that its durable point covers. The lost segment is never read, since it may never come back.
    pub async fn lost_deadline_slots(&self, observed: &Versioned<Head>, durable: Option<Lsn>) -> ReadResult<Option<Digest32>> {
        self.check_head(&observed.value)?;
        let annex = self.read_annex(observed).await?;
        Ok(self.lost_roots(&observed.value, &annex, durable).await?.slots)
    }

    pub async fn settle_row_deadline_append(&self, observed: Versioned<Head>) -> WriteResult<Versioned<Head>> {
        self.settle_row_deadline_reservation(observed, None).await
    }

    /// Settles the writer's acknowledged reservation even if its commit beacon is still in flight.
    pub async fn settle_acknowledged_row_deadline_append(
        &self, observed: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Versioned<Head>> {
        self.settle_row_deadline_reservation(observed, Some(append)).await
    }

    async fn settle_row_deadline_reservation(
        &self, observed: Versioned<Head>, acknowledged: Option<RowDeadlineAppend>,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        self.require_not_moving(&observed).await?;
        if matches!(observed.value, Head::Ended { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut open = self.open_annex(observed).await?;
        let Some(reserved) = open.value().row_deadline_append else { return Ok(open.into_parts().0) };
        let decided = self.settled_roots(&open.over().value, open.value(), acknowledged == Some(reserved)).await?;
        let annex = open.value_mut();
        annex.row_deadlines = decided;
        annex.row_deadline_append = None;
        self.update_annex(open).await
    }

    /// The decided roots, asked for again while the commit of an acknowledged append is still in flight.
    async fn settled_roots(&self, head: &Head, annex: &HeadAnnex, acknowledged: bool) -> ReadResult<RowDeadlineRoots> {
        let mut backoff = crate::retry::Backoff::new();
        loop {
            let decided = self.roots_decided_at(head, annex).await;
            let uncommitted = matches!(decided, Err(Refusal::Uncommitted { .. }));
            if !append_step::awaits_commit(uncommitted, acknowledged) || !backoff.pause(self.monotonic.as_ref()).await {
                return decided;
            }
        }
    }

    /// The deadline roots of `head`, whose pending append is decided against the end of its log.
    async fn roots_decided_at(&self, head: &Head, annex: &HeadAnnex) -> ReadResult<RowDeadlineRoots> {
        let through = deadline_w35_step::is_closed(matches!(head, Head::Open { .. })).then(|| head.recorded());
        decided_row_deadline_roots(
            self.segments().as_ref(), &self.db, head, through, annex, self.verifier.now().replication(),
        ).await
    }
}

/// Whether the reservation names a position that the segment beginning at `base` can hold.
pub(crate) fn reserved_within(append: RowDeadlineAppend, base: Lsn) -> bool { append_step::within_segment(append.at.0, base.0) }

pub(crate) async fn decided_row_deadline_roots(
    segments: &dyn SegmentReads, db: &DbRef,
    head: &Head, through: Option<Lsn>, annex: &HeadAnnex, replication: logkeeper_contract::Replication,
) -> ReadResult<RowDeadlineRoots> {
    let Some(append) = annex.row_deadline_append else { return Ok(annex.row_deadlines) };
    if pending::ends_below(append.at.0, through.map(|end| end.0)) {
        return Ok(annex.row_deadlines);
    }
    let (segment, segment_end) = match crate::database_scope::resolve_history_holding(segments, &crate::log_address::log_ref(db), head, append.at).await? {
        crate::HistoryHolding::Segment { segment, end } => (segment, end),
        crate::HistoryHolding::Released(_) => return Err(Refusal::Busy),
        crate::HistoryHolding::Lost(loss) => return Err(loss.into_refusal()),
    };
    let batch = read_reserved_batch(segments, &segment, append.at, segment_end).await?;
    let (last, commitment) = reserved_seal(&segment, segment_end, &batch, append.at, replication)?;
    Ok(match pending::after_read(append.at.0, last.0, commitment == append.commitment) {
        pending::Roots::Reserved => append.next,
        pending::Roots::Current => annex.row_deadlines,
    })
}

async fn read_reserved_batch(
    segments: &dyn SegmentReads, segment: &logkeeper_contract::SegmentRef, at: Lsn, segment_end: Option<Lsn>,
) -> ReadResult<logkeeper_contract::PlainBatch> {
    let batch = match segments.plain_batch(segment, at).await {
        Ok(batch) => batch,
        Err(refusal) => match crate::database_scope::classify_read_refusal::<logkeeper_contract::PlainBatch>(
            segments, segment, at, segment_end, refusal.clone(),
        ).await? {
            crate::HistoryRead::Held(batch) => batch,
            crate::HistoryRead::Uncommitted => return Err(match refusal {
                Refusal::Uncommitted { .. } => refusal,
                _ => Refusal::Busy,
            }),
            crate::HistoryRead::Released(_) => return Err(Refusal::Busy),
            crate::HistoryRead::Lost(loss) => return Err(loss.into_refusal()),
        },
    };
    Ok(batch)
}

fn reserved_seal(
    segment: &logkeeper_contract::SegmentRef, segment_end: Option<Lsn>, batch: &logkeeper_contract::PlainBatch,
    at: Lsn, replication: logkeeper_contract::Replication,
) -> ReadResult<(Lsn, logkeeper_contract::Digest32)> {
    // PlainBatch::new checked the complete ordered vector against this
    // seal. A path built from that same vector adds no evidence. Authenticate
    // the seal independently, including for alternate SegmentReads providers.
    let seal = batch.seal();
    let commit = batch.commit(at).ok_or(Refusal::Corrupted)?;
    if !segment.genesis.well_formed_with_replication(replication)
        || !pending::within_end(seal.last.0, segment_end.map(|end| end.0))
        || VerifiedSeal::verify(&segment.genesis, &seal).is_err()
    {
        return Err(Refusal::Corrupted);
    }
    Ok((seal.last, pending::reserved_commitment(batch.commits().len(), commit, seal.plain_root)))
}

/// The roots a declared loss leaves, decided without the segment it gives up. An append above the durable point is lost.
///
/// One at or below it was committed. A reservation names a position of the segment that was hot when it was made, and that
/// segment's one writer sends nothing else at the position until it has cancelled the reservation. So the record the
/// durable point covers there is the reserved group. Every step to a later segment settles the reservation in its own head
/// write, except the recovery of a held batch, whose inherited reservation `DatabaseLog::lost_roots` reads instead.
pub(crate) fn roots_at_durable_point(head: &Head, annex: &HeadAnnex, durable: Option<Lsn>) -> ReadResult<RowDeadlineRoots> {
    let Some(append) = annex.row_deadline_append else { return Ok(annex.row_deadlines) };
    let hot_base = match head {
        Head::Open { genesis, .. } => Some(genesis.base.0),
        _ => None,
    };
    match pending::after_loss(append.at.0, durable.map(|durable| durable.0), hot_base) {
        Some(pending::Roots::Current) => Ok(annex.row_deadlines),
        Some(pending::Roots::Reserved) => Ok(append.next),
        None => Err(Refusal::Corrupted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::row_deadline::valid_role;

    #[test]
    fn deadline_role_is_bounded_ascii() {
        assert!(valid_role("Refresh_9-next"));
        assert!(valid_role(&"a".repeat(64)));
        assert!(!valid_role(&"a".repeat(65)));
        for invalid in ["", "réfresh", "a/b", "a b"] {
            assert!(!valid_role(invalid));
        }
    }

    #[tokio::test]
    async fn decided_row_deadline_roots_keeps_lapsed_lost_dropped_released_and_pending_a_retry() {
        use std::sync::Arc;
        use std::time::Duration;
        use bytes::Bytes;
        use logkeeper_contract::{
            Birth, Next, NodeId, Replication, SealEnvelope, Sealed,
            WriteError, Writer as _, root_digest,
        };
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};
        use crate::{CellLimits, PoolLog, log_address::{cluster, group_id}};

        let db = uuid::Uuid::from_u128(905);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope = crate::memory::named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let log_ref = db_log.log_ref();
        let cold = db_log.heads().birth(
            &db_log.db, Birth::empty(log_ref.log, root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads().seal(
            SealEnvelope::new(&log_ref, cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![Record::new(Bytes::from_static(b"r1"), [7; 32])])
            .unwrap().await.unwrap();
        let Sealed::Hot { head: second, writer: w2 } = db_log.heads().seal(
            SealEnvelope::new(&log_ref, first.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };

        let mut annex = HeadAnnex::default();
        annex.row_deadline_append = RowDeadlineAppend::new(
            Lsn(1),
            [7; 32],
            RowDeadlineRoots { slots: Some([1; 32]), fired: None },
        );

        // 1. Quorum-missing predecessor returns `JudgeRefused("rtdb/history-lost")`, NEVER `Refusal::NotFound`.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::NotFound));
        // A cut below the append needs nothing from the lost segment, which the injected fault proves by standing.
        assert_eq!(decided_row_deadline_roots(
            faults.as_ref(), &db_log.db, &second.value, Some(Lsn(0)), &annex, Replication::Standard,
        ).await, Ok(annex.row_deadlines));
        // A declared loss decides from the durable point alone, on either side of the reservation.
        let reserved = annex.row_deadline_append.unwrap().next();
        assert_eq!(roots_at_durable_point(&first.value, &annex, None), Ok(annex.row_deadlines));
        assert_eq!(roots_at_durable_point(&first.value, &annex, Some(Lsn(0))), Ok(annex.row_deadlines));
        assert_eq!(roots_at_durable_point(&first.value, &annex, Some(Lsn(1))), Ok(reserved));
        assert_eq!(roots_at_durable_point(&second.value, &annex, Some(Lsn(1))), Err(Refusal::Corrupted),
            "a later segment has settled every reservation below it");
        let lost = decided_row_deadline_roots(
            faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await.unwrap_err();
        assert_eq!(crate::log_error(lost.clone()).code, crate::errors::HISTORY_LOST);
        assert_eq!(crate::log_anomaly(lost).code, crate::errors::HISTORY_LOST);

        // 2. A predecessor whose keepers' lease ended under an unretired key (`Lapsed`) -> `HISTORY_LOST`.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Lapsed));
        let lapsed = decided_row_deadline_roots(
            faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await.unwrap_err();
        assert_eq!(crate::log_error(lapsed).code, crate::errors::HISTORY_LOST);

        // 3. A pending retirement (`Unreachable`) stays a retry, neither lost nor dropped.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Unreachable));
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Unreachable)
        );

        // 4. A decided drop (`Punctured`) -> `Refusal::Busy` (`Released::Dropped`).
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Busy)
        );

        // Only a pending beacon reaches the acknowledgement retry as Uncommitted.
        annex.row_deadline_append = RowDeadlineAppend::new(
            Lsn(2),
            [8; 32],
            RowDeadlineRoots { slots: Some([2; 32]), fired: None },
        );
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Uncommitted { commit: Lsn(1) })
        );

        // The same lookup after replacement must still open the old generation.
        let next = RowDeadlineRoots { slots: Some([3; 32]), fired: Some([4; 32]) };
        let group = [
            (Lsn(2), Record::new(Bytes::from_static(b"r2"), [8; 32])),
            (Lsn(3), Record::new(Bytes::from_static(b"r3"), [9; 32])),
        ];
        w2.send(Lsn(2), group.iter().map(|(_, record)| record.clone()).collect())
            .unwrap().await.unwrap();
        faults.inject(LogCall::Read, WriteError::Definite(Refusal::Uncommitted { commit: Lsn(1) }));
        assert_eq!(decided_row_deadline_roots(
            faults.as_ref(), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await, Err(Refusal::Busy));
        let Sealed::Hot { head: third, .. } = db_log.heads().seal(
            SealEnvelope::new(&log_ref, second.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let original = faults.plain_batch(&s1, Lsn(1)).await.unwrap();
        assert!(original.seal().verifies_batch(&s1.genesis.header()));
        assert!(!original.seal().verifies_batch(&third.value.segment().unwrap().genesis.header()));
        let exact = RowDeadlineAppend::for_group(&group, next).unwrap();
        for (reservation, cut, expected) in [
            (exact, 3, next),
            (exact, 2, annex.row_deadlines),
            (RowDeadlineAppend::new(Lsn(3), [9; 32], next).unwrap(), 3, annex.row_deadlines),
            (RowDeadlineAppend::new(Lsn(2), [8; 32], next).unwrap(), 3, annex.row_deadlines),
            (RowDeadlineAppend::new(Lsn(1), [7; 32], next).unwrap(), 3, next),
        ] {
            annex.row_deadline_append = Some(reservation);
            assert_eq!(decided_row_deadline_roots(
                faults.as_ref(), &db_log.db, &third.value, Some(Lsn(cut)), &annex, Replication::Standard,
            ).await, Ok(expected));
        }
    }
}
