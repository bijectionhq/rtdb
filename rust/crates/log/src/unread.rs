//! What an ended log still answers for generations that no stored root or sealed pack certifies.
//!
//! RTDB walks the positions and opens what opens. Logkeeper proves the rest unreadable, segment by segment, over every store
//! that was chosen for one ([`DatabaseLog::certify_unreadable`]).

use {logkeeper_proto::{Cause, EndCause, Head, Predecessor, SegmentGenesis, SegmentRef, StoreDestroyed, UnreadableProof}, logkeeper_contract::{Checkpoint, LogRef, Lsn, SegmentId}};
use rtdb_effects::plan::{MayStop, drive};
use rtdb_value::error::{Anomaly, Result};

use crate::{DatabaseLog, HistoryRead, ended::LogEnded, log_address, log_error, lost_end::GivenUp, sealed_frame::SealedFrames};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod accounting;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod descent;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unread_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk;

pub use asked::Asked;
use descent::Descent;
use walk::{GivenEnd, HeadEnd, SegmentAccount};

/// A range that can never be read again, with Logkeeper's signed proof of it.
pub type UnreadableRange = walk::UnreadableRange<UnreadableProof>;

/// What [`DatabaseLog::account_uncovered`] says of the positions that it was asked for.
pub type UncoveredHistory = walk::UncoveredHistory<UnreadableProof>;

type Extent = walk::Extent<SegmentRef, UnreadableProof>;

/// Positions that neither open nor are proven unreadable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Undecided {
    pub from: u64,
    pub through: u64,
    pub waits: UndecidedOn,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UndecidedOn {
    /// No keeper that answered has a copy, and one did not answer. It can answer, or an operator can sign that its store was
    /// destroyed ([`DatabaseLog::attest_store_destroyed`]).
    Silence,
    /// A keeper has a copy and its key is there. Only a read that opens it helps, or the end of the key.
    Copy,
}

/// What [`DatabaseLog::account_uncovered`] established.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Accounting {
    Whole(UncoveredHistory),
    Undecided(Undecided),
}

/// The end that `head` names, when it is one.
fn head_end(head: &Head) -> Option<HeadEnd> {
    match head {
        Head::Ended { cut, cause: EndCause::Closed { last: Some(last), .. } } =>
            Some(HeadEnd { end: cut.through.0, last_from: Some(last.base.0) }),
        Head::Ended { cut, .. } => Some(HeadEnd { end: cut.through.0, last_from: None }),
        Head::Open { .. } | Head::Sealed { .. } => None,
    }
}

/// Why a walk stopped before the end of its ranges.
enum Stop {
    Undecided(Undecided),
    Failed(Anomaly),
}

impl Stop {
    /// What it means that `[from, through]` was not proven unreadable. Neither answer proves that it can be read.
    fn unproven(from: u64, through: u64, refusal: Cause) -> Self {
        let waits = match refusal {
            Cause::Unreachable => UndecidedOn::Silence,
            Cause::Needed { .. } => UndecidedOn::Copy,
            refusal => return Self::Failed(log_error(refusal)),
        };
        Self::Undecided(Undecided { from, through, waits })
    }
}

// These requests read only.
impl MayStop<Stop> for walk::Ask<SegmentRef> {}
impl MayStop<Stop> for segment_read::Ask {}

impl From<walk::Refusal> for Stop {
    fn from(refusal: walk::Refusal) -> Self {
        Self::Failed(log_error(match refusal {
            walk::Refusal::OtherEnd | walk::Refusal::BadRange => Cause::InvalidBasis,
            walk::Refusal::Stuck | walk::Refusal::Stray => Cause::Corrupted,
        }))
    }
}

impl From<Anomaly> for Stop {
    fn from(error: Anomaly) -> Self { Self::Failed(error) }
}

/// What a sealed batch says to a read of `segment` from `at` to `last`: the span that it seals, and whether a frame that the
/// read asks for may owe an erase. Every frame of a batch that fits is verified.
fn batch_told(
    batch: &SealedFrames, segment: &SegmentRef, at: u64, last: u64, owes: impl Fn(Lsn, u64) -> bool,
) -> Result<(segment_read::Span, bool)> {
    let corrupted = || log_error(Cause::Corrupted);
    let seal = batch.witness().seal.ok_or_else(corrupted)?;
    let span = segment_read::Span {
        own: batch.witness().genesis == segment.genesis, previous_last: seal.previous_last.0, last: seal.last.0,
    };
    let read = unread_step::frames_read(segment_read::fits(at, span), batch.frames().len());
    let mut owes_erase = false;
    for (offset, frame) in batch.frames().iter().take(read).enumerate() {
        let position = unread_step::frame_position(span.previous_last, offset as u64).map(Lsn).ok_or_else(corrupted)?;
        frame.verify(batch.witness(), position)?;
        let version = frame.opening.header.coordinates()?.version(position)?;
        let asked = unread_step::is_asked(position.0, at, last);
        owes_erase = unread_step::still_owes(owes_erase, asked, owes(position, version.0));
    }
    Ok((span, owes_erase))
}

/// A segment that the chain names, and the positions that the chain gives it. An empty one ends below its base.
struct Named<'a> {
    log: &'a LogRef,
    id: SegmentId,
    base: Lsn,
    end: Lsn,
}

impl<'a> Named<'a> {
    fn by(checkpoint: &'a Checkpoint) -> Self {
        let header = checkpoint.genesis();
        Self { log: &header.log_ref, id: header.id(), base: header.base, end: checkpoint.through }
    }
}

impl DatabaseLog {
    /// Accounts for the positions of `ranges`, inclusive and ascending, that `asked` names, of the log that `ended`. Each one
    /// is opened now, proven unreadable for good, or below this log's own first segment. An outage, a pending key retirement, a
    /// refusal, a trim or a batch that does not open settles nothing: the answer then names the positions and what they
    /// wait for. A key whose state can't be read is an error, and nothing is known until a later call reads it.
    /// `erased_through` is the version of the last erase the database published.
    pub async fn account_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>,
    ) -> Result<Accounting> {
        match self.walk_uncovered(ended, ranges, asked, erased_through).await {
            Ok(history) => Ok(Accounting::Whole(history)),
            Err(Stop::Undecided(undecided)) => Ok(Accounting::Undecided(undecided)),
            Err(Stop::Failed(error)) => Err(error),
        }
    }

    async fn walk_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>,
    ) -> std::result::Result<UncoveredHistory, Stop> {
        let head = self.head().await.map_err(log_error)?;
        self.check_head(&head.value).map_err(log_error)?;
        let given = GivenEnd { database: ended.db().as_u128(), kind: ended.kind(), end: ended.end().0 };
        let first = walk::begin(self.database().as_u128(), given, head_end(&head.value), ranges, asked);
        let (head, last_masking) = (&head.value, ended.last_masking().0);
        let owes = |at: Lsn, version: u64| accounting::may_owe_erase(at.0, last_masking, version, erased_through);
        let read = |ask: walk::Ask<SegmentRef>| async move {
            match ask {
                walk::Ask::Holder { at } => self.uncovered_extent(head, at).await.map(walk::Told::Holder),
                walk::Ask::Account { segment, end, from, last } =>
                    self.account_segment(&segment, Lsn(end), from, last, owes).await.map(walk::Told::Account),
            }
        };
        Ok(drive(first, read).await??)
    }

    async fn proven_unread(&self, from: u64, through: u64) -> std::result::Result<UnreadableProof, Stop> {
        // The operator's words about destroyed stores are on Logkeeper's record.
        self.certify_unreadable(Lsn(from), Lsn(through), &[]).await.map_err(|refusal| Stop::unproven(from, through, refusal))
    }

    /// Opens the batches of one sealed segment from `from` to `last`, or to its `end` where that comes first.
    async fn account_segment(
        &self, segment: &SegmentRef, end: Lsn, from: u64, last: u64, owes: impl Fn(Lsn, u64) -> bool,
    ) -> std::result::Result<SegmentAccount<UnreadableProof>, Stop> {
        let owes = &owes;
        let read = |ask: segment_read::Ask| async move {
            let (at, last) = match ask {
                segment_read::Ask::Batch { at, last } => (at, last),
                segment_read::Ask::Loss { at, last } => return self.proven_unread(at, last).await.map(segment_read::Told::Lost),
            };
            // Whatever a read refuses with, it proves nothing.
            let Ok(HistoryRead::Held(batch)) = self.retained_frame_batch(segment, Lsn(at), Some(end)).await else {
                return Ok(segment_read::Told::Closed);
            };
            let (span, owes_erase) = batch_told(&batch, segment, at, last, owes)?;
            Ok(segment_read::Told::Batch { span, owes_erase })
        };
        drive(segment_read::begin(end.0, from, last), read).await?
            .map_err(|_: segment_read::Refusal| log_error(Cause::Corrupted).into())
    }

    async fn uncovered_start(&self, head: &Head, at: u64) -> std::result::Result<(Option<SegmentRef>, Lsn), Stop> {
        if let Head::Ended { cut, cause: EndCause::Closed { last: Some(last), .. } } = head {
            return Ok((Some(SegmentRef::new((**last).clone())), cut.through));
        }
        let checkpoint = head.checkpoint().and_then(|checkpoint| {
            unread_step::checkpoint_step(checkpoint, log_address::names(&checkpoint.log_ref, &self.db))
        }).ok_or_else(|| log_error(Cause::InvalidBasis))?;
        let named = Named::by(checkpoint);
        Ok((self.described(&named, None, at).await?, named.end))
    }

    /// Descends from the checked end to what holds `at`. Unlike [`DatabaseLog::segment_holding_from`], it passes through
    /// the log's own checkpoints, because a checkpoint does not say that the frames below it are gone.
    ///
    /// Logkeeper keeps a segment on record until it is destroyed. So where the chain names one that is off the record, the way
    /// down ends, and all from `at` through its end must be proven unreadable at once.
    async fn uncovered_extent(&self, head: &Head, at: u64) -> std::result::Result<Extent, Stop> {
        let (start, mut end) = self.uncovered_start(head, at).await?;
        let Some(mut segment) = start else { return self.gone_extent(at, end).await };
        loop {
            let base = segment.genesis.base;
            if unread_step::is_held(at, base.0, end.0) { return Ok(Extent::Segment { segment, base: base.0, end: end.0 }); }
            let prior = match &segment.genesis.predecessor {
                Predecessor::Segment { id, base, end, .. } => Some(Named { log: segment.log_ref(), id: *id, base: *base, end: *end }),
                Predecessor::Checkpoint(checkpoint) => unread_step::checkpoint_step(
                    checkpoint, log_address::names(&checkpoint.log_ref, &self.db),
                ).map(|held| Named::by(held)),
                Predecessor::Empty { .. } => None,
            };
            let Some(named) = prior else {
                return Ok(Extent::BeforeOwn { through: segment.genesis.predecessor_end().0 });
            };
            match self.described(&named, Some(base.0), at).await? {
                Some(older) => (segment, end) = (older, named.end),
                None => return self.gone_extent(at, named.end).await,
            }
        }
    }

    /// The segment that `named` names, while it is on record. `above` is the base of the one that named it.
    async fn described(&self, named: &Named<'_>, above: Option<u64>, at: u64) -> std::result::Result<Option<SegmentRef>, Stop> {
        if matches!(descent::descend(above, named.base.0, named.end.0, at), Descent::Broken) {
            return Err(log_error(Cause::Corrupted).into());
        }
        let found = self.recorded_segment(named.log, named.id).await.map_err(log_error)?;
        match found {
            Some(segment) if segment.genesis.base != named.base => Err(log_error(Cause::Corrupted).into()),
            found => Ok(found),
        }
    }

    async fn gone_extent(&self, at: u64, end: Lsn) -> std::result::Result<Extent, Stop> {
        Ok(Extent::Unreadable { through: end.0, evidence: vec![self.proven_unread(at, end.0).await?] })
    }

    /// Whether the segment that `hot` replaced can never be read again from `from` on, so that a declared loss of `hot` can
    /// give up those records. `words` are the operator's signed words about stores of its members, beside those on record.
    /// `from` lies in that segment.
    pub async fn account_replaced(
        &self, hot: &SegmentGenesis, from: Lsn, words: &[StoreDestroyed],
    ) -> Result<std::result::Result<GivenUp, Undecided>> {
        let (Predecessor::Segment { header, .. }, Some(end)) = (&hot.predecessor, hot.replaced_end()) else {
            return Err(log_error(Cause::InvalidBasis));
        };
        if unread_step::is_below(from.0, header.base.0) { return Err(log_error(Cause::InvalidBasis)); }
        match self.certify_unreadable(from, end.through, words).await {
            Ok(proof) => GivenUp::of(&end, from, &proof).map(Ok).ok_or_else(|| log_error(Cause::Corrupted)),
            Err(refusal) => match Stop::unproven(from.0, end.through.0, refusal) {
                Stop::Undecided(undecided) => Ok(Err(undecided)),
                Stop::Failed(error) => Err(error),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::asked::split_asked;

    #[test]
    fn silence_and_a_copy_leave_a_range_open_and_any_other_refusal_is_an_error() {
        let waits = |refusal| match Stop::unproven(3, 9, refusal) {
            Stop::Undecided(Undecided { from: 3, through: 9, waits }) => Some(waits),
            Stop::Undecided(_) => panic!("the range changed"),
            Stop::Failed(_) => None,
        };
        assert_eq!(waits(Cause::Unreachable), Some(UndecidedOn::Silence));
        assert_eq!(waits(Cause::Needed { through: Lsn(9) }), Some(UndecidedOn::Copy));
        for refusal in [Cause::Busy, Cause::InvalidBasis, Cause::Corrupted] { assert_eq!(waits(refusal), None); }
    }

    #[test]
    fn without_a_reader_only_the_last_segment_is_asked_about() {
        let ranges = [(1, 4), (6, 12)];
        assert_eq!(split_asked(Asked::Every, &ranges, Some(9)), (ranges.to_vec(), vec![]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(9)), (vec![(9, 12)], vec![(1, 4), (6, 8)]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(3)), (vec![(3, 4), (6, 12)], vec![(1, 2)]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(13)), (vec![], ranges.to_vec()));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, None), (vec![], ranges.to_vec()), "a parked End names no segment");
    }
}
