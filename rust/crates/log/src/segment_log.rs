//! The database's log: the segments of its log a writer's seat names (SPEC r4 §2).
//! Authority over the log is the segment the writer's own head CAS installed; a seal fences the segment's appends and
//! drops, so nothing here checks it again.
//! Records go to the log as plaintext: the log client seals each under its segment's key (IDEAL §0.1).

use rtdb_value::error::public;
use std::sync::Arc;

use std::{fmt, future::Future};

use bytes::Bytes;
use futures::{StreamExt, stream::FuturesOrdered};
use logkeeper_contract::{
    AcceptedPage, AppendExpectation, AppendVerificationError, BatchSeal, Fresh, Lsn, Record as KeeperRecord,
    Refusal, SegmentId, SegmentRef, Stamps, Tail, Unknown, UnknownCause, VerifiedAppend, VerifiedAppendError,
    VerifiedPacket, WriteError, WriteResult,
};
use rtdb_history::Entry as Sections;
use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment, HeaderInput, IdleRefusal, RestoredRecordOpening};
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;
use rtdb_value::{coord::{DatabaseId, WriterEpoch}, error::{Anomaly, AnomalyCategory, FaultKind, Kind, Result}};
use uuid::Uuid;
#[cfg(verus_keep_ghost)]
use vstd::prelude::{Ghost, Seq, verus_exec_expr};

use crate::append_capacity::AppendKind;
use crate::served::ServedStanding;

/// Wakes a waiter when its database applies a new log position, or when the log holds an entry the database has not applied, such as one another writer appended.
/// It never holds the database, so the waiter reads afresh after each wake.
#[derive(Clone)]
pub struct AppliedWatch {
    clock: std::sync::Arc<dyn logkeeper_effects::Monotonic>,
    applied: tokio::sync::watch::Receiver<Lsn>,
    db_log: SegmentLog,
}

impl AppliedWatch {
    pub fn position(&self) -> Lsn { *self.applied.borrow() }

    /// Marks the database's current applied position seen.
    pub fn mark_seen(&mut self) {
        let _ = self.applied.borrow_and_update();
    }

    /// Returns at `until`, or once the database applies a position not marked seen, or once the log holds an entry past the database's applied position.
    pub async fn changed(&mut self, until: tokio::time::Instant) -> Result<()> {
        let applied = *self.applied.borrow();
        tokio::select! {
            biased;
            changed = self.applied.changed() => changed.map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed")),
            held = self.db_log.wait_after(applied, logkeeper_effects::Tick::from_std(until.into_std())), if self.db_log.seat().is_some() => held,
            _ = self.clock.sleep_until(logkeeper_effects::Tick::from_std(until.into_std())) => Ok(()),
        }
    }

    /// Waits until this database applies a local log position not yet marked seen,
    /// without starting a log long poll.
    pub async fn local_changed(&mut self) -> Result<()> {
        self.applied.changed().await.map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed"))
    }

    /// Waits until this database's applied position reaches at least `target`.
    pub async fn wait_local_at_least(&mut self, target: Lsn) -> Result<()> {
        self.applied
            .wait_for(|&applied| applied >= target)
            .await
            .map(|_| ())
            .map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed"))
    }
}

pub type SegmentLogResult<T> = std::result::Result<T, SegmentLogError>;

/// A committed slice of a database's history.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Page {
    /// The first position the history still holds.
    floor: Lsn,
    /// The highest position the read's quorum evidenced as committed: a later read can report a lower one.
    head: Lsn,
    /// True if the stand that selected the segment had no successor for it.
    active: bool,
    records: Vec<(Lsn, Bytes)>,
    /// The signed packet each record ends, if it ends one.
    ends: Vec<Option<ConsumedTo>>,
    /// Where the page after this one must open. None when this page released only a prefix of what it accepted.
    tail: Option<Tail>,
}

impl Page {
    /// A page whose commit evidence ends below `at` certifies nothing: another quorum, or a keeper restarted since,
    /// can report less than the evidence `at` was applied on (Logkeeper K7), so it is no regression of the log.
    fn unchanged_tail(self, at: Lsn, floor: Lsn) -> Option<Bytes> {
        replay_order::unchanged(at.0, floor.0, self.floor.0, self.head.0, self.records, |position| position.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtensionKind {
    Frame,
    Record,
}

impl ExtensionKind {
    pub fn from_anomaly(error: &Anomaly) -> Option<Self> {
        if error.code == rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED {
            Some(Self::Frame)
        } else if error.code == rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED {
            Some(Self::Record)
        } else {
            None
        }
    }

    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Frame => rtdb_frame_evidence::frame_header::extension_unsupported(),
            Self::Record => rtdb_format::log_record::extension_unsupported(),
        }
    }

    fn from_opening_error(error: Anomaly, at: Lsn) -> SegmentLogError {
        match Self::from_anomaly(&error) {
            Some(kind) => SegmentLogError::Extension { at, kind },
            // A busy or a damaged key home says nothing of the record.
            None if crate::refusal::unopened(&error) == crate::refusal::Word::NotKnown => SegmentLogError::Unavailable,
            None => SegmentLogError::Corrupted,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentLogError {
    /// A successor writes the history.
    Fenced,
    /// Definite: the segment reached its lifetime and nothing of the batch was appended. The writer rolls onto a fresh
    /// segment before it appends again, and is never withdrawn.
    Expired,
    /// Definite: every member refused the sent batch and none can hold it. The writer signed the batch, so it rolls onto a
    /// fresh segment before it appends again, and is never withdrawn.
    Refused,
    /// Definite: nothing was claimed or sent, because the writer let its segment key go while it was idle and the key home
    /// did not give it back. The writer keeps its segment. [`SegmentLog::ready`] asks the key home once more, so the next
    /// send needs no roll, which would need the key home too.
    KeyUnavailable,
    /// No keeper accepted the proposed ceiling.
    WallAhead { wall_us: i64 },
    Conflict { head: Lsn },
    /// Below what the log retains: the first readable position is `base`.
    Trimmed { base: Lsn },
    TooLarge { max: usize },
    Full,
    /// A definite cutoff refusal. A seal includes the recovered end.
    PastEnd { last_allowed: Lsn, end: Option<Lsn> },
    /// Definite: nothing was accepted.
    Unauthorized,
    /// The caller's authenticated scope does not admit the requested log operation.
    NotInScope,
    StorageDenied { operation: logkeeper_contract::ObjectOperation, object: String },
    NotFound,
    Ended { size: Lsn, split: bool },
    /// A mutation may have taken effect.
    Unavailable,
    /// The keeper definitely refused the request as malformed.
    Malformed,
    /// The head CAS judge refused publication before writing.
    JudgeRefused { code: String, detail: String },
    /// A sealed frame requires the selected stream interpreter.
    Extension { at: Lsn, kind: ExtensionKind },
    /// Served data failed verification.
    Corrupted,
    /// Never retried: two signed votes name two chains at one position of a segment, so one of their keepers is wrong. The votes are the
    /// only evidence of which, and [`commitment::RecordProtection::split_history`] keeps them. It says nothing against the
    /// writer, which stays.
    SplitHistory(Box<rtdb_frame_evidence::frame_header::SplitHistory>),
    /// Never retried: a keeper answered an append whose seal equivocates with one of this writer's key it holds, so a
    /// writer bug or another process signing with the segment's key signed one of them.
    /// `held` is the keeper's seal, where it verified, and `sent` the writer's. Whether the batch landed is unknown either
    /// way: Logkeeper's definite form stored nothing of the append, but its positions may hold the other signer's records.
    Equivocated { held: Option<BatchSeal>, sent: BatchSeal },
}

/// The log drop or the publication that must precede it failed.
pub enum DropCoveredError {
    Log(SegmentLogError),
    Evidence(Anomaly),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropDisposition {
    Dropped,
    StillNeeded,
    Pending,
}

impl SegmentLogError {
    /// What a caller takes from it for good.
    fn word(&self) -> crate::refusal::Word {
        use crate::refusal::Word;
        match self {
            Self::Corrupted | Self::SplitHistory(_) | Self::Equivocated { .. } => Word::Damaged,
            Self::Trimmed { .. } => Word::Retired,
            Self::Ended { .. } => Word::Ended,
            Self::JudgeRefused { code, .. } => crate::refusal::said(code),
            Self::Fenced | Self::Expired | Self::Refused | Self::WallAhead { .. } | Self::Conflict { .. } | Self::Unauthorized
            | Self::NotInScope | Self::StorageDenied { .. } | Self::NotFound | Self::TooLarge { .. } | Self::Full
            | Self::PastEnd { .. } | Self::Unavailable | Self::KeyUnavailable | Self::Malformed | Self::Extension { .. } => Word::NotKnown,
        }
    }
}

impl fmt::Display for SegmentLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SplitHistory(found) => fmt::Display::fmt(found, formatter),
            _ => fmt::Debug::fmt(self, formatter),
        }
    }
}

impl std::error::Error for SegmentLogError {}

/// Logkeeper verifies rows only under the seal that ends their batch, so every page read asks its keepers for at least
/// `MAX_APPEND_RECORDS` rows and truncates the verified ones to the caller's limit. A smaller page discards verified
/// rows and transfers them again with the next page.
const PAGE_SIZE: usize = logkeeper_contract::MAX_APPEND_RECORDS;
/// How many head rounds one call asks before it answers that the head is unavailable.
const FRESH_ROUNDS: u8 = 3;
/// How long a head read waits for a roll of its own seat. A roll that is stuck shows nothing about the head.
const ROLL_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authority;
pub use authority::ObservedAuthority;
pub(crate) use authority::{Asked, Unfenced, holds_head, resends, unfenced};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod groups;
pub(crate) use groups::{APPEND_BYTES, claim_rows};
pub mod commitment;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charge;
pub use charge::retained_charge;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cover;
use cover::advance_cover;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_step;
mod entry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;
use frame_step::{Opens, Place};
pub use entry::Entry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nomination_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packet;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prepared;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_frame;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod replay_order;
mod consumed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod landing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod landed;
use landed::StoppedCause;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packet_end;
pub use consumed::{ConsumedTo, ImageEnd};
mod retained;
pub use retained::{Retained, RetainedEnd};
mod sealed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod send_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_log_w29_step;
use segment_log_w29_step as append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_log_w41_step;
pub(crate) use sealed::{Claimed, SealedFor};
pub use sealed::{SealedGroup, SealedRecord, SealedRows};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod round_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod served_step;
mod scan;
pub use scan::{FindTxError, Records, ScanError};
use record_frame::MAX_DECODED_RECORD_BYTES;

#[derive(Clone)]
pub struct SegmentLog {
    pub database: Uuid,
    tail: Arc<TailPoll>,
    /// The segment this database writes, once it observed its own head CAS install it (SPEC r4 §2.3).
    seat: Option<SeatedLog>,
    protection: Option<Arc<dyn commitment::RecordProtection>>,
    frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    record_facts: &'static dyn rtdb_format::log_record::RecordFacts,
    fork_birth: Option<(rtdb_history::lineage::ForkedBirth, Option<Bytes>)>,
    replication: logkeeper_contract::Replication,
}

/// A writer's seat: its capability, whose stand names the only segment its appends go to and the fenced segments
/// before it that hold the records above the root it opened from.
#[derive(Clone)]
pub struct SeatedLog {
    pub log: crate::DatabaseLog,
    pub writer: Arc<crate::seat::Seat>,
    /// The writer's entries carry it; a fenced segment reads as a successor's promise above it.
    pub epoch: WriterEpoch,
    /// Takes each append's witnessed interval, and gives it to the next entry this writer seals.
    pub witnessed: Arc<crate::WitnessedTime>,
}

impl SeatedLog {
    /// The database whose log this seat writes.
    pub fn database_id(&self) -> DatabaseId { DatabaseId::from_uuid(self.log.database()) }

    /// The segment this writer alone appends to.
    pub fn segment(&self) -> SegmentRef { self.writer.segment() }

    /// What a round on the seat's own segment says of the head. Records above the commit leave it open.
    fn answered_head(&self, own: &crate::seat::Stand, query: &logkeeper_contract::Query) -> FreshHead {
        if !query.committed() { return FreshHead::Uncommitted; }
        FreshHead::Held {
            end: crate::ends::FreshEnd::answered(self.database_id(), own.segment.id.0, self.epoch, query.target.0),
        }
    }

    /// The latest time that a keeper can stamp an append sent now, whose clock may be `max_behind_us` late: the time that such
    /// an append takes. `None` where this host's clock may propose none, since it is too far from the keepers' time: the write
    /// asks them for its time first. So a wrong clock here moves no commit time past the limit that holds for a round.
    pub fn append_time(&self, local_wall_us: i64, max_behind_us: u64) -> Option<rtdb_value::timestamp::Timestamp> {
        let ceiling = self.writer.propose_witness_ceiling(local_wall_us)?;
        let at = segment_log_w41_step::latest_stamp(ceiling, max_behind_us);
        self.log.reaches(at).then_some(rtdb_value::timestamp::Timestamp(at))
    }

    /// The time by which a lapse here is judged, where this host's wall clock reads `wall_us`: the wall, or the keepers' last
    /// lower end and the shortest wait since then where the wall lies before it or more than the limit past it. Before the
    /// first round of the process it is the least time, which ends nothing. No commit time follows from it.
    pub fn lapse_time(&self, wall_us: i64) -> rtdb_value::timestamp::Timestamp {
        rtdb_value::timestamp::Timestamp(self.log.vouched(wall_us))
    }

    /// Its segment and the tail below it, as one value.
    pub fn stand(&self) -> Arc<crate::seat::Stand> { self.writer.stand() }

    /// The stand a read through this seat is about to observe. Capture it before the read whose position will be served.
    pub fn observe(&self) -> Observed {
        Observed(Observation::Read { seat: self.clone(), stand: self.stand() })
    }

    /// The stand and end a verified append acknowledged, from the packets this seat's send and poll settled: the last
    /// packet names the segment holding the acknowledged end. Authority is not sampled again: a fence after the
    /// acknowledgement leaves the acknowledged prefix served, and its claim kept. A packet another seat minted, or none,
    /// acknowledges nothing here.
    pub fn acknowledged(&self, packets: &[PacketSettlement]) -> SegmentLogResult<Observed> {
        let mine = Arc::downgrade(&self.writer);
        let last = packets.last().ok_or(SegmentLogError::Unavailable)?;
        if packets.iter().any(|packet| segment_log_w41_step::is_foreign(
            packet.writer.ptr_eq(&mine), *packet.stand.segment.log_ref() == self.log.log_ref(),
        )) {
            return Err(SegmentLogError::Unavailable);
        }
        Ok(Observed(Observation::Acknowledged { seat: self.clone(), stand: Arc::clone(&last.stand), end: last.end() }))
    }

    /// Local settlement gate. A verified historical observation stays historical even
    /// if recovery has since installed a live capability on this seat.
    pub fn require_current(&self) -> SegmentLogResult<()> {
        let stand = self.stand();
        let standing = authority::Standing {
            withdrawn: self.writer.is_withdrawn(),
            fenced: stand.fence_seen(),
            unknown: stand.unknown_seen(),
            same_database: *stand.segment.log_ref() == self.log.log_ref(),
            accepts_epoch: self.writer.accepts_epoch(self.epoch.0),
        };
        match authority::seated(standing) {
            authority::Seated::Current => Ok(()),
            authority::Seated::Open => Err(SegmentLogError::Unavailable),
            authority::Seated::Gone => Err(SegmentLogError::Fenced),
        }
    }

    /// The stand once no roll is in flight, or `Unavailable` if a roll does not end in [`ROLL_WAIT`].
    async fn settled_stand(&self) -> SegmentLogResult<Arc<crate::seat::Stand>> {
        let clock = self.log.monotonic.as_ref();
        let until = clock.now().saturating_add(ROLL_WAIT);
        tokio::select! {
            biased;
            stand = self.writer.settled() => Ok(stand),
            () = clock.sleep_until(until) => Err(SegmentLogError::Unavailable),
        }
    }

    /// Recheck each sending capability at the point of use, including earlier
    /// packets of a split append. A roll must still prove that packet's full end.
    /// The answer names this seat's database and epoch and the end of the packets, and is true only when it is taken.
    pub fn require_settlement(&self, packets: &[PacketSettlement]) -> SegmentLogResult<crate::seat::PacketsHeldNow> {
        self.require_current()?;
        let current = self.stand();
        PacketSettlement::remaining(packets).ok_or(SegmentLogError::Unavailable)?;
        self.require_sending_authority(packets, current)?;
        let last = packets.last().ok_or(SegmentLogError::Unavailable)?;
        Ok(crate::seat::PacketsHeldNow::checked(self.database_id(), self.epoch, last.end()))
    }

    /// Check the immutable partition once, then sample revocable authority.
    /// Publication must sample it again after any intervening work.
    pub fn settle_prepared(
        &self, packets: &[PacketSettlement], records: &[(Lsn, KeeperRecord)], ceiling: Option<i64>,
    ) -> SegmentLogResult<Lsn> {
        let end = PacketSettlement::settled_end(packets, records, ceiling).ok_or(SegmentLogError::Corrupted)?;
        self.require_current()?;
        self.require_sending_authority(packets, self.stand())?;
        Ok(end)
    }

    fn require_sending_authority(
        &self, packets: &[PacketSettlement], current: Arc<crate::seat::Stand>,
    ) -> SegmentLogResult<()> {
        let log = self.log.log_ref();
        if !packets.iter().all(|packet| authority::speaks(
            packet.authority,
            packet.writer.ptr_eq(&Arc::downgrade(&self.writer)) && packet.witnessed.ptr_eq(&Arc::downgrade(&self.witnessed)),
            sending_authority(&self.writer, &log, &current, &packet.stand, packet.end()),
        )) {
            return Err(SegmentLogError::Unavailable);
        }
        self.require_current()?;
        if !Arc::ptr_eq(&current, &self.stand()) {
            return Err(SegmentLogError::Unavailable);
        }
        Ok(())
    }

    /// Whether this writer holds its head lease against the cell's quiet window ([`crate::seat::Seat::has_head_lease`]).
    /// The keepers' clocks are judged on the rate they signed on the acknowledgement the lease runs from; this host's
    /// lease clock on the pool's active policy floor, the rate this host is deployed under (X-5). The pool's envelope
    /// of observed keeper bounds never stands in for the acknowledging keepers' own.
    pub fn has_head_lease(&self) -> bool {
        self.writer.accepts_epoch(self.epoch.0) && self.writer.has_head_lease()
    }

    /// The epoch a scope check of this writer is judged at, and whether this writer still owns the head. Under the head
    /// lease no successor can have fenced, so it is this writer's epoch with no Logkeeper round. Otherwise the head is
    /// read with the stand fixed ([`crate::seat::Seat::observe_head_at`]): an in-place segment roll advances the register
    /// version while retaining the writer's epoch, and a successor's head answers the epoch recorded there. The one owner
    /// of this choice for every scope check: the caller still refuses a head it does not own or a stand seen fenced.
    pub async fn head_epoch(&self) -> logkeeper_contract::ReadResult<(u64, bool)> {
        if !self.writer.accepts_epoch(self.epoch.0) { return Err(Refusal::Fenced); }
        if self.has_head_lease() { return Ok((self.epoch.0, true)) }
        let (recorded, owns_head) = self.writer.observe_head_at(&self.log, self.epoch.0).await?;
        Ok((authority::named_epoch(self.epoch.0, recorded.0, owns_head), owns_head))
    }

    /// This writer's ownership of the head under its lease, with no round.
    pub fn leased_head(&self) -> Option<crate::seat::HeadOwnedNow> { self.judged_head(self.has_head_lease()) }

    /// This writer's ownership of the head, under its lease or by one read of the register ([`Self::head_epoch`]).
    pub async fn owned_head(&self) -> logkeeper_contract::ReadResult<Option<crate::seat::HeadOwnedNow>> {
        let (_, owns) = self.head_epoch().await?;
        Ok(self.judged_head(owns))
    }

    /// Whether the register still names `segment`, one of this seat's own, read afresh. No successor has sealed over it.
    pub async fn holds_segment(
        &self, segment: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::ReadResult<Option<crate::seat::HeadOwnedNow>> {
        let head = self.log.head().await?;
        Ok(self.judged_head(matches!(head.value, logkeeper_contract::Head::Open { segment: named, .. } if named == segment)))
    }

    fn judged_head(&self, owns: bool) -> Option<crate::seat::HeadOwnedNow> {
        crate::seat::HeadOwnedNow::judged(self.database_id(), owns)
    }

    /// Whether `observed` names this seated writer's exact active segment and tenure.
    pub fn matches_observed(&self, observed: &crate::scoped_head::HeadObservation) -> bool {
        self.names_active(observed).is_some()
    }

    /// Evidence that `observed` names this seated writer's exact active segment and tenure.
    pub fn names_active(&self, observed: &crate::scoped_head::HeadObservation) -> Option<crate::scoped_head::Named> {
        self.writer.matches_observed_head(&self.log, observed, self.epoch.0)
    }

    /// Evidence that `observed` names a segment owned by this seated writer's tenure (including in-place rolls).
    pub fn names_owned(&self, observed: &crate::scoped_head::HeadObservation) -> Option<crate::scoped_head::Named> {
        self.writer.owns_observed_head(&self.log, observed, self.epoch.0)
    }

    /// The exact versioned `Hot` head whose CAS installed this seated writer's active segment.
    pub fn installed_head(&self) -> Option<logkeeper_contract::Versioned<logkeeper_contract::Head>> {
        self.stand().installed_head.clone()
    }

    /// Claims and sends one contiguous physical append group on this seated writer, binding the
    /// resulting [`VerifiedGroupObservation`] to this seat's log, witness, and sending stand.
    pub async fn send_group(
        &self,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
    ) -> WriteResult<SeatedPending> {
        let log = self.writer.bind_origin(&self.log, self.epoch.0)?;
        let pending = self
            .writer
            .send_group(group, kind, max_wall_us, Arc::clone(&log.verifier))
            .await?;
        let origin = AppendOrigin::from_seat(self, log, Arc::clone(pending.stand()), group_digest(&group));
        Ok(SeatedPending { origin, pending })
    }

    /// Like [`Self::send_group`], refusing `Definite(Expired)` before claiming if the seat's
    /// active segment rolled away from `expected_segment` since reservation or preparation.
    pub async fn send_group_on(
        &self,
        expected_segment: SegmentId,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
    ) -> WriteResult<SeatedPending> {
        let log = self.writer.bind_origin(&self.log, self.epoch.0)?;
        let pending = self
            .writer
            .send_group_for_segment(expected_segment, group, kind, max_wall_us, Arc::clone(&log.verifier))
            .await?;
        let origin = AppendOrigin::from_seat(self, log, Arc::clone(pending.stand()), group_digest(&group));
        Ok(SeatedPending { origin, pending })
    }

    /// Appends one unframed physical group (rolling on definite `Expired` when unframed), returning
    /// an origin-bound [`VerifiedGroupObservation`].
    pub async fn append_group(
        &self,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
    ) -> std::result::Result<VerifiedGroupObservation, VerifiedAppendError> {
        let (at, records) = group.claim()
            .ok_or(VerifiedAppendError::Write(WriteError::Definite(Refusal::Malformed)))?;
        let count = records.len();
        let expected = Lsn(
            at.0.checked_add(count as u64 - 1)
                .ok_or(VerifiedAppendError::Write(WriteError::Definite(Refusal::Malformed)))?,
        );
        let log = self.writer.bind_origin(&self.log, self.epoch.0).map_err(VerifiedAppendError::Write)?;
        let sent_digest = logkeeper_contract::chain_fold(logkeeper_contract::EMPTY_CHAIN, records.iter());
        let (sent_stand, outcome) = self
            .writer
            .append_with_ceiling_stand(at, records, kind, max_wall_us, Arc::clone(&log.verifier))
            .await;
        let verified = outcome?;
        let origin = AppendOrigin::from_seat(self, log, sent_stand, sent_digest);
        VerifiedGroupObservation::bind(origin, at, expected, verified)
    }
}

/// A fresh round's answer to a seated database (SPEC §5).
#[derive(Clone, Copy, Debug)]
pub enum FreshHead {
    /// The round answered on the seat's own segment: `head` is its committed target.
    Held { end: crate::ends::FreshEnd },
    /// The head names another segment, or is parked or ended: a successor fenced the seat's segment.
    Fenced,
    /// The round answered on the seat's own segment with records above its commit: the tail is still moving, so the
    /// round names no head. A plain reader answers it as `Unavailable` ([`Self::committed`]).
    Uncommitted,
}

impl FreshHead {
    /// This answer, or `Unavailable` while the tail is moving: what a reader that needs a head makes of it.
    pub fn committed(self) -> SegmentLogResult<Self> {
        match self {
            Self::Uncommitted => Err(SegmentLogError::Unavailable),
            held_or_fenced => Ok(held_or_fenced),
        }
    }

    /// The head this round answered, with the segment and the epoch this database writes it at, or `None` once a
    /// successor fenced it; `Unavailable` while the tail is moving. The caller judges the epoch.
    pub fn held(self) -> SegmentLogResult<Option<crate::ends::FreshEnd>> {
        match self {
            Self::Held { end } => Ok(Some(end)),
            Self::Fenced => Ok(None),
            Self::Uncommitted => Err(SegmentLogError::Unavailable),
        }
    }
}

/// The first pause of a caught-up tail poll before it reads the log again.
const TAIL_POLL_FIRST_BACKOFF: std::time::Duration = std::time::Duration::from_millis(5);
/// The longest pause between two reads of a caught-up tail poll.
const TAIL_POLL_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_millis(250);

/// One log long poll shared by every waiter of a database log: the first waiter
/// polls, the others wait for what it finds, and one of them takes over when
/// it ends without news.
#[derive(Default)]
struct TailPoll {
    polling: tokio::sync::Mutex<()>,
    /// A position the last poll found committed, published to the waiters.
    found: tokio::sync::watch::Sender<u64>,
    ended: tokio::sync::Notify,
}

/// The running poll. Ending it, including by dropping its waiter, frees the
/// poll before waking the waiters, so a woken waiter can take it over.
struct Polling<'a> {
    guard: Option<tokio::sync::MutexGuard<'a, ()>>,
    ended: &'a tokio::sync::Notify,
}

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.ended.notify_waiters();
    }
}

/// Reads the committed position until it passes `applied` or `until` passes, publishing each read to `found`.
/// Between reads of a caught-up log it pauses with bounded exponential backoff.
async fn poll_committed<F>(
    clock: &dyn logkeeper_effects::Monotonic, found: &tokio::sync::watch::Sender<u64>,
    applied: Lsn, until: logkeeper_effects::Tick, mut read: impl FnMut() -> F,
) -> Result<()>
where
    F: Future<Output = Result<Lsn>>,
{
    let mut last = None;
    loop {
        let committed = read().await?;
        found.send_replace(committed.0);
        let now = clock.now();
        if record_step::poll_complete(committed.0, applied.0, now >= until) {
            return Ok(());
        }
        let pause = rtdb_domain::pause::next_pause(last, TAIL_POLL_FIRST_BACKOFF, TAIL_POLL_MAX_BACKOFF);
        clock.sleep_until(until.min(now + pause)).await;
        last = Some(pause);
    }
}

/// Projected durable bounds of sealing an [`IdleTimeSample`] on the current
/// seated log (combining the fresh verified round with any pending unfolded
/// append rounds under the strongest required live policy floor).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdleBeaconProjection {
    pub policy_floor: logkeeper_contract::ClockBounds,
    pub lower: rtdb_value::timestamp::Timestamp,
    pub upper: rtdb_value::timestamp::Timestamp,
}

/// A fresh checked keeper round for one database's idle Beacon, carrying its
/// authenticated [`VerifiedClockRound`](logkeeper_contract::VerifiedClockRound)
/// and an optional strict-advancement guard enforced before sealing.
pub struct IdleTimeSample {
    opening: crate::seat::Opening,
    database: uuid::Uuid,
    stamps: Stamps,
    round: logkeeper_contract::VerifiedClockRound,
    min_strict_floor: Option<rtdb_value::timestamp::Timestamp>,
}

impl IdleTimeSample {
    pub fn lower(&self) -> rtdb_value::timestamp::Timestamp {
        rtdb_value::timestamp::Timestamp(self.round.earliest_end_us())
    }

    pub fn upper(&self) -> rtdb_value::timestamp::Timestamp {
        rtdb_value::timestamp::Timestamp(self.round.latest_begin_us())
    }

    pub fn lower_bound(&self) -> logkeeper_contract::SafeLowerBound {
        self.round.lower_bound()
    }

    pub fn policy_floor(&self) -> logkeeper_contract::ClockBounds {
        self.round.policy_floor()
    }

    pub fn signed_bounds(&self) -> logkeeper_contract::ClockBounds {
        self.round.signed_bounds()
    }

    pub fn effective_bounds(&self) -> logkeeper_contract::ClockBounds {
        self.round.effective_bounds()
    }

    pub fn with_min_strict_floor(mut self, min_floor: rtdb_value::timestamp::Timestamp) -> Self {
        self.min_strict_floor = Some(min_floor);
        self
    }

    pub fn min_strict_floor(&self) -> Option<rtdb_value::timestamp::Timestamp> {
        self.min_strict_floor
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct PreparedFrame {
    pub record: SealedRecord,
    pub accepted: Bytes,
    pub digest: [u8; 32],
    pub witnessed: Vec<crate::FoldedWitness>,
    pub restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

/// The seat inputs for one frame, frozen before encoding leaves the writer.
pub struct CapturedFrame {
    log: Arc<SegmentLog>,
    stand: Arc<crate::seat::Stand>,
    at: Lsn,
    coordinates: FrameCoordinates,
    witnessed: Vec<crate::FoldedWitness>,
}

impl CapturedFrame {
    pub fn log(&self) -> &SegmentLog { &self.log }
    pub fn at(&self) -> Lsn { self.at }
    pub fn coordinates(&self) -> FrameCoordinates { self.coordinates }

    pub async fn seal(
        self, epoch: WriterEpoch, record: &[u8], masking: bool, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        let plain = PreparedPlain::new(epoch, record, self.witnessed, masking)?;
        self.log.seal_plain(&self.stand, self.at, self.coordinates, plain, header).await
    }
}

/// The stored bytes a record may have so that one keeper append carries its frame. The rest of the append is for the
/// entry's tag, epoch and witnesses and for the frame's seal.
const RECORD_ROOM: usize = APPEND_BYTES - 64 * 1024;

/// What a record has that no keeper append can carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordExcess {
    /// The bytes found: as stored, or before compression where that bound is the one that is passed.
    pub bytes: usize,
    /// The bytes of that kind that the record may have.
    pub room: usize,
    /// The bound of the log that leaves this room.
    max: usize,
}

/// How far `record` is over what one keeper append can carry when `beside` more bytes go with it. It compresses as
/// [`PreparedPlain`] does, and only a record that does not fit as it is.
pub fn record_excess(record: &[u8], beside: usize) -> Result<Option<RecordExcess>> {
    let stored = record_step::remaining_bytes(RECORD_ROOM, beside);
    let decoded = record_step::remaining_bytes(MAX_DECODED_RECORD_BYTES, beside);
    match append_step::carriage(record.len(), stored, decoded) {
        append_step::Carriage::Whole => return Ok(None),
        append_step::Carriage::Never => {
            return Ok(Some(RecordExcess { bytes: record.len(), room: decoded, max: MAX_DECODED_RECORD_BYTES }));
        }
        append_step::Carriage::Compressed => {}
    }
    let packed = zstd::bulk::compress(record, 1)
        .map_err(|error| Anomaly::from_code(crate::errors::LOG_RECORD_COMPRESSION, error.to_string()))?;
    Ok(record_step::over_limit(packed.len(), stored).then_some(RecordExcess { bytes: packed.len(), room: stored, max: APPEND_BYTES }))
}

/// Refuses a record that no keeper append can carry, before anything is staged on it or sent.
pub fn require_record_fits(record: &[u8]) -> Result<()> {
    record_excess(record, 0)?.map_or(Ok(()), |excess| Err(segment_log_error(SegmentLogError::TooLarge { max: excess.max })))
}

/// What one record may still take before compression. A caller that knows a part of a record charges it here, so that a
/// record that cannot fit is refused before the rest of it is made. [`require_record_fits`] measures the whole.
pub struct RecordRoom(rtdb_value::budget::ByteBudget);

impl RecordRoom {
    /// The bytes of a whole record before compression.
    pub const BYTES: usize = MAX_DECODED_RECORD_BYTES;

    /// The bytes of a whole record as it is stored.
    pub const STORED: usize = RECORD_ROOM;

    pub fn whole() -> Self { Self(rtdb_value::budget::ByteBudget::new(MAX_DECODED_RECORD_BYTES as u64)) }

    pub fn take(&mut self, bytes: usize) -> Result<()> {
        if self.0.spend(bytes as u64) { return Ok(()); }
        Err(segment_log_error(SegmentLogError::TooLarge { max: MAX_DECODED_RECORD_BYTES }))
    }
}

/// Framed plaintext and the witnesses that the accepted record must retain.
pub struct PreparedPlain {
    bytes: Vec<u8>,
    witnessed: Vec<crate::FoldedWitness>,
}

impl PreparedPlain {
    fn new(epoch: WriterEpoch, record: &[u8], witnessed: Vec<crate::FoldedWitness>, masking: bool) -> Result<Self> {
        if record_step::over_limit(record.len(), MAX_DECODED_RECORD_BYTES) {
            return Err(segment_log_error(SegmentLogError::TooLarge { max: MAX_DECODED_RECORD_BYTES }));
        }
        let candidate = if record_step::try_compression(record.len(), APPEND_BYTES) {
            Some(zstd::bulk::compress(record, 1)
                .map_err(|error| Anomaly::from_code(crate::errors::LOG_RECORD_COMPRESSION, error.to_string()))?)
        } else {
            None
        };
        let bytes = encode_entry(masking, epoch.0, &witnessed, record, candidate.as_deref())?;
        Ok(Self { bytes, witnessed })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Builds both representations from one opening and charges replay for the stored size.
    pub fn finish_frame(
        self, opening: FrameOpening, ciphertext: Bytes, restore_opening: Option<RestoredRecordOpening>,
    ) -> Result<PreparedFrame> {
        if append_step::folds_twice(opening.header.idle_witness().is_some(), self.witnessed.is_empty()) {
            return Err(invalid_entry());
        }
        let digest = opening.header.digest();
        let mut witnessed = self.witnessed;
        witnessed.extend(idle_intervals(&opening.header));
        let stored = commitment::StoredFrame { opening, ciphertext: &ciphertext };
        let (record, accepted) = SealedRecord::of_frame(&stored, &self.bytes)?;
        Ok(PreparedFrame { record, accepted, digest, witnessed, restore_opening })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Framed {
    pub epoch: WriterEpoch,
    /// Its writer's word that the record hides something that an earlier one shows.
    pub masking: bool,
    pub witnessed: Vec<crate::FoldedWitness>,
    pub record: Vec<u8>,
}

impl SegmentLog {
    pub fn aligned(database: Uuid, replication: logkeeper_contract::Replication) -> Self {
        Self::new(database, replication, &rtdb_frame_evidence::frame_facts::AlignedFacts, &rtdb_format::log_record::AlignedRecordFacts)
    }

    pub fn new(
        database: Uuid, replication: logkeeper_contract::Replication,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
        record_facts: &'static dyn rtdb_format::log_record::RecordFacts,
    ) -> Self {
        Self { database, tail: Arc::default(), seat: None, protection: None,
            frame_facts, record_facts, fork_birth: None, replication }
    }

    pub fn facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.seat.as_ref().and_then(|seat| seat.log.scoped_heads())
            .map_or(self.frame_facts, |registers| registers.facts)
    }

    pub fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { self.record_facts }


    pub fn with_record_protection(self, protection: Arc<dyn commitment::RecordProtection>) -> Self {
        Self { protection: Some(protection), ..self }
    }

    /// Decodes a retained frame that already passed the log's seal and plaintext commitment checks.
    /// Returns the charge from that same opening.
    pub fn decode_record_frame(&self, bytes: &[u8]) -> Result<(FrameHeader, FrameCoordinates, Framed, u64)> {
        let (stored, charge) = commitment::StoredFrame::opened(bytes)?;
        let header = stored.opening.header;
        let framed = unframe_frame_payload(stored.ciphertext, &header)?;
        let coordinates = match &self.protection {
            Some(protection) => protection.coordinates(&header)?,
            None => header.coordinates()?,
        };
        Ok((header, coordinates, framed, charge))
    }

    /// Collects every witness `through` position independently confirmed folded by committed entries in `range`,
    /// including both ordinary folded witnesses and every carried round in an idle Beacon's `idle_rounds`.
    pub async fn folded_witness_through_in(
        &self,
        range: std::ops::RangeInclusive<Lsn>,
    ) -> Result<std::collections::BTreeSet<Lsn>> {
        let mut through = std::collections::BTreeSet::new();
        let mut records = self.records(range);
        while let Some(record) = records.next().await {
            let (_, bytes) = record.map_err(|error| match error {
                ScanError::Trimmed { floor } => segment_log_error(SegmentLogError::Trimmed { base: floor }),
                ScanError::Gap => segment_log_error(SegmentLogError::Unavailable),
                ScanError::Regressed => log_regressed("the retained history moved backwards during recovery"),
                ScanError::Read(error) => segment_log_error(error),
            })?;
            let (header, _, framed, _) = self.decode_record_frame(&bytes)?;
            for folded in framed.witnessed {
                through.insert(folded.through);
            }
            for round in header.idle_rounds() {
                through.insert(round.through);
            }
        }
        Ok(through)
    }

    /// Rechecks the positioned operation of a frame already opened by the log.
    pub fn validate_retained_operation(
        &self, operation: &rtdb_format::log_record::Record, header: &FrameHeader, at: Lsn,
    ) -> Result<()> {
        self.record_facts().require_extension()?;
        self.protection.as_ref().ok_or_else(rtdb_format::log_record::extension_unsupported)?
            .validate_retained_operation(operation, header, at)
    }

    /// The protection this log seals and opens its frames under: what a stage-2 shard's own database seals its frames
    /// under too, its keyring units named by the database and the stream (SHARD-v1 §3 step 4, §9 stage 2).
    pub fn protection(&self) -> Option<Arc<dyn commitment::RecordProtection>> { self.protection.clone() }

    pub fn set_fork_birth(&mut self, cut: rtdb_history::lineage::ForkedBirth, sealed_filter: Option<Bytes>) {
        self.fork_birth = Some((cut, sealed_filter));
    }

    pub fn fork_birth(&self) -> Option<rtdb_history::lineage::ForkedBirth> {
        self.fork_birth.as_ref().map(|(cut, _)| *cut)
    }

    /// The database this log belongs to, which an acknowledgement of its records names.
    pub fn database_id(&self) -> rtdb_value::coord::DatabaseId { rtdb_value::coord::DatabaseId::from_uuid(self.database) }

    /// This log with its appends going to `seat`'s segment.
    pub fn seated(&self, seat: SeatedLog) -> Self {
        // Old polls may still finish. Only clones of this seat share its wakeups.
        Self { seat: Some(seat), tail: Arc::default(), ..self.clone() }
    }

    pub fn seat(&self) -> Option<&SeatedLog> { self.seat.as_ref() }

    /// What a read through this log is about to observe: its seat's stand, or sealed storage alone.
    pub fn observe(&self) -> Observed {
        self.seat.as_ref().map_or(Observed(Observation::Sealed), SeatedLog::observe)
    }

    pub fn replication(&self) -> logkeeper_contract::Replication {
        self.seat.as_ref().map_or(self.replication, |seat| seat.log.verifier.now().replication())
    }

    /// The seat a page, an append or a drop goes through: a database with none reads only what storage holds.
    fn seated_on(&self) -> SegmentLogResult<&SeatedLog> {
        self.seat.as_ref().ok_or(SegmentLogError::Unavailable)
    }

    /// The cell's limits the seat's log names: none without a seat.
    fn seat_limits(&self) -> Option<crate::CellLimits> {
        self.seat.as_ref().map(|seat| seat.log.limits)
    }

    /// How long a silent writer may go on acting before another node's fence is admitted: the cell's `q`, or 0 when
    /// unseated.
    pub fn quiet_micros(&self) -> u64 {
        self.seat_limits().map_or(0, |limits| limits.quiet_micros)
    }

    /// The retained bytes the log lets one database hold.
    pub fn quota_bytes(&self) -> Option<u64> {
        self.seat_limits().map(|limits| limits.quota_bytes)
    }

    /// The head by the one reader rule, or `Fenced` once a successor holds the log.
    pub async fn head(&self) -> SegmentLogResult<Lsn> { self.held_end().await.map(|end| Lsn(end.head())) }

    /// The answer of the round that found the head on this seat's own segment.
    pub async fn held_end(&self) -> SegmentLogResult<crate::ends::FreshEnd> {
        match self.fresh_head().await? {
            FreshHead::Held { end, .. } => Ok(end),
            FreshHead::Fenced => Err(SegmentLogError::Fenced),
            FreshHead::Uncommitted => Err(SegmentLogError::Unavailable),
        }
    }

    /// The head by the one reader rule: a `Log::fresh` round sent after this call began, answered by an all-unfenced
    /// quorum with `commit ≥ target`. Never the seat's cached segment, which a successor may have fenced.
    ///
    /// The rounds and the waits for a roll are bounded, and a call that reaches a bound answers `Unavailable`. A round reads
    /// the head after it began, so each further round needs a whole roll that ended during the one before it.
    pub async fn fresh_head(&self) -> SegmentLogResult<FreshHead> {
        let seat = self.seated_on()?;
        let mut left = FRESH_ROUNDS;
        loop {
            left -= 1;
            if let Some(head) = self.fresh_round(seat, &seat.stand(), left).await? { return Ok(head); }
        }
    }

    /// One round of [`Self::fresh_head`], which `left` more may follow. `before` is the stand before the round, and `None`
    /// asks for another round.
    async fn fresh_round(&self, seat: &SeatedLog, before: &crate::seat::Stand, left: u8) -> SegmentLogResult<Option<FreshHead>> {
        let answered = match seat.log.head_reads().fresh(&seat.log.log_ref()).await {
            Err(Refusal::Unreachable) => return self.unanswered_head(seat).await.map(Some),
            answer => hot_answer(answer)?,
        };
        let named = answered.as_ref().map(|(segment, _)| *segment);
        // A roll of this seat installs its fresh segment before it publishes it: a round that found another segment
        // than the published one waits for the roll in flight before it reads the seat as fenced.
        let own = match named {
            Some(segment) if segment != seat.writer.stand().segment.id => seat.settled_stand().await?,
            _ => seat.writer.stand(),
        };
        let held = named.is_some_and(|segment| own.owns_segment(segment));
        match (round_step::judged(named.map(|segment| segment.0), own.segment.id.0, held, left), answered) {
            (round_step::Round::Own, Some((_, query))) => Ok(Some(seat.answered_head(&own, &query))),
            (round_step::Round::Again, _) => Ok(None),
            (round_step::Round::Own | round_step::Round::Open, _) => Err(SegmentLogError::Unavailable),
            (round_step::Round::Foreign, _) => {
                before.mark_fenced();
                Ok(Some(FreshHead::Fenced))
            }
        }
    }

    /// No round answers while the head still names a fenced segment no successor has replaced yet, nor while the seat's own
    /// segment holds records above its commit. The seat's own fence is final, so it settles that this seat no longer writes,
    /// though it answers no head; records above the commit are the tail moving.
    async fn unanswered_head(&self, seat: &SeatedLog) -> SegmentLogResult<FreshHead> {
        let own = seat.writer.stand();
        let query = seat.log.segments().query(&own.segment).await.map_err(|_| SegmentLogError::Unavailable)?;
        // A roll of this seat fences the segment itself before it publishes the next one.
        let stands = !query.fenced || seat.settled_stand().await?.segment.id == own.segment.id;
        match round_step::silent(query.fenced, stands, query.committed()) {
            round_step::Silence::Fenced => {
                own.mark_fenced();
                Ok(FreshHead::Fenced)
            }
            round_step::Silence::Uncommitted => Ok(FreshHead::Uncommitted),
            round_step::Silence::Open => Err(SegmentLogError::Unavailable),
        }
    }

    /// The frame at `at` if its page still names the same retained floor and ends there.
    pub async fn unchanged_tail(&self, at: Lsn, floor: Lsn) -> Result<Option<Bytes>> {
        let page = match self.page(None, at, 1, commitment::OpeningPurpose::Read).await {
            Ok(page) => page,
            Err(SegmentLogError::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(segment_log_error(error)),
        };
        Ok(page.unchanged_tail(at, floor))
    }

    /// Reads from `from` and takes the page only if it continues `stood`: the same segment's chain from there, or the
    /// segment whose genesis records exactly that end. A reader with no stand takes its first page's own opening, which
    /// the page proves on the segment's chain. RTDB joins that page to its root by the Fold's chain over the entries.
    async fn page(
        &self, stood: Option<Tail>, from: Lsn, limit: usize, purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Page> {
        let seat = self.seated_on()?;
        let stand = seat.stand();
        let floor = stand.floor();
        let (segment, sealed_end) = stand.segment_holding(from).ok_or(SegmentLogError::Trimmed { base: floor })?;
        let active = sealed_end.is_none();
        let page = match (seat.log.segments().read(segment, from, limit).await, sealed_end) {
            (Ok(page), _) => page,
            (Err(Refusal::Punctured), Some(end)) => {
                let base = record_step::puncture_floor(end.0).ok_or(SegmentLogError::Corrupted)?;
                return Err(SegmentLogError::Trimmed { base: Lsn(base) });
            }
            (Err(Refusal::Trimmed { base }), _) => return Self::trimmed_page(from, base, floor, active, stood),
            (Err(Refusal::Equivocated { sent, .. }), _) => return Err(self.commitment_fault(segment, from, *sent).await),
            (Err(error), _) => return Err(log_error(error)),
        };
        let mut tail = Self::opening_tail(&stand, stood, &page);
        tail.advance(segment.id, from, &page).map_err(log_error)?;
        self.release_page(page, segment, floor, active, tail, purpose).await
    }

    fn opening_tail(stand: &crate::seat::Stand, stood: Option<Tail>, page: &AcceptedPage) -> Tail {
        match stood {
            Some(stood) if stand.continues_across_empty(stood, page) => page.opening(),
            Some(stood) => stood,
            None => page.opening(),
        }
    }

    /// Only an active segment can be empty past the checkpoint.
    fn trimmed_page(from: Lsn, base: Lsn, floor: Lsn, active: bool, stood: Option<Tail>) -> SegmentLogResult<Page> {
        use crate::segment_step::{TrimmedPageStep, trimmed_page_step};
        use logkeeper_contract::TrimmedRead;
        let read = logkeeper_contract::trimmed_read(from.0, base.0);
        let below = matches!(read, TrimmedRead::BelowFloor { .. });
        match (trimmed_page_step(below, active, base.0), read) {
            (TrimmedPageStep::BelowFloor, _) => Err(SegmentLogError::Trimmed { base }),
            (TrimmedPageStep::ActiveEmpty, TrimmedRead::PastEnd { committed }) => {
                Ok(Page { floor, head: Lsn(committed), active, records: Vec::new(), ends: Vec::new(), tail: stood })
            }
            (TrimmedPageStep::Corrupted | TrimmedPageStep::ActiveEmpty, _) => Err(SegmentLogError::Corrupted),
        }
    }

    fn page_row(opened: &SegmentLogResult<Option<Bytes>>) -> page_step::Row {
        match opened {
            Ok(Some(_)) => page_step::Row::Open,
            Ok(None) => page_step::Row::Gone,
            Err(SegmentLogError::Extension { .. } | SegmentLogError::Unavailable) => page_step::Row::Held,
            Err(_) => page_step::Row::Faulty,
        }
    }

    async fn release_page(
        &self, page: AcceptedPage, segment: &SegmentRef, floor: Lsn, active: bool, tail: Tail,
        purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Page> {
        let mut records = Vec::with_capacity(page.records.len());
        let mut ends = Vec::with_capacity(page.records.len());
        // The first position after the rows at the start of the page whose keys are gone.
        let mut left_from = None;
        for &(at, ref record) in &page.records {
            let batch = page.packet(at).ok_or(SegmentLogError::Corrupted)?;
            let opened = self.open_frame_for(at, record, segment, batch, purpose).await;
            let row = Self::page_row(&opened);
            match (page_step::release(records.is_empty(), left_from.is_some(), row), opened) {
                (page_step::Step::Take, Ok(Some(bytes))) => {
                    records.push((at, bytes));
                    ends.push(ConsumedTo::of(&page, batch, at));
                }
                (page_step::Step::Stop, _) => break,
                (page_step::Step::Pass, _) => left_from = Some(Lsn(rtdb_value::counter::next_or_last(at.0))),
                (page_step::Step::Take | page_step::Step::Refuse, Err(error)) => return Err(error),
                (page_step::Step::Take | page_step::Step::Refuse, Ok(_)) => return Err(SegmentLogError::Corrupted),
            }
        }
        if let Some(base) = left_from { return Err(SegmentLogError::Trimmed { base }); }
        let tail = record_step::complete_tail(records.len(), page.records.len(), tail);
        Ok(Page { floor, head: page.committed, active, records, ends, tail })
    }

    pub fn watch_applied(&self, clock: std::sync::Arc<dyn logkeeper_effects::Monotonic>, applied: tokio::sync::watch::Receiver<Lsn>) -> AppliedWatch {
        AppliedWatch { clock, applied, db_log: self.clone() }
    }

    /// Waits until `until` for a committed record after `applied`, sharing one
    /// log long poll among this log's concurrent waiters.
    /// A caught-up log holds the waiter until `until`: the poll repeats with bounded exponential backoff, never spinning.
    pub async fn wait_after(&self, applied: Lsn, until: logkeeper_effects::Tick) -> Result<()> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let clock = seat.log.monotonic.as_ref();
        let tail = &*self.tail;
        let mut found = tail.found.subscribe();
        // Only a poll that ends after this wait began counts.
        found.mark_unchanged();
        loop {
            let ended = tail.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if let Ok(guard) = tail.polling.try_lock() {
                let _polling = Polling { guard: Some(guard), ended: &tail.ended };
                return poll_committed(clock, &tail.found, applied, until, || self.committed_after(applied)).await;
            }
            tokio::select! {
                biased;
                () = clock.sleep_until(until) => return Ok(()),
                _ = found.changed() => {
                    if record_step::poll_complete(*found.borrow_and_update(), applied.0, false) {
                        return Ok(());
                    }
                }
                _ = &mut ended => {}
            }
        }
    }

    /// The highest position the log holds committed, read by one page after `applied`: past `applied` when a record
    /// follows it. A reader below the retained floor also has a record to apply. A page that shows a commit past `applied`
    /// and holds no record of it is no answer, and refuses.
    async fn committed_after(&self, applied: Lsn) -> Result<Lsn> {
        let from = next(applied)?;
        match self.page(None, from, 1, commitment::OpeningPurpose::Read).await {
            Ok(page) => match page_step::after(applied.0, page.head.0, page.records.is_empty()) {
                page_step::After::Quiet(seen) | page_step::After::News(seen) => Ok(Lsn(seen)),
                page_step::After::Unread => Err(segment_log_error(SegmentLogError::Unavailable)),
            },
            Err(SegmentLogError::Trimmed { .. }) => Ok(from),
            Err(error) => Err(segment_log_error(error)),
        }
    }

    /// Attempts the fenced tail segments within the checkpoint and the writer's read bound, oldest first.
    /// Each drop must obtain admission and settle independently, and the first that does not drop stops the pass.
    pub async fn drop_covered<Drop>(
        &self, coverage: &logkeeper_contract::Checkpoint, through: Lsn,
        drop_segment: impl Fn(SegmentRef, Lsn) -> Drop + Send,
    ) -> std::result::Result<(), DropCoveredError>
    where
        Drop: Future<Output = std::result::Result<DropDisposition, DropCoveredError>> + Send,
    {
        let seat = self.seated_on().map_err(DropCoveredError::Log)?;
        let stand = seat.stand();
        let nexts = stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment)).map(|segment| segment.genesis.base.0).collect();
        // Drops stay an oldest-first prefix of the tail: a failover's predecessor walk stops at the first dropped
        // segment, so a segment left behind an undropped older one would leave no writer's tail holding the older.
        let mut pass = drop_step::DropPass::begin(nexts, coverage.through.0, through.0);
        let mut failure = None;
        while let Some((at, end)) = pass.asks() {
            let Some(segment) = stand.tail.get(at) else { break };
            match drop_segment(segment.clone(), Lsn(end)).await {
                Ok(DropDisposition::Dropped) => pass.went(),
                Ok(DropDisposition::StillNeeded | DropDisposition::Pending) => break,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        let dropped: Vec<_> = stand.tail.iter().take(pass.gone).map(|segment| segment.id).collect();
        seat.writer.forget(&dropped);
        failure.map_or(Ok(()), Err)
    }

    async fn verify_idle_stamp_chains(seat: &SeatedLog, segment: &SegmentRef, stamps: &Stamps) -> Result<()> {
        let mut chains = std::collections::BTreeMap::new();
        chains.insert(segment.genesis.predecessor_end(), logkeeper_contract::chain_base(segment.id));
        for stamp in &stamps.stamps {
            let chain = match chains.get(&stamp.accepted) {
                Some(chain) => *chain,
                None => {
                    let seal = seat.writer.committed_seal(stamp.accepted).await.map_err(crate::time::unwitnessed)?;
                    if seal.last != stamp.accepted || VerifiedSeal::verify(&segment.genesis, &seal).is_err() {
                        return Err(invalid_entry());
                    }
                    chains.insert(stamp.accepted, seal.chain);
                    seal.chain
                }
            };
            if chain != stamp.chain { return Err(invalid_entry()); }
        }
        Ok(())
    }

    /// Samples the seated log's keepers for an on-demand Beacon, validating
    /// pure-signed X-7 cluster consistency, verifying committed stamp chains
    /// BEFORE observing keeper-signed bounds into the fleet envelope, and
    /// preserving the required per-answer [`DatabaseLog::policy_floor`] without
    /// feeding fleet signed bounds back into the skew policy floor.
    pub async fn sample_idle_time(&self) -> Result<IdleTimeSample> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let stand = seat.stand();
        let segment = &stand.segment;
        let crate::time::FreshStamps { stamps, round } = seat.log.fresh_stamps(segment).await?;
        Self::verify_idle_stamp_chains(seat, segment, &stamps).await?;
        let round = seat.log.take_round(round)?.strengthen_policy(seat.log.policy_floor()).map_err(crate::time::unwitnessed)?;
        seat.require_current().map_err(segment_log_error)?;
        if !seat.stand().same_opening(&stand) { return Err(crate::no_writer()); }
        Ok(IdleTimeSample { opening: stand.opening(), database: self.database, stamps, round, min_strict_floor: None })
    }

    fn require_idle_sample_stand(&self, sample: &IdleTimeSample) -> Result<(&SeatedLog, Arc<crate::seat::Stand>)> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let stand = seat.stand();
        seat.require_current().map_err(segment_log_error)?;
        if !crate::segment_step::idle_sample_matches(
            sample.database == self.database,
            sample.stamps.segment == stand.segment.id,
            stand.matches_opening(&sample.opening),
        ) {
            return Err(crate::no_writer());
        }
        Ok((seat, stand))
    }

    fn header_for_round(stand: &crate::seat::Stand, segment: SegmentId) -> Result<logkeeper_contract::SegmentHeader> {
        if segment == stand.segment.id {
            return Ok(stand.segment.genesis.header());
        }
        stand.tail.iter().find(|item| item.id == segment)
            .map(|item| item.genesis.header())
            .ok_or_else(crate::no_writer)
    }

    /// Projects the exact durable idle Beacon lower and upper bounds that
    /// sealing `sample` on the current seated log would produce, accounting for
    /// both any in-flight policy floor widening and any pending unfolded append
    /// rounds (including rolled-over predecessor tail segments).
    pub fn project_idle_beacon(&self, sample: &IdleTimeSample) -> Result<IdleBeaconProjection> {
        let (seat, stand) = self.require_idle_sample_stand(sample)?;
        let policy_floor = sample.policy_floor().union(seat.log.policy_floor())
            .ok_or_else(|| crate::time::unwitnessed("invalid idle Beacon policy floor"))?;
        let strengthened = sample.round.strengthen_policy(policy_floor).map_err(crate::time::unwitnessed)?;
        let mut lower = strengthened.earliest_end_us();
        let upper = strengthened.latest_begin_us();
        for round in &seat.witnessed.peek_unfolded_rounds() {
            let header = Self::header_for_round(&stand, round.stamps.segment)?;
            let bound = round.stamps.append_lower_bound(&header, seat.log.verifier.now(), policy_floor)
                .map_err(crate::time::unwitnessed)?;
            lower = lower.max(bound.as_micros());
        }
        Ok(IdleBeaconProjection {
            policy_floor,
            lower: rtdb_value::timestamp::Timestamp(lower),
            upper: rtdb_value::timestamp::Timestamp(upper.max(lower)),
        })
    }

    fn collect_idle_tail_headers(
        stand: &crate::seat::Stand, rounds: &[rtdb_frame_evidence::frame_header::IdleRound],
    ) -> Result<std::collections::BTreeMap<SegmentId, logkeeper_contract::SegmentHeader>> {
        let ids: std::collections::BTreeSet<_> = rounds.iter()
            .map(|round| round.stamps.segment)
            .filter(|id| *id != stand.segment.id)
            .collect();
        ids.into_iter().map(|id| Self::header_for_round(stand, id).map(|header| (id, header))).collect()
    }

    fn check_idle_beacon_floor(proven_us: i64, min_strict_floor: Option<rtdb_value::timestamp::Timestamp>) -> Result<()> {
        match crate::segment_step::check_idle_floor(proven_us, min_strict_floor.map(|floor| floor.0)) {
            crate::segment_step::IdleFloorVerdict::Valid => Ok(()),
            crate::segment_step::IdleFloorVerdict::Overflow => Err(invalid_entry()),
            crate::segment_step::IdleFloorVerdict::Superseded => Err(Anomaly::from_code(
                crate::errors::IDLE_BEACON_SUPERSEDED,
                "The idle Beacon no longer strictly advances the committed time floor under current policy",
            )),
        }
    }

    /// Seals a Beacon's checked time together with every unabsorbed append witness.
    pub async fn frame_idle_beacon(
        &self, at: Lsn, coordinates: rtdb_frame_evidence::frame_header::FrameCoordinates, epoch: WriterEpoch,
        record: &[u8], sample: IdleTimeSample,
    ) -> Result<PreparedFrame> {
        let (seat, stand) = self.require_idle_sample_stand(&sample)?;
        let pending = seat.witnessed.peek_unfolded_rounds();
        let pending_throughs: Vec<Lsn> = pending.iter().map(|round| round.through).collect();
        let mut rounds = pending;
        rounds.push(rtdb_frame_evidence::frame_header::IdleRound { through: at, stamps: sample.stamps });
        let tail = Self::collect_idle_tail_headers(&stand, &rounds)?;
        let floor = sample.round.policy_floor().union(seat.log.policy_floor()).ok_or_else(invalid_entry)?;
        let (genesis, tail_headers) = (stand.segment.genesis.header(), (!tail.is_empty()).then_some(&tail));
        let judge = rtdb_frame_evidence::frame_header::RoundJudge::Fresh(seat.log.verifier.now());
        let Some(proven) = rtdb_frame_evidence::frame_header::derive_idle_witness(&genesis, tail_headers, &rounds, at, judge, floor) else {
            return Err(match rtdb_frame_evidence::frame_header::split_history(&genesis, tail_headers, &rounds, judge) {
                Some(found) => segment_log_error(self.split_history(at, Box::new(found)).await),
                None => invalid_entry(),
            });
        };
        Self::check_idle_beacon_floor(proven.as_micros(), sample.min_strict_floor)?;
        let header = HeaderInput::Idle { time: rtdb_value::timestamp::Timestamp(proven.as_micros()), floor, rounds, tail };
        let plain = PreparedPlain::new(epoch, record, Vec::new(), false)?;
        let framed = self.seal_plain(&stand, at, coordinates, plain, header).await?;
        seat.witnessed.mark_unfolded_carried(at, &pending_throughs);
        Ok(framed)
    }

    /// The log record carrying `record`, a writer's encoded record, under `epoch` at `lsn`, with the witnesses it folds.
    /// `coordinates` place it on the version line; its header carries them, and its seal binds them.
    /// A seated writer's entry folds its seat's unfolded witness, which the writer applies too, so it applies the same
    /// witness replay will; one that does not `fold_witness` carries none.
    /// `masking` is the writer's classification of the record, which the frame carries under its seal. The keepers do not see it.
    pub async fn frame(
        &self, lsn: Lsn, coordinates: FrameCoordinates, epoch: WriterEpoch, record: &[u8], fold_witness: bool,
        masking: bool, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        let plain = self.prepare_plain(lsn, epoch, record, fold_witness, masking)?;
        let stand = self.seated_on().map_err(segment_log_error)?.stand();
        self.seal_plain(&stand, lsn, coordinates, plain, header).await
    }

    /// Every eligible frame carries outstanding witnesses until a carrying append commits.
    pub fn capture_frame(self: &Arc<Self>, at: Lsn, coordinates: FrameCoordinates, fold_witness: bool) -> Result<CapturedFrame> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let witnessed = if fold_witness {
            seat.witnessed.unfolded_under(at, seat.log.policy_floor())
        } else {
            seat.witnessed.uncarry(at);
            Vec::new()
        };
        Ok(CapturedFrame { log: Arc::clone(self), stand: seat.stand(), at, coordinates, witnessed })
    }

    /// Frames the record and folds the seat's outstanding witnesses when requested by the appender.
    pub fn prepare_plain(
        &self, lsn: Lsn, epoch: WriterEpoch, record: &[u8], fold_witness: bool, masking: bool,
    ) -> Result<PreparedPlain> {
        let witnessed = match &self.seat {
            Some(seat) if fold_witness => seat.witnessed.unfolded_under(lsn, seat.log.policy_floor()),
            Some(seat) => {
                seat.witnessed.uncarry(lsn);
                Vec::new()
            }
            None => Vec::new(),
        };
        PreparedPlain::new(epoch, record, witnessed, masking)
    }

    async fn seal_plain(
        &self, stand: &crate::seat::Stand, lsn: Lsn, coordinates: FrameCoordinates, plain: PreparedPlain, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        use commitment::SealHeader;

        let protection = self.protection.as_ref().ok_or_else(crate::no_writer)?;
        let seat = self.seated_on().map_err(segment_log_error)?;
        let genesis = &stand.segment.genesis;
        let segment = genesis.id();
        let address = coordinates.address(lsn)?;
        let (opening, ciphertext, restore_opening) = match header {
            HeaderInput::Genesis { birth, filter } => {
                let filter = filter.map(|filter| {
                    self.fork_birth.as_ref().and_then(|(_, staged)| staged.as_deref())
                        .map(|staged| (filter, staged)).ok_or_else(crate::seal_pack::malformed)
                }).transpose()?;
                let encode = |digest, derived| Self::genesis_header(segment, birth, coordinates, digest, derived);
                protection.seal(lsn, address, SealHeader::Genesis { filter, encode: &encode }, plain.bytes()).await?
            }
            HeaderInput::Idle { time, floor, rounds, tail } => {
                let encode = |digest| {
                    let header = FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: rounds.clone(),
                        time: ContinuingTime::Idle(time), coordinates, digest,
                        commitment: HeaderCommitment::idle(floor, tail.clone()) });
                    header.sealed_idle_witness(&genesis.header(), lsn, seat.log.verifier.now()).ok_or_else(invalid_entry)?;
                    Ok(header)
                };
                protection.seal(lsn, address, SealHeader::Continuing(&encode), plain.bytes()).await?
            }
            HeaderInput::Continuing { time, decision } => {
                let encode = |digest| Ok(FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
                    time, coordinates, digest, commitment: rtdb_frame_evidence::frame_header::commitment::of_decision(decision),
                }));
                protection.seal(lsn, address, SealHeader::Continuing(&encode), plain.bytes()).await?
            }
            HeaderInput::Restored { fields } => {
                let encode = |digest, restore| Ok(FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
                    time: ContinuingTime::Untimed, coordinates, digest,
                    commitment: Some(HeaderCommitment::Restore(restore)),
                }));
                protection.seal(lsn, address, SealHeader::Restored { fields, encode: &encode }, plain.bytes()).await?
            }
        };
        plain.finish_frame(opening, ciphertext, restore_opening)
    }

    fn genesis_header(
        segment: SegmentId, birth: rtdb_history::lineage::Birth, coordinates: FrameCoordinates,
        digest: [u8; 32], derived: Option<rtdb_history::lineage::FilterDigest>,
    ) -> Result<FrameHeader> {
        if !record_step::filter_matches(birth.filter_digest().map(|d| d.0), derived.map(|d| d.0)) {
            return Err(crate::seal_pack::malformed());
        }
        Ok(FrameHeader::Genesis { segment, birth, coordinates, digest })
    }

    pub async fn open_restore_opening(
        &self, page: &AcceptedPage, at: Lsn, segment: &SegmentRef,
    ) -> SegmentLogResult<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
        let (record, batch) = commitment::accepted_row(page, segment, at).ok_or(SegmentLogError::Corrupted)?;
        self.open_restore_row(at, record, segment, batch).await
    }

    async fn open_restore_row(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
        let (frame, protection) = self.verified_record(at, record, segment, batch).await?;
        match protection.open_restore_opening(at, &frame.opening, &record.plain_commit, frame.ciphertext, self.record_facts()).await {
            Ok(opening) => Ok(opening),
            Err(error) if error.has_detail(public::PLAIN_COMMITMENT) => Err(self.commitment_fault(segment, at, batch.seal()).await),
            Err(error) if error.category() == AnomalyCategory::Unavailable => Err(SegmentLogError::Unavailable),
            Err(error) => Err(ExtensionKind::from_opening_error(error, at)),
        }
    }

    pub async fn open_frame(&self, page: &AcceptedPage, at: Lsn, segment: &SegmentRef) -> SegmentLogResult<Option<Bytes>> {
        let (record, batch) = commitment::accepted_row(page, segment, at).ok_or(SegmentLogError::Corrupted)?;
        self.open_frame_for(at, record, segment, batch, commitment::OpeningPurpose::Read).await
    }

    async fn open_frame_for(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
        purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Option<Bytes>> {
        let (frame, protection) = self.verified_record(at, record, segment, batch).await?;
        let Some(plain) = self.open_verified(at, record, segment, batch, &frame, protection, purpose).await? else { return Ok(None); };
        frame.reopen(&record.bytes, &plain)
            .map(Some).map_err(|_| SegmentLogError::Corrupted)
    }

    async fn open_verified(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
        frame: &commitment::StoredFrame<'_>, protection: &dyn commitment::RecordProtection, purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Option<Bytes>> {
        if frame.opening.header.idle_witness().is_some() {
            let seat = self.seated_on()?;
            match frame.opening.header.checked_idle_witness_bound(
                &segment.genesis.header(),
                at,
                seat.log.verifier.as_ref(),
            ) {
                Ok(_) => (),
                Err(IdleRefusal::SplitHistory(found)) => return Err(self.split_history(at, found).await),
                Err(IdleRefusal::Unproven) => return Err(SegmentLogError::Corrupted),
            }
        }
        self.open_protected(at, record, segment, batch, frame, protection, purpose).await
    }

    /// Opens a frame whose header is checked.
    async fn open_protected(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
        frame: &commitment::StoredFrame<'_>, protection: &dyn commitment::RecordProtection, purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Option<Bytes>> {
        match protection.open(at, &frame.opening, &record.plain_commit, frame.ciphertext, self.record_facts(), purpose).await {
            Ok(plain) => Ok(plain),
            Err(error) if error.has_detail(public::PLAIN_COMMITMENT) => Err(self.commitment_fault(segment, at, batch.seal()).await),
            Err(error) if error.category() == AnomalyCategory::Unavailable => Err(SegmentLogError::Unavailable),
            Err(error) => Err(ExtensionKind::from_opening_error(error, at)),
        }
    }

    /// Validate the stored envelope before asking the stream's interpreter to admit its header.
    async fn verified_record<'a>(
        &self, at: Lsn, record: &'a KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<(commitment::StoredFrame<'a>, &dyn commitment::RecordProtection)> {
        let frame = match commitment::verify_stored_frame(segment, at, record, batch, self.replication()) {
            Ok((ciphertext, verified, _)) => commitment::StoredFrame { opening: verified.into_opening(), ciphertext },
            Err(_) => return Err(self.commitment_fault(segment, at, batch.seal()).await),
        };
        let header = &frame.opening.header;
        let protection = self.protection.as_deref();
        let place = Self::frame_place(at, header, protection);
        match (frame_step::opens(protection.is_some(), place), protection) {
            (Opens::Yes, Some(protection)) => Ok((frame, protection)),
            (Opens::Extension, _) => Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }),
            (Opens::Fault, _) => Err(self.commitment_fault(segment, at, batch.seal()).await),
            (Opens::Unprotected | Opens::Yes, _) => Err(SegmentLogError::Corrupted),
        }
    }

    fn frame_place(at: Lsn, header: &FrameHeader, protection: Option<&dyn commitment::RecordProtection>) -> Place {
        use crate::segment_step::{ExtensionPlace, extension_place};
        let required = header.requires_extension();
        let address = protection.filter(|_| required)
            .map(|port| port.coordinates(header).and_then(|coordinates| coordinates.address(at)));
        let unsupported = matches!(&address, Some(Err(error)) if error.code == rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
        match extension_place(required, protection.is_some(), matches!(address, Some(Ok(_))), unsupported) {
            ExtensionPlace::Aligned => Place::Aligned,
            ExtensionPlace::Told => Place::Told,
            ExtensionPlace::Uninstalled => Place::Uninstalled,
            ExtensionPlace::Malformed => Place::Malformed,
        }
    }

    async fn commitment_fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) -> SegmentLogError {
        if let Some(seat) = &self.seat { drop(seat.writer.withdraw().await); }
        if let Some(protection) = &self.protection { protection.fault(segment, at, seal).await; }
        SegmentLogError::Equivocated { held: None, sent: seal }
    }

    /// Hands on the evidence before the refusal leaves. The writer is not withdrawn: the votes are the keepers'.
    async fn split_history(&self, at: Lsn, found: Box<rtdb_frame_evidence::frame_header::SplitHistory>) -> SegmentLogError {
        if let Some(protection) = &self.protection { protection.split_history(at, &found).await; }
        SegmentLogError::SplitHistory(found)
    }

    /// Destroys the key of `segment`'s record at `at`, which `basis` must cover.
    pub async fn puncture_frame(&self, page: &AcceptedPage, at: Lsn, segment: &SegmentRef, basis: &crate::TrimBasis) -> Result<()> {
        let released = basis.release(segment, at).ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
        self.puncture_accepted(page, released, segment).await
    }

    /// A puncture with no basis, for tests of the record itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn puncture_fixture(&self, page: &AcceptedPage, at: Lsn, segment: &SegmentRef) -> Result<()> {
        self.puncture_accepted(page, crate::ReleasedRecord::fixture(at), segment).await
    }

    async fn puncture_accepted(&self, page: &AcceptedPage, released: crate::ReleasedRecord, segment: &SegmentRef) -> Result<()> {
        let (record, batch) = commitment::accepted_row(page, segment, released.at())
            .ok_or_else(|| segment_log_error(SegmentLogError::Corrupted))?;
        self.puncture_row(released, record, segment, batch).await
    }

    async fn puncture_row(
        &self, released: crate::ReleasedRecord, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> Result<()> {
        let at = released.at();
        let (frame, protection) = self.verified_record(at, record, segment, batch).await.map_err(segment_log_error)?;
        let fault = match self.open_verified(at, record, segment, batch, &frame, protection, commitment::OpeningPurpose::Read).await {
            Ok(None) => return Ok(()),
            Ok(Some(_)) => None,
            Err(error @ SegmentLogError::Equivocated { .. }) => Some(error),
            Err(error) => return Err(segment_log_error(error)),
        };
        protection.puncture(released, &frame.opening, frame.ciphertext, self.record_facts()).await?;
        match fault {
            Some(error) => Err(segment_log_error(error)),
            None => Ok(()),
        }
    }

    /// The one append path with nothing in flight: [`Self::send`], waiting for room while the seat is full, then the
    /// batch's outcome. After a possibly held prefix the caller recovers the installed cut
    /// and replays its receipts before deciding any missing request anew.
    pub async fn append(&self, records: SealedRows) -> SegmentLogResult<Lsn> {
        let observed = self.append_witnessed(records).await?;
        self.seated_on()?.require_settlement(&observed.packets)?;
        Ok(observed.head)
    }

    /// As `append`, with the observed head, signed positions, and authority status of its final group.
    pub async fn append_witnessed(
        &self, records: SealedRows,
    ) -> SegmentLogResult<ObservedAppend> {
        let records = Arc::new(records);
        loop {
            match self.send_shared(Arc::clone(&records), AppendKind::Other).await.map_err(AppendFailure::into_error)? {
                Claim::Sent(pending) => return pending.await.map_err(AppendFailure::into_error),
                Claim::Busy => self.ready().await,
            }
        }
    }

    /// Resolves once [`Self::send`] would claim: the seat's capability is free and has room (`Seat::ready`). A caller
    /// with batches in flight awaits the oldest of them instead.
    pub async fn ready(&self) {
        if let Some(seat) = &self.seat {
            seat.writer.ready().await;
        }
    }

    /// Logkeeper API-v1 §5.4: claims `records`, each at its position, the first after every batch claimed before, and
    /// sends them without waiting for their outcome, so several batches may be in flight. A batch is split only at the
    /// log's record and byte limits, each group one Logkeeper append; the [`SegmentPending`] resolves once every group
    /// returned, in position order.
    ///
    /// [`Claim::Busy`] claims nothing: the seat is rolling or full. A refusal of the first group claims nothing and is
    /// returned here. The failure says whether that is certain ([`AppendFailure`]).
    /// Once a group is claimed, the batch is the caller's: a later group waits for room in the seat's pipeline. After a busy or expired group the pending batch refills freed slots with segment-bound frames
    /// and sends unframed groups through the rolling [`Seat::append`] with no outstanding sends.
    /// [`SegmentPending::holds`] prevents the caller from sending behind that suffix. Any other refusal
    /// of a later group leaves the batch partly sent, so its outcome is unknown.
    ///
    /// [`Seat::append`]: crate::seat::Seat::append
    pub async fn send(&self, records: SealedRows, kind: AppendKind) -> std::result::Result<Claim, AppendFailure> {
        self.send_shared(Arc::new(records), kind).await
    }

    /// Retains the caller's exact batch across retries. Only the Logkeeper port needs
    /// owned record descriptors, whose Bytes share the sealed payloads.
    pub async fn send_shared(&self, records: Arc<SealedRows>, kind: AppendKind) -> std::result::Result<Claim, AppendFailure> {
        let ceiling = self.seated_on().map_err(AppendFailure::Definite)?.log.bounded_append(None);
        self.send_shared_with_ceiling(records, kind, ceiling).await
    }

    pub async fn send_shared_with_ceiling(
        &self, records: Arc<SealedRows>, kind: AppendKind, max_wall_us: Option<i64>,
    ) -> std::result::Result<Claim, AppendFailure> {
        self.send_shared_until(records, kind, max_wall_us, std::future::pending()).await
    }

    /// The same, for a caller that can be asked to stop. A later group that waits for room while none of the batch is in
    /// flight gives up once `stops` resolves. The groups before it landed, so the outcome of the batch is unknown.
    pub async fn send_shared_until(
        &self, records: Arc<SealedRows>, kind: AppendKind, max_wall_us: Option<i64>,
        stops: impl Future<Output = ()> + Send + 'static,
    ) -> std::result::Result<Claim, AppendFailure> {
        let seat = self.seated_on().map_err(AppendFailure::Definite)?.clone();
        let mut groups = append_group_ranges(&records).map_err(AppendFailure::Definite)?.into_iter();
        let empty = || AppendFailure::Definite(SegmentLogError::Unavailable);
        let first_at = records.first().ok_or_else(empty)?.0;
        let last = records.last().ok_or_else(empty)?.0;
        let mut sent = Vec::new();
        let mut deferred = Vec::new();
        let mut refused = None;
        while let Some(range) = groups.next() {
            let group = records.group(range.clone());
            match seat.send_group(group, kind, max_wall_us).await {
                Ok(pending) => sent.push(pending),
                Err(error) => match send_step::opening(untaken(&error), !sent.is_empty()) {
                    send_step::Opening::Unclaimed => return Ok(Claim::Busy),
                    send_step::Opening::Defer => {
                        deferred.push(range);
                        deferred.extend(groups.by_ref());
                    }
                    send_step::Opening::Refused => return Err(AppendFailure::of(error)),
                    send_step::Opening::Partly => refused = Some(error),
                },
            }
            if record_step::stop_sending(refused.is_some(), deferred.len()) {
                break;
            }
        }
        let holds = !deferred.is_empty();
        let sent_stand = sent
            .first()
            .map(|pending| Arc::clone(pending.stand()))
            .unwrap_or_else(|| seat.stand());
        let completed_stand = Arc::clone(&sent_stand);
        let outcome = async move {
            let mut stops = std::pin::pin!(stops);
            let mut landed = Landed::open(first_at);
            let _ = async {
                if record_step::single_reply(sent.len(), holds, refused.is_some()) && let Some(pending) = sent.pop() {
                    landed.group(pending.await)?;
                    return Ok::<(), ()>(());
                }
                let mut inflight = sent.into_iter().collect::<FuturesOrdered<_>>();
                if let Some(error) = refused {
                    let _ = landed.drain(&mut inflight).await;
                    landed.record_send_error(error, &completed_stand);
                    return Err(());
                }
                // The first deferred send already encountered Busy or Expired. Release one
                // slot before retrying it, keeping the rest of the prefix in flight.
                if holds && let Some(outcome) = inflight.next().await {
                    landed.step(&mut inflight, outcome).await?;
                }
                for range in deferred {
                    let current_stand = seat.stand();
                    let ends = match send_step::seat(
                        seat.writer.is_withdrawn(), current_stand.fence_seen(), current_stand.unknown_seen(),
                    ) {
                        send_step::Seat::Sends => None,
                        send_step::Seat::Gone => Some(WriteError::Definite(Refusal::Fenced)),
                        send_step::Seat::InDoubt => Some(WriteError::unknown(UnknownCause::Append)),
                    };
                    if let Some(error) = ends {
                        let _ = landed.drain(&mut inflight).await;
                        landed.record_send_error(error, &current_stand);
                        return Err(());
                    }
                    let group = records.group(range);
                    // A frame bound to this segment cannot roll on pending expiry. Refill the
                    // seat in order, never waiting for the capability while still holding it.
                    if group.sealed_for().is_bound() {
                        loop {
                            match seat.send_group(group, kind, max_wall_us).await {
                                Ok(pending) => inflight.push_back(pending),
                                Err(error) => match send_step::refill(untaken(&error), !inflight.is_empty()) {
                                    send_step::Refill::Settle => {
                                        if let Some(outcome) = inflight.next().await {
                                            landed.step(&mut inflight, outcome).await?;
                                        }
                                        continue;
                                    }
                                    send_step::Refill::Wait => {
                                        tokio::select! {
                                            biased;
                                            () = seat.writer.ready() => {}
                                            () = &mut stops => {
                                                landed.record_send_error(WriteError::Definite(Refusal::Busy), &seat.stand());
                                                return Err(());
                                            }
                                        }
                                        continue;
                                    }
                                    send_step::Refill::Stop => {
                                        let _ = landed.drain(&mut inflight).await;
                                        landed.record_send_error(error, &seat.stand());
                                        return Err(());
                                    }
                                },
                            }
                            break;
                        }
                        continue;
                    }
                    landed.drain(&mut inflight).await?;
                    landed.group(seat.append_group(group, kind, max_wall_us).await)?;
                }
                landed.drain(&mut inflight).await
            }.await;
            let completed = seat.writer.append_tick();
            CompletedAppend {
                writer: Arc::clone(&seat.writer),
                sent_stand: completed_stand,
                landed: Some(landed),
                completed,
            }
        };
        Ok(Claim::Sent(SegmentPending {
            last,
            holds,
            sent_stand,
            outcome: Box::pin(outcome),
            finished: false,
        }))
    }
}

/// [`SegmentLog::send`]'s answer: the batch is in flight, or nothing was claimed while the seat is rolling or full.
#[must_use]
pub enum Claim {
    Sent(SegmentPending),
    Busy,
}

/// Why the seat did not take a group.
fn untaken(error: &WriteError) -> send_step::Untaken {
    match error {
        WriteError::Definite(Refusal::Busy) => send_step::Untaken::Busy,
        WriteError::Definite(Refusal::Expired) => send_step::Untaken::Expired,
        WriteError::Definite(_) | WriteError::Unknown(_) => send_step::Untaken::Other,
    }
}

/// One batch in flight on the seat (Logkeeper API-v1 §5.4).
/// Observe claims oldest first, either by awaiting them directly or by observing their completions.
/// Dropping a pending batch before it finishes marks the sending stand unknown immediately.
#[must_use = "dropping a SegmentPending does not withdraw its batch; await it to learn its outcome"]
pub struct SegmentPending {
    last: Lsn,
    holds: bool,
    sent_stand: Arc<crate::seat::Stand>,
    outcome: std::pin::Pin<Box<dyn Future<Output = CompletedAppend> + Send>>,
    finished: bool,
}

impl SegmentPending {
    /// Capture the first actual claim before a separate task begins driving it.
    pub fn sending_stand(&self) -> Arc<crate::seat::Stand> { Arc::clone(&self.sent_stand) }

    /// The batch's last position.
    pub fn last(&self) -> Lsn { self.last }

    /// A deferred suffix still owns the next positions. Nothing may be sent behind it until it returns.
    pub fn holds(&self) -> bool { self.holds }

    /// Drive the claimed groups without publishing their witnesses to the writer.
    /// The ordered owner must observe every completion in claim order, including failures.
    pub async fn complete(mut self) -> CompletedAppend {
        let completed = self.outcome.as_mut().await;
        self.finished = true;
        completed
    }
}

impl Drop for SegmentPending {
    fn drop(&mut self) {
        if !self.finished {
            self.sent_stand.mark_unknown();
        }
    }
}

impl Future for SegmentPending {
    type Output = std::result::Result<ObservedAppend, AppendFailure>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        match self.outcome.as_mut().poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(completed) => {
                self.finished = true;
                std::task::Poll::Ready(completed.observe())
            }
        }
    }
}

impl fmt::Debug for SegmentPending {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("SegmentPending").field("last", &self.last).field("holds", &self.holds).finish_non_exhaustive()
    }
}

/// How a sent batch failed. The writer claims its positions again only after `Definite`.
pub type AppendFailure = landed::Failure<SegmentLogError>;

impl AppendFailure {
    pub fn of(error: WriteError) -> Self {
        let failed = match &error {
            WriteError::Definite(Refusal::Equivocated { .. }) => send_step::Failed::Equivocated,
            WriteError::Definite(_) => send_step::Failed::Refused,
            WriteError::Unknown(_) => send_step::Failed::Unconfirmed,
        };
        let error = write_error(error);
        if send_step::held_by_none(failed) { Self::Definite(error) } else { Self::Unknown(error) }
    }

    /// The outcome of an append that was sent. There `Busy` says that every member refused the batch. Before a send it
    /// says only that the pipeline has no room, and [`Self::of`] leaves that to the caller.
    pub fn of_verified(error: VerifiedAppendError) -> Self {
        match error {
            VerifiedAppendError::Write(WriteError::Definite(Refusal::Busy)) => Self::Definite(SegmentLogError::Refused),
            VerifiedAppendError::Write(error) => Self::of(error),
            VerifiedAppendError::InvalidAck(AppendVerificationError::EndMismatch { .. }) => {
                Self::Unknown(SegmentLogError::Unavailable)
            }
            VerifiedAppendError::ExpectationMismatch | VerifiedAppendError::InvalidAck(_) => {
                Self::Unknown(SegmentLogError::Corrupted)
            }
        }
    }
}

/// Passive: where a position about to be released to readers was observed, so its served claim names the segment that
/// position was read or acknowledged on, never whichever segment the seat stands on when the claim is made
/// ([`crate::served`]). Only a log mints it: [`SegmentLog::observe`] and [`SeatedLog::observe`] before a read,
/// [`SeatedLog::acknowledged`] from a verified append's settled packets.
#[derive(Clone)]
pub struct Observed(Observation);

#[derive(Clone)]
enum Observation {
    /// Read with no seat: only what storage holds, below every unended tail.
    Sealed,
    /// Read through `seat` while it stood at `stand`.
    Read { seat: SeatedLog, stand: Arc<crate::seat::Stand> },
    /// Acknowledged by a quorum on `stand`'s segment through `end`, as `seat`'s send and poll verified it.
    Acknowledged { seat: SeatedLog, stand: Arc<crate::seat::Stand>, end: Lsn },
}

impl Observed {
    /// Keeps `position`, a committed position this observation produced and about to be released to readers, as a claim
    /// on the unended tail it was observed on: returns once the claim is in a served log, with how long the position stays
    /// served, and refuses otherwise, in which case the position must not be released.
    ///
    /// - Read with no seat, or below the observed segment's base: the position lies on sealed predecessors, no claim.
    /// - Acknowledged: only a position at or below the acknowledged end is this observation's; the claim names the
    ///   acknowledged segment.
    /// - Read: the seat must still stand on the observed segment, or have rolled off it in place with a recorded end at
    ///   or above the position. Otherwise the read may have reached a later segment whose base a loss rewound, so the
    ///   position is ambiguous and refused; the caller observes again.
    ///
    /// A fenced or withdrawn seat still keeps what it serves: the position was installed from what a quorum
    /// acknowledged before the fence, and refusing would leave it unclaimed; a tail its loss already revoked adds
    /// nothing ([`crate::served::ClaimKeeper`]).
    pub async fn serve(&self, position: Lsn) -> Result<ServedStanding> {
        let (seat, stand, standing) = match &self.0 {
            Observation::Sealed => return Ok(ServedStanding::Kept),
            Observation::Acknowledged { seat, stand, end } =>
                (seat, stand, served_step::after_append(position.0, stand.segment.genesis.base.0, end.0)),
            Observation::Read { seat, stand } => {
                let (current, observed) = (seat.stand(), stand.segment.id);
                let rolled_end = current.rolled_end(observed).map(|end| end.0);
                (seat, stand, served_step::after_read(position.0, stand.segment.genesis.base.0, current.segment.id == observed, rolled_end))
            }
        };
        let segment = &stand.segment;
        match standing {
            served_step::Standing::Sealed => Ok(ServedStanding::Kept),
            served_step::Standing::Ambiguous => Err(ambiguous_served(position)),
            served_step::Standing::Observed => seat.log.claims().serve(
                seat.log.monotonic().as_ref(), seat.log.database(), segment.id, segment.genesis.base,
                rtdb_served::served::ServedClaim { position },
            ).await,
        }
    }
}

fn ambiguous_served(position: Lsn) -> Anomaly {
    Anomaly::from_code(
        crate::errors::LOG_UNAVAILABLE,
        format!("Position {} was not observed on the segment its served claim would name", position.0),
    )
}

// This is the input to Logkeeper encryption, not the signed ciphertext chain.
// The positioned plaintext root independently binds the count and commitments.
fn group_digest(group: &[(Lsn, KeeperRecord)]) -> [u8; 32] {
    prepared::digest(group, logkeeper_contract::EMPTY_CHAIN, &logkeeper_contract::chain_step)
}

/// Passive evidence retained until publication. Only verified observation can mint it.
#[derive(Clone, Debug)]
pub struct PacketSettlement {
    // Weak identity pins the allocation even after withdrawal. Every send
    // binds the seat's immutable epoch before this packet can be minted.
    writer: std::sync::Weak<crate::seat::Seat>,
    witnessed: std::sync::Weak<crate::WitnessedTime>,
    stand: Arc<crate::seat::Stand>,
    receipt: VerifiedPacket,
    sent_digest: [u8; 32],
    // A prior vote may name a seal beyond the next reply. Keep the
    // outstanding signed path until the whole submission settles.
    links: Vec<BatchSeal>,
    authority: ObservedAuthority,
}

// A live resume replaces the opening even on the same segment. Across a
// roll the seat supplies every owned link and Logkeeper checks that each
// intervening segment is certified empty at the previous packet's end.
fn adjacent_packets(
    before: &crate::seat::Stand, previous: VerifiedPacket, sending: &crate::seat::Stand, next: VerifiedPacket,
) -> bool {
    let route = authority::route(
        before.segment.id == sending.segment.id, before.same_opening(sending), sending.intervening(before.segment.id),
    );
    let between: &[SegmentRef] = match route {
        authority::Route::Here => &[],
        authority::Route::Past(path) => path,
        authority::Route::Broken => return false,
    };
    next.follows(previous, between, &sending.segment)
}

impl PacketSettlement {
    fn remaining(packets: &[Self]) -> Option<&[BatchSeal]> {
        cover::remaining(
            packets,
            |packet| packet.links.as_slice(),
            |before, next| {
                next.adjacent(before).then_some((before.stand.segment.id == next.stand.segment.id, next.receipt))
            },
        )
    }

    pub fn end(&self) -> Lsn { self.receipt.expectation().last() }

    #[cfg(test)]
    pub(crate) fn authority(&self) -> ObservedAuthority { self.authority }

    pub fn follows(&self, before: &Self) -> bool {
        let same_segment = self.stand.segment.id == before.stand.segment.id;
        let covered = same_segment && advance_cover(&before.links, self.receipt, &self.links).is_some();
        authority::goes_on(self.adjacent(before), same_segment, covered)
    }

    fn adjacent(&self, before: &Self) -> bool {
        self.writer.ptr_eq(&before.writer) && self.witnessed.ptr_eq(&before.witnessed)
            && adjacent_packets(&before.stand, before.receipt, &self.stand, self.receipt)
    }

    /// The prepared records determine every group boundary and commitment.
    /// The final end alone cannot distinguish a missing interior reply.
    /// Only the complete partition yields the end it settles.
    pub fn settled_end(packets: &[Self], records: &[(Lsn, KeeperRecord)], ceiling: Option<i64>) -> Option<Lsn> {
        #[cfg(verus_keep_ghost)]
        let mut ranges = verus_exec_expr! { Ghost(Seq::empty()) };
        #[cfg(verus_keep_ghost)]
        let mut matched = verus_exec_expr! { Ghost(0nat) };
        prepared::bind(
            records, packets, logkeeper_contract::EMPTY_CHAIN, ceiling, payload_size,
            |packets| Self::remaining(packets).is_some(),
            |packet| (packet.stand.segment.id, packet.receipt.expectation(), packet.sent_digest),
            AppendExpectation::for_positioned_records,
            logkeeper_contract::chain_step,
            #[cfg(verus_keep_ghost)] &mut ranges,
            #[cfg(verus_keep_ghost)] &mut matched,
        )
    }
}

impl PartialEq for PacketSettlement {
    fn eq(&self, other: &Self) -> bool {
        self.writer.ptr_eq(&other.writer) && self.witnessed.ptr_eq(&other.witnessed)
            && self.stand.same_opening(&other.stand)
            && self.receipt == other.receipt && self.sent_digest == other.sent_digest
            && self.links == other.links && self.authority == other.authority
    }
}

impl Eq for PacketSettlement {}

/// Groups that must be observed before the next send, as for a reserved
/// deadline root. Only a verified observation can extend this prefix.
/// The immutable overlap is checked once. Authority stays revocable.
#[derive(Default)]
pub struct SettlementPrefix {
    packets: Vec<PacketSettlement>,
    covering: usize,
}

impl SettlementPrefix {
    pub fn is_empty(&self) -> bool { self.packets.is_empty() }

    pub fn into_packets(self) -> Vec<PacketSettlement> { self.packets }

    /// Recheck every sending authority after reserving the next group.
    pub fn require_authority(&self, seat: &SeatedLog) -> SegmentLogResult<()> {
        if self.packets.is_empty() { return Ok(()); }
        seat.require_current()?;
        seat.require_sending_authority(&self.packets, seat.stand())
    }

    fn next_index(&self, incoming: &VerifiedGroupObservation) -> Option<usize> {
        let Some((before, earlier)) = self.packets.split_last() else { return Some(0); };
        if !before.writer.ptr_eq(&Arc::downgrade(&incoming.origin.writer))
            || !before.witnessed.ptr_eq(&Arc::downgrade(&incoming.origin.witnessed))
            || *before.stand.segment.log_ref() != incoming.origin.log.log_ref()
        {
            return None;
        }
        cover::extend(
            earlier, before, self.covering, |packet| packet.links.as_slice(),
            incoming.following(&before.stand, before.receipt), incoming.reply().links(),
        )
    }

    pub fn observe(&mut self, incoming: VerifiedGroupObservation) -> SegmentLogResult<&PacketSettlement> {
        let covering = self.next_index(&incoming).ok_or(SegmentLogError::Corrupted)?;
        self.packets.push(incoming.observe().packet);
        self.covering = covering;
        self.packets.last().ok_or(SegmentLogError::Corrupted)
    }
}

/// Outcome of observing one origin-bound verified append group on its sending seat.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedGroup {
    pub packet: PacketSettlement,
    pub stamps: Stamps,
}

/// Outcome of observing a completed batch of contiguous origin-bound verified append groups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedAppend {
    pub packets: Vec<PacketSettlement>,
    pub head: Lsn,
    pub stamps: Option<Stamps>,
    pub authority: ObservedAuthority,
}

#[derive(Clone)]
struct AppendOrigin {
    sent_digest: [u8; 32],
    log: crate::DatabaseLog,
    writer: Arc<crate::seat::Seat>,
    witnessed: Arc<crate::WitnessedTime>,
    sent_stand: Arc<crate::seat::Stand>,
}

impl AppendOrigin {
    fn from_seat(
        seat: &SeatedLog, log: &crate::DatabaseLog, sent_stand: Arc<crate::seat::Stand>, sent_digest: [u8; 32],
    ) -> Self {
        Self {
            sent_digest,
            log: log.clone(),
            writer: Arc::clone(&seat.writer),
            witnessed: Arc::clone(&seat.witnessed),
            sent_stand,
        }
    }

    fn same_seat(&self, other: &Self) -> bool {
        append_step::same_sender(
            Arc::ptr_eq(&self.writer, &other.writer), Arc::ptr_eq(&self.witnessed, &other.witnessed), self.log.db == other.log.db,
        )
    }

    fn authority(&self, end: Lsn) -> ObservedAuthority {
        sending_authority(&self.writer, &self.log.log_ref(), &self.writer.stand(), &self.sent_stand, end)
    }
}

/// What a group that ends at `end` and was sent on `sent` allows now, on the seat `writer` at its stand `current`.
fn sending_authority(
    writer: &crate::seat::Seat, log: &logkeeper_contract::LogRef, current: &crate::seat::Stand, sent: &crate::seat::Stand, end: Lsn,
) -> ObservedAuthority {
    ObservedAuthority::judged(authority::Sending {
        withdrawn: writer.is_withdrawn(),
        seated: current.is_current_authority(),
        sent: sent.is_current_authority(),
        same_database: current.segment.log_ref() == log && sent.segment.log_ref() == log,
        same_opening: current.same_opening(sent),
        rolled_past: current.rolled_end(sent.segment.id).is_some_and(|cut| end <= cut),
    })
}

/// An origin-bound, cryptographically verified append group minted exclusively by a [`SeatedLog`] send.
///
/// Because `DatabaseLog`, [`WitnessedTime`], sending [`Seat`], and sending [`Stand`] are captured at
/// claim time and checked against [`VerifiedAppend`], callers cannot pass an unrelated log, witness,
/// or segment into observation. A genuine late reply whose seat rolled or was fenced still explains
/// its originating prefix while reporting [`ObservedAuthority::RolledPredecessor`] or
/// [`ObservedAuthority::HistoricalOnly`] and granting zero current authority.
pub struct VerifiedGroupObservation {
    origin: AppendOrigin,
    verified: Option<VerifiedAppend>,
}

// A finished future can wait behind a missing interior reply. Until its owner
// observes it, dropping that future must retain this packet for recovery.
impl Drop for VerifiedGroupObservation {
    fn drop(&mut self) {
        if let Some(verified) = &self.verified {
            self.origin.sent_stand.mark_unknown_claim(verified.packet().expectation());
        }
    }
}

impl VerifiedGroupObservation {
    #[allow(clippy::expect_used, reason = "Only `observe` takes the reply, and it consumes `self`.")]
    const fn reply(&self) -> &VerifiedAppend {
        self.verified.as_ref().expect("unobserved reply")
    }

    /// Shared by deferred observation and the already observed prefix.
    fn following(&self, before: &crate::seat::Stand, previous: VerifiedPacket) -> Option<(bool, VerifiedPacket)> {
        let packet = self.reply().packet();
        adjacent_packets(before, previous, &self.origin.sent_stand, packet)
            .then_some((before.segment.id == self.segment(), packet))
    }

    fn bind(
        origin: AppendOrigin,
        at: Lsn,
        expected: Lsn,
        verified: VerifiedAppend,
    ) -> std::result::Result<Self, VerifiedAppendError> {
        let same_origin = verified.segment() == origin.sent_stand.segment.id
            && *verified.log_ref() == origin.log.log_ref()
            && verified.header() == &origin.sent_stand.segment.genesis.header();
        let refused = match authority::answered(same_origin, verified.at().0, verified.end().0, at.0, expected.0) {
            authority::Reply::Whole => return Ok(Self { origin, verified: Some(verified) }),
            authority::Reply::Foreign => VerifiedAppendError::ExpectationMismatch,
            authority::Reply::OtherEnd => VerifiedAppendError::InvalidAck(
                AppendVerificationError::EndMismatch { expected, actual: verified.end() },
            ),
        };
        origin.sent_stand.mark_unknown_claim(verified.packet().expectation());
        Err(refused)
    }

    pub const fn segment(&self) -> SegmentId { self.reply().segment() }

    pub const fn at(&self) -> Lsn { self.reply().at() }

    pub const fn end(&self) -> Lsn { self.reply().end() }

    pub fn authority(&self) -> ObservedAuthority { self.origin.authority(self.end()) }

    /// Folds this verified append group into its bound sending seat's observed clock bounds
    /// and pending witness state without granting current authority if rolled or fenced.
    #[allow(clippy::expect_used, reason = "Only `observe` takes the reply, and it consumes `self`.")]
    pub fn observe(mut self) -> ObservedGroup {
        let authority = self.origin.authority(self.end());
        let verified = self.verified.take().expect("unobserved reply");
        let at = verified.at();
        let end = verified.end();
        if let Some(bounds) = verified.stamp_clock_bounds() {
            self.origin.log.observe_clock_bounds(bounds);
        }
        let bounds = self.origin.log.policy_floor();
        self.origin.witnessed.committed(at, end);
        let (receipt, stamps, links) = self.origin.witnessed.observe_verified(verified, bounds);
        self.origin.sent_stand.observed_reply(receipt.expectation());
        let packet = PacketSettlement {
            sent_digest: self.origin.sent_digest,
            writer: Arc::downgrade(&self.origin.writer),
            witnessed: Arc::downgrade(&self.origin.witnessed),
            stand: Arc::clone(&self.origin.sent_stand),
            receipt,
            links,
            authority,
        };
        ObservedGroup { packet, stamps }
    }
}

impl fmt::Debug for VerifiedGroupObservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VerifiedGroupObservation")
            .field("segment", &self.segment())
            .field("at", &self.at())
            .field("end", &self.end())
            .field("authority", &self.authority())
            .finish_non_exhaustive()
    }
}

/// One physical append group claimed on a [`SeatedLog`], carrying its sending origin through
/// verification into an origin-bound [`VerifiedGroupObservation`].
#[must_use = "dropping a SeatedPending does not withdraw its append; await it to learn its outcome"]
pub struct SeatedPending {
    origin: AppendOrigin,
    pending: crate::seat::VerifiedPending,
}

impl SeatedPending {
    pub const fn expectation(&self) -> AppendExpectation { self.pending.expectation() }

    pub fn stand(&self) -> &Arc<crate::seat::Stand> { &self.origin.sent_stand }
}

impl Future for SeatedPending {
    type Output = std::result::Result<VerifiedGroupObservation, VerifiedAppendError>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        match this.pending.poll_unobserved(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Ok(verified)) => std::task::Poll::Ready(
                VerifiedGroupObservation::bind(this.origin.clone(), this.pending.at(), this.pending.last(), verified),
            ),
            std::task::Poll::Ready(Err(error)) => std::task::Poll::Ready(Err(error)),
        }
    }
}

impl fmt::Debug for SeatedPending {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SeatedPending")
            .field("expectation", &self.expectation())
            .finish_non_exhaustive()
    }
}

// Seat::send_on verifies the exact pre-send claim before releasing a reply.
// FuturesOrdered preserves its occurrence even when a later send finishes first.
type Delivery = std::result::Result<VerifiedGroupObservation, VerifiedAppendError>;

/// A completed claim still awaiting ordered observation by its owner.
/// Dropping an unobserved completion whose outcome is not a definite initial refusal marks
/// the sending stand unknown immediately.
#[must_use]
pub struct CompletedAppend {
    writer: Arc<crate::seat::Seat>,
    sent_stand: Arc<crate::seat::Stand>,
    landed: Option<Landed>,
    completed: logkeeper_effects::Tick,
}

impl CompletedAppend {
    /// Monotonic time since the final group or failure returned, including any wait behind older claims.
    pub fn observation_delay(&self) -> std::time::Duration {
        self.writer.append_tick().saturating_duration_since(self.completed)
    }

    /// Fold only the contiguous verified committed prefix on its bound sending seat before
    /// returning the batch's exact error or verified head and authority status.
    #[allow(clippy::expect_used, reason = "Only this method takes the landed groups, and it consumes `self`.")]
    pub fn observe(mut self) -> std::result::Result<ObservedAppend, AppendFailure> {
        self.landed
            .take()
            .expect("CompletedAppend observed once")
            .observe()
    }
}

impl Drop for CompletedAppend {
    fn drop(&mut self) {
        if let Some(landed) = self.landed.take()
            && !landed.is_definite_initial_refusal()
        {
            self.sent_stand.mark_unknown();
        }
    }
}

type VerifiedPrefix = landed::Prefix<VerifiedGroupObservation>;
type Landed = landed::Landed<VerifiedGroupObservation, SegmentLogError>;

impl Default for VerifiedPrefix {
    fn default() -> Self { Self::empty() }
}

impl VerifiedPrefix {
    fn push(&mut self, observation: VerifiedGroupObservation) -> std::result::Result<(), ()> {
        if let Some(previous) = &self.last {
            let selected = if previous.origin.same_seat(&observation.origin) {
                cover::extend(
                    &self.prefix, previous, self.covering, |group| group.reply().links(),
                    observation.following(&previous.origin.sent_stand, previous.reply().packet()),
                    observation.reply().links(),
                )
            } else {
                None
            };
            let Some(index) = selected else {
                observation.origin.sent_stand.mark_unknown();
                return Err(());
            };
            self.covering = index;
        }
        if let Some(previous) = self.last.replace(observation) {
            self.prefix.push(previous);
        }
        Ok(())
    }

    fn observe_all(self) -> Option<ObservedAppend> {
        let mut observed: Option<ObservedAppend> = None;
        for group in self.prefix.into_iter().chain(self.last) {
            let group = group.observe();
            let authority = match &observed {
                None => group.packet.authority,
                Some(prior) => prior.authority.with(group.packet.authority),
            };
            let mut packets = observed.take().map(|prior| prior.packets).unwrap_or_default();
            let head = group.packet.end();
            packets.push(group.packet);
            observed = Some(ObservedAppend {
                packets,
                head,
                stamps: Some(group.stamps),
                authority,
            });
        }
        observed
    }
}

impl StoppedCause {
    fn send(error: &WriteError) -> Self {
        match error {
            WriteError::Unknown(Unknown { cause }) => match cause {
                UnknownCause::Append => Self::AppendUnconfirmed,
                UnknownCause::Register => Self::RegisterUnconfirmed,
                UnknownCause::Keepers => Self::KeeperActUnconfirmed,
                UnknownCause::Equivocated { .. } => Self::UncertainSuffix,
            },
            WriteError::Definite(_) => Self::UncertainSuffix,
        }
    }

    fn reply(error: &VerifiedAppendError) -> Self {
        match error {
            VerifiedAppendError::Write(error) => Self::send(error),
            VerifiedAppendError::InvalidAck(AppendVerificationError::EndMismatch { expected, actual }) =>
                Self::EndMismatch { expected: *expected, actual: *actual },
            VerifiedAppendError::InvalidAck(_) | VerifiedAppendError::ExpectationMismatch => Self::UncertainSuffix,
        }
    }
}

impl Landed {
    fn record_send_error(&mut self, error: WriteError, stand: &crate::seat::Stand) {
        let cause = StoppedCause::send(&error);
        let failure = AppendFailure::of(error);
        if matches!(failure, AppendFailure::Unknown(_)) { stand.mark_unknown(); }
        self.fail(failure, cause);
    }

    async fn step(
        &mut self,
        inflight: &mut FuturesOrdered<impl Future<Output = Delivery>>,
        outcome: Delivery,
    ) -> std::result::Result<(), ()> {
        if self.group(outcome).is_ok() {
            return Ok(());
        }
        // If nothing committed and the first group failed definitely, drain trailing in-flight
        // groups to confirm they also failed definitely rather than dropping them unsettled.
        while self.is_definite_initial_refusal() && let Some(trailing) = inflight.next().await {
            let _ = self.group(trailing);
        }
        Err(())
    }

    async fn drain(
        &mut self,
        inflight: &mut FuturesOrdered<impl Future<Output = Delivery>>,
    ) -> std::result::Result<(), ()> {
        while let Some(outcome) = inflight.next().await {
            self.step(inflight, outcome).await?;
        }
        Ok(())
    }

    /// Takes the outcome of the next group. A failed one stops the batch.
    fn group(&mut self, outcome: Delivery) -> std::result::Result<(), ()> {
        let observation = match outcome {
            Ok(observation) => observation,
            Err(error) => {
                let cause = StoppedCause::reply(&error);
                self.fail(AppendFailure::of_verified(error), cause);
                return Err(());
            }
        };
        self.extend_prefix(observation)
    }

    /// Only a contiguous origin-bound verified group starting at `next_at` enters the prefix.
    /// Once stopped or refused, no later verified group can ever fill an unresolved hole.
    fn extend_prefix(&mut self, observation: VerifiedGroupObservation) -> std::result::Result<(), ()> {
        let Self::Open { next_at, prefix } = self else {
            observation.origin.sent_stand.mark_unknown();
            self.settle(landing::Reply::Held, StoppedCause::DiscontiguousReply, SegmentLogError::Corrupted);
            return Err(());
        };
        let stops = match landing::joins(next_at.0, observation.at().0, observation.end().0) {
            landing::Joins::Before(following) => Ok(Lsn(following)),
            landing::Joins::Elsewhere => Err(StoppedCause::DiscontiguousReply),
            landing::Joins::Last => Err(StoppedCause::UncertainSuffix),
        };
        let following = match stops {
            Ok(following) => following,
            Err(cause) => {
                observation.origin.sent_stand.mark_unknown();
                self.settle(landing::Reply::Unknown, cause, SegmentLogError::Corrupted);
                return Err(());
            }
        };
        if prefix.push(observation).is_err() {
            self.settle(landing::Reply::Unknown, StoppedCause::DiscontiguousReply, SegmentLogError::Corrupted);
            return Err(());
        }
        *next_at = following;
        Ok(())
    }

    fn observe(self) -> std::result::Result<ObservedAppend, AppendFailure> {
        match self {
            Self::Open { prefix, .. } => {
                prefix.observe_all().ok_or(AppendFailure::Unknown(SegmentLogError::Unavailable))
            }
            Self::DefiniteInitialRefusal { error } => Err(AppendFailure::Definite(error)),
            Self::Stopped { prefix, error, cause } => {
                tracing::warn!(target: "rtdb::log::append", ?cause,
                    verified_through = prefix.last.as_ref().map(|group| group.end().0),
                    "Append stopped before complete verification");
                let _ = prefix.observe_all();
                Err(AppendFailure::Unknown(error))
            }
        }
    }
}

fn payload_size(record: &KeeperRecord) -> usize { record.bytes.len() }

/// The exact atomic keeper appends of an ordered set of prepared records, split at the keeper limits.
pub fn append_group_ranges(records: &[(Lsn, KeeperRecord)]) -> SegmentLogResult<Vec<std::ops::Range<usize>>> {
    #[cfg(verus_keep_ghost)]
    let mut inspected = verus_exec_expr! { Ghost(0nat) };
    groups::split(
        records, payload_size,
        SegmentLogError::Malformed, SegmentLogError::TooLarge { max: APPEND_BYTES },
        #[cfg(verus_keep_ghost)] &mut inspected,
    )
}

/// The open segment that a head round named, with its answer. `None` where the head has no open segment.
fn hot_answer(
    answer: logkeeper_contract::ReadResult<Fresh>,
) -> SegmentLogResult<Option<(SegmentId, logkeeper_contract::Query)>> {
    match answer {
        Ok(Fresh::Hot { segment, query, .. }) => Ok(Some((segment.id, query))),
        Ok(Fresh::Settled(_)) | Err(Refusal::Fenced) => Ok(None),
        Err(error) => Err(log_error(error)),
    }
}

/// A seated read's refusal as the log reports it: a fenced segment is a successor's promise above `epoch`.
pub fn log_error(error: Refusal) -> SegmentLogError {
    let error = crate::refusal::read_end(error);
    let proved = crate::refusal::proves(&error);
    let told = error_row(error);
    if crate::refusal::may_tell(proved, told.word()) { told } else { SegmentLogError::Unavailable }
}

fn error_row_authority(error: Refusal) -> std::result::Result<SegmentLogError, Refusal> {
    match error {
        Refusal::Fenced => Ok(SegmentLogError::Fenced),
        Refusal::Expired => Ok(SegmentLogError::Expired),
        Refusal::WallAhead { wall_us } => Ok(SegmentLogError::WallAhead { wall_us }),
        Refusal::Gap { accepted } => Ok(SegmentLogError::Conflict { head: accepted }),
        Refusal::NotWriter => Ok(SegmentLogError::Unauthorized),
        Refusal::NotInScope => Ok(SegmentLogError::NotInScope),
        other => Err(other),
    }
}

/// What a caller learns of a log that ended: how far it goes, and whether a split ended it.
fn ended_error(current: &logkeeper_contract::Versioned<logkeeper_contract::Head>) -> SegmentLogError {
    SegmentLogError::Ended {
        size: current.value.recorded(),
        split: matches!(crate::ended::head_end(current), Ok(Some(crate::ended::HeadEnd::Split { .. }))),
    }
}

fn error_row_storage(error: Refusal) -> std::result::Result<SegmentLogError, Refusal> {
    match error {
        Refusal::StorageDenied { operation, object } => Ok(SegmentLogError::StorageDenied { operation, object }),
        Refusal::Ended { current } => Ok(ended_error(&current)),
        Refusal::NotFound => Ok(SegmentLogError::NotFound),
        unborn if crate::refusal::is_retired_unborn(&unborn) => Ok(SegmentLogError::NotFound),
        Refusal::Trimmed { base } => Ok(SegmentLogError::Trimmed { base }),
        Refusal::KeyUnavailable => Ok(SegmentLogError::KeyUnavailable),
        other => Err(other),
    }
}

fn error_row_limits(error: Refusal) -> std::result::Result<SegmentLogError, Refusal> {
    match error {
        Refusal::TooLarge { max } => Ok(SegmentLogError::TooLarge { max }),
        Refusal::MemoTooLarge { .. } => Ok(SegmentLogError::TooLarge { max: logkeeper_contract::MAX_TERMINAL_MEMO }),
        Refusal::Full => Ok(SegmentLogError::Full),
        Refusal::PastEnd { last_allowed, end } => Ok(SegmentLogError::PastEnd { last_allowed, end }),
        Refusal::Malformed | Refusal::EnvelopeMismatch { .. } | Refusal::InvalidSegmentKey => Ok(SegmentLogError::Malformed),
        other => Err(other),
    }
}

fn error_row_integrity(error: Refusal) -> SegmentLogError {
    match error {
        Refusal::JudgeRefused { code, detail } => SegmentLogError::JudgeRefused { code, detail },
        Refusal::Corrupted => SegmentLogError::Corrupted,
        Refusal::DamagedHead { .. } => SegmentLogError::JudgeRefused {
            code: crate::errors::HEAD_DAMAGED.name.to_owned(), detail: error.to_string(),
        },
        Refusal::OtherReplication { .. } => SegmentLogError::JudgeRefused {
            code: rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name.to_owned(), detail: error.to_string(),
        },
        Refusal::Equivocated { held, sent } => SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent },
        _ => SegmentLogError::Unavailable,
    }
}

fn error_row(error: Refusal) -> SegmentLogError {
    let error = match error_row_authority(error) { Ok(mapped) => return mapped, Err(other) => other };
    let error = match error_row_storage(error) { Ok(mapped) => return mapped, Err(other) => other };
    let error = match error_row_limits(error) { Ok(mapped) => return mapped, Err(other) => other };
    error_row_integrity(error)
}

/// A seated write's failure. A definite refusal maps as [`log_error`]: nothing was applied, so a `Fenced` is a
/// successor's promise. An unknown outcome (Logkeeper's `Fenced` after the batch was sent, among others) is
/// `Unavailable`, never `Fenced`: the batch may be in the recovered end, which the writer's reseal settles before anything
/// is re-sent.
pub fn write_error(error: WriteError) -> SegmentLogError {
    match error {
        WriteError::Definite(refusal) => log_error(refusal),
        WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { held, sent } }) => {
            SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent }
        }
        WriteError::Unknown(_) => SegmentLogError::Unavailable,
    }
}

fn encode_entry(
    masking: bool, epoch: u64, witnessed: &[crate::FoldedWitness], record: &[u8], compressed: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let rows: Vec<_> = witnessed.iter()
        .map(|folded| folded.wire_bounds().map(|(lo, hi)| (folded.through.0, lo, hi)))
        .collect::<Option<_>>().ok_or_else(invalid_entry)?;
    record_frame::encode(masking, epoch, &rows, |row| *row, record, compressed).ok_or_else(invalid_entry)
}

fn invalid_entry() -> Anomaly {
    Anomaly::from_code(crate::errors::LOG_ENTRY, "A log entry's header is malformed")
}

/// The entry `bytes` as [`SegmentLog::frame`] laid it out.
pub fn unframe(bytes: &[u8]) -> Result<Framed> {
    let (payload, _) = commitment::StoredFrame::opened(bytes)?;
    unframe_frame_payload(payload.ciphertext, &payload.opening.header)
}

pub fn unframe_frame_payload(bytes: &[u8], header: &FrameHeader) -> Result<Framed> {
    let mut entry = unframe_payload(bytes)?;
    if record_step::mixed_witnesses(header.idle_witness().is_some(), entry.witnessed.len()) {
        return Err(invalid_entry());
    }
    entry.witnessed.extend(idle_intervals(header));
    Ok(entry)
}

fn idle_intervals(header: &FrameHeader) -> impl Iterator<Item = crate::FoldedWitness> + '_ {
    let folded = header.idle_witness().zip(header.idle_rounds().last()).and_then(|(lo, fresh)| {
        let bounds = header.idle_rounds_clock_bounds()?;
        let bound = logkeeper_contract::SafeLowerBound::from_widened(lo.0, bounds)?;
        Some(crate::FoldedWitness::from_idle_lower(fresh.through, bound))
    });
    folded.into_iter()
}

pub fn unframe_payload(bytes: &[u8]) -> Result<Framed> {
    let invalid = || Anomaly::from_code(crate::errors::LOG_RECORD_COMPRESSION, "Invalid compressed log record");
    let (masking, epoch, witnessed, record) = record_frame::decode(
        bytes,
        |(at, lo, hi)| crate::FoldedWitness::from_persisted(Lsn(at), lo, hi),
        |encoded, length| zstd::bulk::decompress(encoded, length).ok(),
    ).map_err(|issue| match issue {
        record_frame::Issue::Entry => invalid_entry(),
        record_frame::Issue::Compression => invalid(),
    })?;
    Ok(Framed { epoch: WriterEpoch(epoch), masking, witnessed, record })
}

pub fn next(lsn: Lsn) -> Result<Lsn> {
    replay_order::following(lsn.0).map(Lsn).ok_or_else(log_exhausted)
}

pub fn log_exhausted() -> Anomaly {
    Anomaly::from_code(crate::errors::LOG_EXHAUSTED, "The log has no next position or head version")
}

pub fn log_regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::LOG_REGRESSED, format!("The log regressed: {detail}"))
}

/// The log ends at `head`, below the `applied` position this process
/// already replayed.
pub fn log_head_regressed(head: Lsn, applied: Lsn) -> Anomaly {
    log_regressed(format!("it ends at {} but this process applied through {}", head.0, applied.0))
}

/// The log holds a different record at `at` than the one this process
/// applied there.
pub fn log_record_regressed(at: Lsn) -> Anomaly {
    log_regressed(format!("position {} holds a different record than the one this process applied", at.0))
}

fn segment_error_authority_code(error: &SegmentLogError) -> Option<rtdb_value::error::Code> {
    Some(match error {
        SegmentLogError::Fenced | SegmentLogError::Unauthorized => crate::errors::WRITER_FENCED,
        SegmentLogError::NotInScope => crate::errors::LOG_SCOPE,
        SegmentLogError::WallAhead { .. } => crate::errors::APPEND_OVERDUE,
        SegmentLogError::PastEnd { .. } => crate::errors::REFUSED_CONFLICT,
        SegmentLogError::Expired => crate::errors::SEGMENT_EXPIRED,
        SegmentLogError::Refused => crate::errors::APPEND_REFUSED,
        SegmentLogError::KeyUnavailable => crate::errors::SEGMENT_KEY_UNAVAILABLE,
        _ => return None,
    })
}

fn segment_error_history_code(error: &SegmentLogError) -> Option<rtdb_value::error::Code> {
    Some(match error {
        SegmentLogError::Ended { split: false, .. } => crate::errors::DATABASE_ENDED,
        SegmentLogError::Conflict { .. } => crate::errors::LOG_CONFLICT,
        SegmentLogError::Trimmed { .. } => crate::errors::HISTORY_WINDOW,
        SegmentLogError::TooLarge { .. } => crate::errors::RECORD_TOO_LARGE,
        SegmentLogError::Full => crate::errors::LOG_FULL,
        SegmentLogError::NotFound => crate::errors::REFUSED_NOT_FOUND,
        _ => return None,
    })
}

fn segment_error_integrity_code(error: &SegmentLogError) -> rtdb_value::error::Code {
    match error {
        SegmentLogError::Malformed => crate::errors::LOG_MALFORMED_REQUEST,
        SegmentLogError::Corrupted => crate::errors::LOG_CORRUPTED,
        SegmentLogError::SplitHistory(_) => crate::errors::LOG_HISTORY_SPLIT,
        SegmentLogError::Equivocated { .. } => crate::errors::WRITER_EQUIVOCATED,
        _ => crate::errors::LOG_UNAVAILABLE,
    }
}

pub fn segment_log_error(error: SegmentLogError) -> Anomaly {
    match error {
        SegmentLogError::Extension { kind, .. } => return kind.anomaly(),
        SegmentLogError::JudgeRefused { code, detail } => return crate::refusal::judge_anomaly(&code, detail),
        SegmentLogError::StorageDenied { operation, object } => {
            return crate::log_error(Refusal::StorageDenied { operation, object });
        }
        SegmentLogError::Ended { split: true, .. } => return Anomaly::ended(),
        other => {
            let code = segment_error_authority_code(&other)
                .or_else(|| segment_error_history_code(&other))
                .unwrap_or_else(|| segment_error_integrity_code(&other));
            Anomaly::from_code(code, other.to_string())
        }
    }
}

/// The log's linearizable head, from one probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuorumHead {
    pub head: Lsn,
}

impl QuorumHead {
    /// Whether a head committed through `committed` reads every cut at or below it as this one does. The keepers can't tell
    /// an erase from any other record, so a record above `committed` may hide a row there. A mirror therefore refreshes on
    /// every new record, where it once refreshed on an erase alone. That is a deliberate cost.
    pub fn agrees_through(self, committed: Lsn) -> Result<bool> {
        round_step::agrees(self.head.0, committed.0)
            .ok_or_else(|| log_head_regressed(self.head, committed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{log_address::{cluster, group_id}, memory::named};

    #[test]
    fn a_sent_append_that_every_member_refused_is_definite_and_names_no_outage() {
        let refused = AppendFailure::of_verified(VerifiedAppendError::Write(WriteError::Definite(Refusal::Busy)));
        assert_eq!(refused, AppendFailure::Definite(SegmentLogError::Refused));
        let error = segment_log_error(SegmentLogError::Refused);
        assert_eq!(error.code, crate::errors::APPEND_REFUSED);
        assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
        assert_eq!(AppendFailure::of(WriteError::Definite(Refusal::Busy)), AppendFailure::Definite(SegmentLogError::Unavailable));
    }

    #[test]
    fn a_send_that_waits_for_the_segment_key_is_definite_and_names_no_lost_write() {
        let refused = AppendFailure::of(WriteError::Definite(Refusal::KeyUnavailable));
        assert_eq!(refused, AppendFailure::Definite(SegmentLogError::KeyUnavailable));
        let error = segment_log_error(SegmentLogError::KeyUnavailable);
        assert_eq!(error.code, crate::errors::SEGMENT_KEY_UNAVAILABLE);
        assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    }

    #[derive(Default)]
    struct ProbeProtection {
        faults: std::sync::atomic::AtomicUsize,
        opened: std::sync::atomic::AtomicUsize,
        rejects_contents: bool,
        record_refusal: Option<Anomaly>,
    }

    #[async_trait::async_trait]
    impl commitment::RecordProtection for ProbeProtection {
        fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> {
            if self.rejects_contents {
                return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_HEADER, "Invalid installed extension header"));
            }
            header.coordinates()
        }

        async fn seal(
            &self, _: Lsn, _: rtdb_frame_evidence::frame_header::FrameAddress, _: commitment::SealHeader<'_>, _: &[u8],
        ) -> Result<(rtdb_frame_evidence::frame_header::FrameOpening, Bytes, Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>)> {
            panic!("a reader does not seal")
        }

        async fn open(&self, _: Lsn, _: &rtdb_frame_evidence::frame_header::FrameOpening, _: &[u8; 32], _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts, _: commitment::OpeningPurpose) -> Result<Option<Bytes>> {
            self.opened.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(self.record_refusal.clone().expect("unadmitted frame header passed verification"))
        }

        async fn open_restore_opening(
            &self, _: Lsn, _: &rtdb_frame_evidence::frame_header::FrameOpening, _: &[u8; 32], _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
            Err(self.record_refusal.clone().expect("unadmitted frame header passed verification"))
        }

        async fn puncture(&self, _: crate::ReleasedRecord, _: &rtdb_frame_evidence::frame_header::FrameOpening, _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts) -> Result<()> {
            panic!("a frame with uninstalled or malformed coordinates cannot be punctured")
        }

        async fn fault(&self, _: &SegmentRef, _: Lsn, _: BatchSeal) {
            self.faults.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        async fn split_history(&self, _: Lsn, _: &rtdb_frame_evidence::frame_header::SplitHistory) {
            panic!("a reader of these frames meets no idle Beacon")
        }
    }

    #[tokio::test]
    async fn an_uninstalled_opaque_frame_refuses_only_after_the_seal_and_never_opens_or_punctures() {
        use logkeeper_contract::{PlainBatch, Signer, chain_base, plain_root};
        use rtdb_frame_evidence::frame_header::FrameOpening;
        use std::sync::atomic::Ordering;

        let signer = Signer::from_seed(&[1; 32]);
        let at = Lsn(1);
        let segment = SegmentRef::new(crate::seal_pack::tests::test_genesis(&signer, at));
        let mut bytes = vec![10, 0x81];
        bytes.extend(segment.id.0.to_be_bytes());
        bytes.extend([7; 32]);
        bytes.push(0x28);
        let opening = FrameOpening { header: FrameHeader::decode(&bytes).unwrap(), record_leaf: [9; 32] };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(segment.id);
        let seal = BatchSeal::sign_batch(&signer, segment.id, at, Lsn(0), chain, chain, root, at);
        let batch = PlainBatch::new(seal, vec![commit]).unwrap();
        let stored = commitment::StoredFrame { opening, ciphertext: b"payload" }.encode().unwrap();
        let record = KeeperRecord::new(stored, commit);
        let protection = Arc::new(ProbeProtection::default());
        let log = SegmentLog::aligned(Uuid::from_u128(7), logkeeper_contract::Replication::Standard).with_record_protection(protection.clone());

        assert_eq!(log.open_frame_for(at, &record, &segment, &batch, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }));
        assert_eq!(log.open_restore_row(at, &record, &segment, &batch).await, Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }));
        assert_eq!(log.puncture_row(crate::ReleasedRecord::fixture(at), &record, &segment, &batch).await.unwrap_err().code,
            rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(protection.faults.load(Ordering::Relaxed), 0);

        let mut bad_commit = record.clone();
        bad_commit.plain_commit[0] ^= 1;
        let foreign = BatchSeal::sign_batch(&Signer::from_seed(&[2; 32]), segment.id, at, Lsn(0), chain, chain, root, at);
        let bad_seal = PlainBatch::new(foreign, vec![commit]).unwrap();
        assert!(matches!(log.open_frame_for(at, &bad_commit, &segment, &bad_seal, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Equivocated { .. })));
        assert!(matches!(log.open_frame_for(at, &record, &segment, &bad_seal, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(protection.faults.load(Ordering::Relaxed), 2);

        let installed = Arc::new(ProbeProtection { rejects_contents: true, ..ProbeProtection::default() });
        let log = log.with_record_protection(installed.clone());
        let batch = PlainBatch::new(seal, vec![commit]).unwrap();
        assert!(matches!(log.open_frame_for(at, &record, &segment, &batch, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(installed.faults.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn an_uninstalled_record_refuses_after_the_seal_and_does_not_authorise_puncture() {
        use logkeeper_contract::{PlainBatch, Signer, chain_base, plain_root};
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameOpening};
        use std::sync::atomic::Ordering;

        let signer = Signer::from_seed(&[1; 32]);
        let at = Lsn(1);
        let segment = SegmentRef::new(crate::seal_pack::tests::test_genesis(&signer, at));
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                segment: segment.id, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(), digest: [7; 32], commitment: None,
            }),
            record_leaf: [9; 32],
        };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(segment.id);
        let seal = BatchSeal::sign_batch(&signer, segment.id, at, Lsn(0), chain, chain, root, at);
        let batch = PlainBatch::new(seal, vec![commit]).unwrap();
        let stored = commitment::StoredFrame { opening, ciphertext: b"operation" }.encode().unwrap();
        let record = KeeperRecord::new(stored, commit);
        let protection = Arc::new(ProbeProtection {
            record_refusal: Some(rtdb_format::log_record::extension_unsupported()), ..ProbeProtection::default()
        });
        let log = SegmentLog::aligned(Uuid::from_u128(7), logkeeper_contract::Replication::Standard).with_record_protection(protection.clone());

        let mut bad = record.clone();
        bad.plain_commit[0] ^= 1;
        assert!(matches!(log.open_frame_for(at, &bad, &segment, &batch, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(protection.opened.load(Ordering::Relaxed), 0);
        let expected = SegmentLogError::Extension { at, kind: ExtensionKind::Record };
        for _ in 0..2 {
            assert_eq!(log.open_frame_for(at, &record, &segment, &batch, commitment::OpeningPurpose::Read).await, Err(expected.clone()));
        }
        assert_eq!(protection.opened.load(Ordering::Relaxed), 2);
        assert_eq!(log.open_restore_row(at, &record, &segment, &batch).await, Err(expected));
        assert_eq!(log.puncture_row(crate::ReleasedRecord::fixture(at), &record, &segment, &batch).await.unwrap_err().code,
            rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        assert_eq!(protection.faults.load(Ordering::Relaxed), 1);

        let installed = Arc::new(ProbeProtection {
            record_refusal: Some(Anomaly::from_code(public::PLAIN_COMMITMENT.code(), "Invalid placed record")),
            ..ProbeProtection::default()
        });
        let log = log.with_record_protection(installed.clone());
        assert!(matches!(log.open_frame_for(at, &record, &segment, &batch, commitment::OpeningPurpose::Read).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(installed.faults.load(Ordering::Relaxed), 1);
    }

    struct VerifiedFixture {
        signer: logkeeper_contract::Signer,
        segment: SegmentRef,
        identities: Arc<logkeeper_testkit::TestIdentities>,
        log: crate::DatabaseLog,
        writer: Arc<crate::seat::Seat>,
        witnessed: Arc<crate::WitnessedTime>,
        stand: Arc<crate::seat::Stand>,
    }

    impl VerifiedFixture {
        fn new() -> Self {
            use logkeeper_contract::{EvidenceVerifier, NodeId};
            use logkeeper_testkit::{MemoryLog, TestIdentities};

            let signer = logkeeper_contract::Signer::from_seed(&[1; 32]);
            let segment = SegmentRef::new(crate::seal_pack::tests::test_genesis(&signer, Lsn(1)));
            let identities = Arc::new(TestIdentities::new());
            let world = MemoryLog::world(std::time::Duration::from_millis(100));
            let scope = named("cell", "pool");
            let handle = Arc::new(MemoryLog::handle(
                &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
            ));
            let verifier: Arc<dyn EvidenceVerifier> = identities.clone();
            let log = crate::DatabaseLog::over(
                rtdb_effects::system::monotonic(),
                handle,
                world.lock().unwrap().segment_keys(),
                verifier,
                crate::CellLimits::TEST_DEFAULT,
                &scope,
                Uuid::from_u128(7),
            );
            let writer = Arc::new(crate::seat::Seat::reading(segment.clone(), Vec::new(), std::time::Instant::now));
            let stand = writer.stand();
            let witnessed = Arc::new(crate::WitnessedTime::new());
            Self { signer, segment, identities, log, writer, witnessed, stand }
        }

        fn origin(&self, records: &[KeeperRecord]) -> AppendOrigin {
            AppendOrigin {
                sent_digest: logkeeper_contract::chain_fold(logkeeper_contract::EMPTY_CHAIN, records),
                log: self.log.clone(),
                writer: Arc::clone(&self.writer),
                witnessed: Arc::clone(&self.witnessed),
                sent_stand: Arc::clone(&self.stand),
            }
        }

        fn verify_observation(
            &self,
            at: Lsn,
            last: Lsn,
            times: &[i64],
            bounds: logkeeper_contract::ClockBounds,
            max_wall_us: Option<i64>,
        ) -> std::result::Result<VerifiedGroupObservation, VerifiedAppendError> {
            let verified = self.verify(at, last, times, bounds, max_wall_us)?;
            VerifiedGroupObservation::bind(self.origin(&Self::records(at, last)), at, last, verified)
        }

        fn records(at: Lsn, last: Lsn) -> Vec<KeeperRecord> {
            (at.0..=last.0)
                .map(|position| {
                    let tag = (position & 0xff) as u8;
                    KeeperRecord::new(Bytes::from(vec![tag]), [tag; 32])
                })
                .collect()
        }

        fn build_appended(
            &self,
            at: Lsn,
            last: Lsn,
            times: &[i64],
            bounds: logkeeper_contract::ClockBounds,
        ) -> (Vec<KeeperRecord>, logkeeper_contract::Appended) {
            let records = Self::records(at, last);
            let prefix = Self::records(self.segment.genesis.base, Lsn(at.0 - 1));
            let previous = logkeeper_contract::chain_fold(logkeeper_contract::chain_base(self.segment.id), &prefix);
            let reply = self.sign_records(at, &records, previous, times, bounds);
            (records, reply)
        }

        fn sign_records(
            &self, at: Lsn, records: &[KeeperRecord], previous: [u8; 32],
            times: &[i64], bounds: logkeeper_contract::ClockBounds,
        ) -> logkeeper_contract::Appended {
            use logkeeper_contract::{Appended, PositionState, SignedPosition, ZERO_NONCE, chain_fold, plain_root};

            let last = Lsn(at.0 + records.len() as u64 - 1);
            let root = plain_root(at, records.iter().map(|record| record.plain_commit)).unwrap();
            let chain = chain_fold(previous, records);
            let seal = BatchSeal::sign_batch(
                &self.signer,
                self.segment.id,
                last,
                Lsn(at.0 - 1),
                previous,
                chain,
                root,
                last,
            );
            let stamps = Stamps {
                segment: self.segment.id,
                nonce: Some(ZERO_NONCE),
                stamps: self.segment.genesis.members.iter().zip(times.iter().copied()).map(|(member, at_us)| {
                    SignedPosition::sign(
                        &self.identities.issue(member.keeper, member.zone.clone()),
                        member.store,
                        self.segment.id,
                        PositionState::Open,
                        last,
                        chain,
                        at_us,
                        bounds,
                        ZERO_NONCE,
                    ).unwrap()
                }).collect(),
            };
            Appended::Committed { seal, stamps, links: Vec::new() }
        }

        fn verify(
            &self,
            at: Lsn,
            last: Lsn,
            times: &[i64],
            bounds: logkeeper_contract::ClockBounds,
            max_wall_us: Option<i64>,
        ) -> std::result::Result<VerifiedAppend, VerifiedAppendError> {
            let (records, appended) = self.build_appended(at, last, times, bounds);
            let expected = logkeeper_contract::AppendExpectation::for_records(
                self.segment.id, at, &records, max_wall_us,
            ).unwrap();
            appended.verify(&self.segment, &expected, &*self.identities)
                .map_err(VerifiedAppendError::InvalidAck)
        }
    }

    #[tokio::test]
    async fn split_append_polls_past_a_held_reply_but_folds_only_in_order() {
        let fixture = VerifiedFixture::new();
        let (release, held) = tokio::sync::oneshot::channel();
        let (started, mut later) = tokio::sync::oneshot::channel();
        let first_verified = fixture.verify_observation(Lsn(1), Lsn(2), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None);
        let second_verified = fixture.verify_observation(Lsn(3), Lsn(3), &[30, 40], logkeeper_contract::ClockBounds::DEFAULT, None);
        let first = async move {
            held.await.unwrap();
            first_verified
        };
        let second = async move {
            started.send(()).unwrap();
            second_verified
        };
        let mut inflight: FuturesOrdered<std::pin::Pin<Box<dyn Future<Output = Delivery> + Send>>> = FuturesOrdered::new();
        inflight.push_back(Box::pin(first));
        inflight.push_back(Box::pin(second));
        let mut landed = Landed::open(Lsn(1));
        {
            let drain = landed.drain(&mut inflight);
            futures::pin_mut!(drain);
            assert!(futures::poll!(&mut drain).is_pending());
            assert_eq!(later.try_recv(), Ok(()));
            assert_eq!(fixture.witnessed.latest(), None);
            release.send(()).unwrap();
            drain.await.unwrap();
        }
        assert_eq!(fixture.witnessed.latest(), None);
        assert_eq!(landed.observe().unwrap().head, Lsn(3));
        assert_eq!(fixture.witnessed.unfolded(Lsn(4)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(2), Lsn(3)]);
    }

    #[tokio::test]
    async fn split_append_rejects_short_quorum_after_prefix_preserving_carried_witness_and_bounds() {
        let fixture = VerifiedFixture::new();
        let wide = logkeeper_contract::ClockBounds::new(10_000_000, 10_000_000, 200).unwrap();
        // Pre-existing pending witness W0 carried by the second physical group (Lsn(6)).
        let w0 = fixture.verify_observation(Lsn(4), Lsn(4), &[1_000_000, 1_000_010], logkeeper_contract::ClockBounds::DEFAULT, None).unwrap();
        let _ = w0.observe();
        assert_eq!(fixture.witnessed.unfolded(Lsn(6)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(4)]);

        let first = fixture.verify_observation(Lsn(5), Lsn(5), &[2_000_000, 2_000_010], logkeeper_contract::ClockBounds::DEFAULT, None);
        let second = fixture.verify_observation(Lsn(6), Lsn(6), &[3_000_000], wide, None);
        assert!(matches!(second, Err(VerifiedAppendError::InvalidAck(AppendVerificationError::InsufficientQuorum { .. }))));

        let mut inflight: FuturesOrdered<std::pin::Pin<Box<dyn Future<Output = Delivery> + Send>>> = FuturesOrdered::new();
        inflight.push_back(Box::pin(std::future::ready(first)));
        inflight.push_back(Box::pin(std::future::ready(second)));
        let mut landed = Landed::open(Lsn(5));
        assert!(landed.drain(&mut inflight).await.is_err());
        assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
        // Only group 1 (Lsn(5)) folded; W0 (Lsn(4), carried by rejected group 2) is preserved; wide bounds ignored.
        assert_eq!(fixture.witnessed.unfolded(Lsn(7)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(4), Lsn(5)]);
        assert_eq!(fixture.log.clock_bounds(), logkeeper_contract::ClockBounds::DEFAULT);
    }

    #[tokio::test]
    async fn three_group_split_stops_at_failed_middle_group_without_folding_later_group() {
        let fixture = VerifiedFixture::new();
        let first = fixture.verify_observation(Lsn(1), Lsn(1), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None);
        let second = fixture.verify_observation(Lsn(2), Lsn(2), &[30], logkeeper_contract::ClockBounds::DEFAULT, None);
        let third = fixture.verify_observation(Lsn(3), Lsn(3), &[40, 50], logkeeper_contract::ClockBounds::DEFAULT, None);
        let extra_after_stop = fixture.verify_observation(Lsn(3), Lsn(3), &[40, 50], logkeeper_contract::ClockBounds::DEFAULT, None);

        let mut inflight: FuturesOrdered<std::pin::Pin<Box<dyn Future<Output = Delivery> + Send>>> = FuturesOrdered::new();
        inflight.push_back(Box::pin(std::future::ready(first)));
        inflight.push_back(Box::pin(std::future::ready(second)));
        inflight.push_back(Box::pin(std::future::ready(third)));
        let mut landed = Landed::open(Lsn(1));
        assert!(landed.drain(&mut inflight).await.is_err());
        // Even an explicit later group() call after stopping cannot fill the hole at Lsn(2).
        assert!(landed.group(extra_after_stop).is_err());
        assert!(fixture.stand.unknown_seen());
        assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
        assert_eq!(fixture.witnessed.unfolded(Lsn(4)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
    }

    #[test]
    fn wrong_end_with_valid_signed_stamps_and_wider_bounds_mutates_no_evidence() {
        let wide = logkeeper_contract::ClockBounds::new(10_000_000, 10_000_000, 200).unwrap();
        for (actual_at, actual_end) in [(Lsn(6), Lsn(7)), (Lsn(5), Lsn(5))] {
            let fixture = VerifiedFixture::new();
            let w0 = fixture.verify_observation(Lsn(4), Lsn(4), &[1_000_000, 1_000_010], logkeeper_contract::ClockBounds::DEFAULT, None).unwrap();
            let _ = w0.observe();
            assert_eq!(fixture.witnessed.unfolded(Lsn(6)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(4)]);

            let first = fixture.verify_observation(Lsn(5), Lsn(5), &[2_000_000, 2_000_010], logkeeper_contract::ClockBounds::DEFAULT, None);
            let expected_records = VerifiedFixture::records(Lsn(6), Lsn(6));
            let expected_for_6 = logkeeper_contract::AppendExpectation::for_records(
                fixture.segment.id, Lsn(6), &expected_records, None,
            ).unwrap();
            let (_, wrong_end_ack) = fixture.build_appended(actual_at, actual_end, &[3_000_000, 3_000_010], wide);
            let second = wrong_end_ack
                .verify(&fixture.segment, &expected_for_6, &*fixture.identities)
                .map_err(VerifiedAppendError::InvalidAck)
                .and_then(|verified| VerifiedGroupObservation::bind(fixture.origin(&expected_records), Lsn(6), Lsn(6), verified));
            assert!(matches!(
                second,
                Err(VerifiedAppendError::InvalidAck(AppendVerificationError::EndMismatch {
                    expected: Lsn(6),
                    actual,
                })) if actual == actual_end,
            ));

            let mut landed = Landed::open(Lsn(5));
            landed.group(first).unwrap();
            assert!(landed.group(second).is_err());
            assert!(matches!(&landed, Landed::Stopped {
                cause: StoppedCause::EndMismatch { expected: Lsn(6), actual }, ..
            } if *actual == actual_end));
            assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Unavailable)));
            assert_eq!(fixture.witnessed.unfolded(Lsn(8)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(4), Lsn(5)]);
            assert_eq!(fixture.log.clock_bounds(), logkeeper_contract::ClockBounds::DEFAULT);
        }
    }

    #[test]
    fn an_empty_over_ceiling_or_unbound_reply_never_acknowledges() {
        let wide = logkeeper_contract::ClockBounds::new(10_000_000, 10_000_000, 200).unwrap();
        // 1. Empty stamps
        {
            let fixture = VerifiedFixture::new();
            let mut landed = Landed::open(Lsn(1));
            let outcome = fixture.verify_observation(Lsn(1), Lsn(1), &[], wide, None);
            assert!(landed.group(outcome).is_err());
            assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
            assert_eq!(fixture.witnessed.latest(), None);
            assert_eq!(fixture.log.clock_bounds(), logkeeper_contract::ClockBounds::DEFAULT);
        }
        // 2. Over ceiling (stamp at 20 exceeds ceiling 19)
        {
            let fixture = VerifiedFixture::new();
            let mut landed = Landed::open(Lsn(1));
            let outcome = fixture.verify_observation(Lsn(1), Lsn(1), &[10, 20], wide, Some(19));
            assert!(matches!(outcome, Err(VerifiedAppendError::InvalidAck(AppendVerificationError::CeilingExceeded { ceiling: 19, actual: 20 }))));
            assert!(landed.group(outcome).is_err());
            assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
            assert_eq!(fixture.witnessed.latest(), None);
            assert_eq!(fixture.log.clock_bounds(), logkeeper_contract::ClockBounds::DEFAULT);
        }
        // 3. Unbound writer genesis
        {
            let fixture = VerifiedFixture::new();
            let mut landed = Landed::open(Lsn(1));
            let mut unbound_genesis = fixture.segment.genesis.clone();
            unbound_genesis.writer_binding = logkeeper_testkit::unbound_writer();
            let unbound_segment = SegmentRef::new(unbound_genesis);
            let (records, ack) = fixture.build_appended(Lsn(1), Lsn(1), &[10, 20], wide);
            let expected = logkeeper_contract::AppendExpectation::for_records(unbound_segment.id, Lsn(1), &records, None).unwrap();
            let outcome = ack
                .verify(&unbound_segment, &expected, &*fixture.identities)
                .map_err(VerifiedAppendError::InvalidAck)
                .and_then(|verified| VerifiedGroupObservation::bind(fixture.origin(&records), Lsn(1), Lsn(1), verified));
            assert!(matches!(outcome, Err(VerifiedAppendError::InvalidAck(AppendVerificationError::InvalidWriterBinding))));
            assert!(landed.group(outcome).is_err());
            assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
            assert_eq!(fixture.witnessed.latest(), None);
            assert_eq!(fixture.log.clock_bounds(), logkeeper_contract::ClockBounds::DEFAULT);
        }
    }

    #[test]
    fn matching_chains_cannot_bridge_two_openings_of_one_segment() {
        let f = VerifiedFixture::new();
        let other = crate::seat::Seat::reading(f.segment.clone(), Vec::new(), std::time::Instant::now);
        let group = |n| f.verify_observation(
            Lsn(n), Lsn(n), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None,
        ).unwrap();
        let mut settled = SettlementPrefix::default();
        settled.observe(group(1)).unwrap();
        let mut next = group(2);
        assert_eq!(settled.next_index(&next), Some(1));
        next.origin.sent_stand = other.stand();
        assert!(settled.next_index(&next).is_none());
        assert!(!next.observe().packet.follows(&settled.packets[0]));
        let mut prefix = VerifiedPrefix::default();
        prefix.push(group(1)).unwrap();
        let mut second = group(2);
        second.origin.sent_stand = other.stand();
        assert!(prefix.push(second).is_err());
    }

    #[test]
    fn adjacent_verified_replies_with_different_chains_do_not_join() {
        let f = VerifiedFixture::new();
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let first = f.verify_observation(Lsn(1), Lsn(1), &[10, 20], bounds, None).unwrap();
        let (records, mut reply) = f.build_appended(Lsn(2), Lsn(2), &[30, 40], bounds);
        let logkeeper_contract::Appended::Committed { seal, .. } = &mut reply else { unreachable!() };
        *seal = BatchSeal::sign_batch(&f.signer, f.segment.id, seal.last, seal.previous_last,
            [99; 32], seal.chain, seal.plain_root, seal.commit);
        let expected = AppendExpectation::for_records(f.segment.id, Lsn(2), &records, None).unwrap();
        let verified = reply.verify(&f.segment, &expected, &*f.identities).unwrap();
        let second = VerifiedGroupObservation::bind(f.origin(&records), Lsn(2), Lsn(2), verified).unwrap();
        let mut prefix = VerifiedPrefix::default();
        prefix.push(first).unwrap();
        assert!(prefix.push(second).is_err());
        assert!(f.stand.unknown_seen());
        assert_eq!(f.witnessed.latest(), None);
    }

    #[test]
    fn an_acknowledged_packet_extends_only_the_packet_its_signed_chain_continues() {
        let f = VerifiedFixture::new();
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let end = |observation: VerifiedGroupObservation| ConsumedTo::acknowledged(&observation.observe().packet).unwrap();
        let group = |n| end(f.verify_observation(Lsn(n), Lsn(n), &[10, 20], bounds, None).unwrap());
        let (first, second, third) = (group(1), group(2), group(3));
        assert_eq!((first.last(), second.last()), (Lsn(1), Lsn(2)));
        assert!(second.extends(&first) && third.extends(&second));
        assert!(first.is(&group(1)) && !first.is(&second), "a lost acknowledgement settles as the same packet");

        let (records, mut reply) = f.build_appended(Lsn(2), Lsn(2), &[30, 40], bounds);
        let logkeeper_contract::Appended::Committed { seal, .. } = &mut reply else { unreachable!() };
        *seal = BatchSeal::sign_batch(&f.signer, f.segment.id, seal.last, seal.previous_last,
            [99; 32], seal.chain, seal.plain_root, seal.commit);
        let expected = AppendExpectation::for_records(f.segment.id, Lsn(2), &records, None).unwrap();
        let verified = reply.verify(&f.segment, &expected, &*f.identities).unwrap();
        let other = end(VerifiedGroupObservation::bind(f.origin(&records), Lsn(2), Lsn(2), verified).unwrap());
        assert!(!other.extends(&first), "the packet was acknowledged over another record 1");
    }

    #[test]
    fn a_shorter_reply_cannot_hide_a_conflicting_covering_seal() {
        use logkeeper_contract::Appended;
        assert!(PacketSettlement::remaining(&[]).is_none());
        let f = VerifiedFixture::new();
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let group = |n| f.verify_observation(Lsn(n), Lsn(n), &[10, 20], bounds, None).unwrap();
        let first = |conflict: bool| {
            let (records, Appended::Committed { seal, .. }) =
                f.build_appended(Lsn(1), Lsn(1), &[10, 20], bounds) else { unreachable!() };
            let (_, Appended::Committed { seal: second, .. }) =
                f.build_appended(Lsn(2), Lsn(2), &[10, 20], bounds) else { unreachable!() };
            let (_, Appended::Committed { seal: third, stamps, .. }) =
                f.build_appended(Lsn(3), Lsn(3), &[10, 20], bounds) else { unreachable!() };
            let link = BatchSeal::sign_batch(&f.signer, f.segment.id, third.last, third.previous_last,
                third.previous, third.chain, if conflict { [99; 32] } else { third.plain_root }, Lsn(1));
            let reply = Appended::Committed { seal, stamps, links: vec![second, link] };
            let expected = AppendExpectation::for_records(f.segment.id, Lsn(1), &records, None).unwrap();
            let verified = reply.verify(&f.segment, &expected, &*f.identities).unwrap();
            VerifiedGroupObservation::bind(f.origin(&records), Lsn(1), Lsn(1), verified).unwrap()
        };
        let mut prefix = VerifiedPrefix::default();
        let opening = first(false);
        let links = opening.reply().links().as_ptr();
        prefix.push(opening).unwrap();
        prefix.push(group(2)).unwrap();
        assert_eq!(prefix.covering, 0);
        prefix.push(group(3)).unwrap();
        assert_eq!(prefix.covering, 2);
        let good = prefix.observe_all().unwrap();
        assert_eq!(good.head, Lsn(3));
        assert_eq!(good.packets[0].links.as_ptr(), links);
        assert_eq!(PacketSettlement::remaining(&good.packets[..1]).unwrap(), &good.packets[0].links[..]);
        assert_eq!(PacketSettlement::remaining(&good.packets[..2]).unwrap(), &good.packets[0].links[1..]);
        assert!(PacketSettlement::remaining(&good.packets).unwrap().is_empty());
        assert_ne!(good.packets[0].links[1].commit, good.packets[2].end());
        let limited = f.verify_observation(Lsn(3), Lsn(3), &[10, 20], bounds, Some(21)).unwrap();
        let mut settled = SettlementPrefix::default();
        settled.observe(first(false)).unwrap();
        settled.observe(group(2)).unwrap();
        assert_eq!(settled.covering, 0);
        assert_eq!(settled.observe(limited).unwrap().end(), Lsn(3));
        assert_eq!(settled.covering, 2);
        assert!(PacketSettlement::remaining(&settled.into_packets()).unwrap().is_empty());
        assert!(PacketSettlement::remaining(&[good.packets[0].clone(), good.packets[2].clone()]).is_none());

        let mut bad = VerifiedPrefix::default();
        bad.push(first(true)).unwrap();
        bad.push(group(2)).unwrap();
        assert!(bad.push(group(3)).is_err());
        assert!(f.stand.unknown_seen());
        let mut prior = SettlementPrefix::default();
        prior.observe(first(true)).unwrap();
        prior.observe(group(2)).unwrap();
        assert!(matches!(prior.observe(group(3)), Err(SegmentLogError::Corrupted)));
        assert_eq!(prior.covering, 0);
        let prior = prior.into_packets();
        assert_eq!(prior.len(), 2);
        let packets = [prior[0].clone(), prior[1].clone(), good.packets[2].clone()];
        assert!(PacketSettlement::remaining(&packets).is_none());
    }

    #[test]
    fn covering_reply_index_refuses_invalid_offsets_and_resets_at_a_roll() {
        use super::cover::advance_index;

        let f = VerifiedFixture::new();
        let group = f.verify_observation(
            Lsn(1), Lsn(1), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None,
        ).unwrap();
        let packet = group.reply().packet();
        assert_eq!(advance_index(&[], 3, 2, true, packet, &[]), None);
        assert_eq!(advance_index(&[], 0, 2, true, packet, &[]), None);
        assert_eq!(advance_index(&[], 2, 2, true, packet, &[]), Some(3));
        assert_eq!(advance_index(&[], 0, 2, false, packet, &[]), Some(3));
        assert_eq!(advance_index(&[], 0, usize::MAX, false, packet, &[]), None);
        assert_eq!(cover::extend(
            &[], &group, 1, |owner| owner.reply().links(), Some((true, packet)), &[],
        ), None);
    }

    #[test]
    fn ordered_delivery_rejects_a_gap_and_a_changed_opening_on_the_same_segment() {
        let f = VerifiedFixture::new();
        let group = |n| f.verify_observation(
            Lsn(n), Lsn(n), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None,
        );
        let mut landed = Landed::open(Lsn(1));
        landed.group(group(1)).unwrap();
        assert!(landed.group(group(3)).is_err());
        assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
        assert_eq!(f.witnessed.unfolded(Lsn(4)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);

        let f = VerifiedFixture::new();
        let mut settled = SettlementPrefix::default();
        settled.observe(f.verify_observation(Lsn(1), Lsn(1), &[10, 20],
            logkeeper_contract::ClockBounds::DEFAULT, None).unwrap()).unwrap();
        let mut next = f.verify_observation(Lsn(2), Lsn(2), &[10, 20],
            logkeeper_contract::ClockBounds::DEFAULT, None).unwrap();
        assert_eq!(settled.next_index(&next), Some(1));
        next.origin.sent_stand = crate::seat::Seat::reading(
            f.segment.clone(), Vec::new(), std::time::Instant::now,
        ).stand();
        assert!(matches!(settled.observe(next), Err(SegmentLogError::Corrupted)));
        assert_eq!(settled.into_packets().len(), 1);
        assert_eq!(f.witnessed.unfolded(Lsn(4)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
    }

    #[test]
    fn settlement_requires_every_original_packet_and_the_sending_handle() {
        let fixture = VerifiedFixture::new();
        let packet = |f: &VerifiedFixture, n| f.verify_observation(
            Lsn(n), Lsn(n), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None,
        ).unwrap().observe().packet;
        let first = packet(&fixture, 1);
        let middle = packet(&fixture, 2);
        let last = packet(&fixture, 3);
        assert!(middle.follows(&first) && last.follows(&middle));
        assert!(!last.follows(&first));
        assert!(!middle.follows(&middle));
        let other = VerifiedFixture::new();
        assert_eq!(other.segment.genesis.writer_node, fixture.segment.genesis.writer_node);
        assert!(!packet(&other, 2).follows(&first));

        let mut records = vec![(Lsn(1), VerifiedFixture::records(Lsn(1), Lsn(1)).remove(0))];
        let packets = std::slice::from_ref(&first);
        assert_eq!(PacketSettlement::settled_end(packets, &records, None), Some(Lsn(1)));
        assert_eq!(PacketSettlement::settled_end(packets, &records, Some(50)), None);
        records[0].1.plain_commit[0] ^= 1;
        assert_eq!(PacketSettlement::settled_end(packets, &records, None), None);
    }

    #[test]
    fn prepared_claim_uses_the_original_positions_order_and_limit() {
        let f = VerifiedFixture::new();
        let reply = f.verify_observation(
            Lsn(1), Lsn(2), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, Some(21),
        ).unwrap();
        let packets = [reply.observe().packet];
        let mut records = (1..=2).map(Lsn).zip(VerifiedFixture::records(Lsn(1), Lsn(2))).collect::<Vec<_>>();
        assert_eq!(PacketSettlement::settled_end(&packets, &records, Some(21)), Some(Lsn(2)));
        assert_eq!(PacketSettlement::settled_end(&packets, &records, Some(20)), None);
        assert_eq!(PacketSettlement::settled_end(&packets, &records[..1], Some(21)), None);
        records[0].0 = Lsn(2);
        records[1].0 = Lsn(3);
        assert_eq!(PacketSettlement::settled_end(&packets, &records, Some(21)), None);
        records.swap(0, 1);
        records[0].0 = Lsn(1);
        records[1].0 = Lsn(2);
        assert_eq!(PacketSettlement::settled_end(&packets, &records, Some(21)), None);
    }

    #[test]
    fn coverage_rejects_a_foreign_middle_even_with_matching_roots_and_endpoints() {
        let local = VerifiedFixture::new();
        let other = VerifiedFixture::new();
        let bytes = Bytes::from(vec![0; APPEND_BYTES]);
        let records = (1..=3).map(|n| {
            (Lsn(n), KeeperRecord::new(bytes.clone(), [n as u8; 32]))
        }).collect::<Vec<_>>();
        let packet = |f: &VerifiedFixture, i: usize| {
            let (at, record) = &records[i];
            let previous = logkeeper_contract::chain_fold(
                logkeeper_contract::chain_base(f.segment.id), records[..i].iter().map(|(_, r)| r),
            );
            let group = std::slice::from_ref(record);
            let reply = f.sign_records(*at, group, previous, &[10, 20], logkeeper_contract::ClockBounds::DEFAULT);
            let expected = AppendExpectation::for_records(f.segment.id, *at, group, None).unwrap();
            let verified = reply.verify(&f.segment, &expected, &*f.identities).unwrap();
            VerifiedGroupObservation::bind(f.origin(group), *at, *at, verified).unwrap().observe().packet
        };
        let mut packets = [packet(&local, 0), packet(&local, 1), packet(&local, 2)];
        assert_eq!(PacketSettlement::settled_end(&packets, &records, None), Some(Lsn(3)));
        assert_eq!(PacketSettlement::settled_end(&[packets[0].clone(), packets[2].clone()], &records, None), None);
        let duplicate = [packets[0].clone(), packet(&local, 0), packets[2].clone()];
        assert_eq!(PacketSettlement::settled_end(&duplicate, &records, None), None);
        packets[1] = packet(&other, 1);
        assert_eq!(PacketSettlement::settled_end(&packets, &records, None), None);
    }

    #[test]
    fn matching_plain_claim_cannot_substitute_stored_bytes() {
        let f = VerifiedFixture::new();
        let reply = f.verify_observation(
            Lsn(1), Lsn(2), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None,
        ).unwrap();
        let packets = [reply.observe().packet];
        let mut records = (1..=2).map(Lsn).zip(VerifiedFixture::records(Lsn(1), Lsn(2))).collect::<Vec<_>>();
        assert_eq!(group_digest(&records), logkeeper_contract::chain_fold(
            logkeeper_contract::EMPTY_CHAIN, records.iter().map(|(_, record)| record),
        ));
        assert_eq!(PacketSettlement::settled_end(&packets, &records, None), Some(Lsn(2)));
        records[0].1.bytes = Bytes::from_static(b"x");
        assert_eq!(PacketSettlement::settled_end(&packets, &records, None), None);
    }

    #[test]
    fn a_definite_refusal_after_a_committed_group_is_unknown_for_the_batch() {
        let fixture = VerifiedFixture::new();
        let refusal = || Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Full)));
        let mut empty = Landed::open(Lsn(1));
        assert!(empty.group(refusal()).is_err());
        assert_eq!(empty.observe(), Err(AppendFailure::Definite(SegmentLogError::Full)));
        assert_eq!(fixture.witnessed.latest(), None);

        let mut split = Landed::open(Lsn(1));
        let first = fixture.verify_observation(Lsn(1), Lsn(1), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None);
        split.group(first).unwrap();
        assert!(split.group(refusal()).is_err());
        assert_eq!(fixture.witnessed.latest(), None);
        assert_eq!(split.observe(), Err(AppendFailure::Unknown(SegmentLogError::Full)));
        assert_eq!(fixture.witnessed.unfolded(Lsn(3)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
    }

    #[test]
    fn keeper_limits_refuse_an_unclaimable_suffix_before_the_first_group() {
        use logkeeper_contract::MAX_APPEND_RECORDS;

        let small = KeeperRecord::new(Bytes::from_static(b"x"), [1; 32]);
        let row = |at| (Lsn(at), small.clone());
        assert_eq!(append_group_ranges(&[]), Err(SegmentLogError::Malformed));
        assert_eq!(append_group_ranges(&[row(0)]), Err(SegmentLogError::Malformed));
        assert_eq!(append_group_ranges(&[row(1), row(3)]), Err(SegmentLogError::Malformed));
        let first = u64::MAX - MAX_APPEND_RECORDS as u64;
        let invalid: Vec<_> = (first..=u64::MAX).map(row).collect();
        assert_eq!(append_group_ranges(&invalid), Err(SegmentLogError::Malformed));
        let valid: Vec<_> = (first - 1..u64::MAX).map(row).collect();
        let groups = append_group_ranges(&valid).unwrap();
        assert_eq!(groups, [0..MAX_APPEND_RECORDS, MAX_APPEND_RECORDS..valid.len()]);
        for range in groups {
            let group = &valid[range];
            let actual = AppendExpectation::for_positioned_records(SegmentId(1), group, None);
            let (at, rows) = claim_rows(group, KeeperRecord::clone).unwrap();
            assert!(actual.is_some());
            assert_eq!(actual, AppendExpectation::for_records(SegmentId(1), at, &rows, None));
        }
    }

    #[test]
    fn keeper_limits_sender_keeps_each_descriptor_and_refuses_gaps() {
        let first = KeeperRecord::new(Bytes::from_static(b"first"), [1; 32]);
        let second = KeeperRecord::new(Bytes::from_static(b"second"), [2; 32]);
        let mut group = [(Lsn(12), first), (Lsn(13), second)];
        let (at, rows) = claim_rows(&group, KeeperRecord::clone).unwrap();
        assert_eq!(at, Lsn(12));
        assert_eq!(rows.len(), group.len());
        for (row, (_, input)) in rows.iter().zip(&group) {
            assert_eq!(row, input);
            assert_eq!(row.bytes.as_ptr(), input.bytes.as_ptr());
        }
        let claim = AppendExpectation::for_records(SegmentId(1), at, &rows, Some(99));
        assert!(claim.is_some());
        assert_eq!(claim, AppendExpectation::for_positioned_records(SegmentId(1), &group, Some(99)));
        assert!(claim_rows(&[], KeeperRecord::clone).is_none());
        for wrong in [11, 12, 14] {
            group[1].0 = Lsn(wrong);
            assert!(claim_rows(&group, KeeperRecord::clone).is_none());
        }
        group[0].0 = Lsn(u64::MAX);
        group[1].0 = Lsn(0);
        assert!(claim_rows(&group, KeeperRecord::clone).is_none());
    }

    #[test]
    fn keeper_limits_split_at_the_fourth_record_only_when_the_first_three_fill_the_packet() {
        use logkeeper_contract::MAX_APPEND_RECORDS;

        let small = KeeperRecord::new(Bytes::from_static(b"x"), [1; 32]);
        let mut records: Vec<_> = (1..=6).map(|p| (Lsn(p), small.clone())).collect();
        assert_eq!(append_group_ranges(&records).unwrap(), [0..6]);
        records[0].1 = KeeperRecord::new(Bytes::from(vec![0; APPEND_BYTES - 2]), [2; 32]);
        assert_eq!(append_group_ranges(&records).unwrap(), [0..3, 3..6]);
        records[0].1 = KeeperRecord::new(Bytes::from(vec![0; APPEND_BYTES + 1]), [2; 32]);
        assert!(matches!(append_group_ranges(&records), Err(SegmentLogError::TooLarge { .. })));
        let many: Vec<_> = (0..=MAX_APPEND_RECORDS).map(|i| (Lsn(i as u64 + 1), small.clone())).collect();
        assert_eq!(append_group_ranges(&many).unwrap(), [0..MAX_APPEND_RECORDS, MAX_APPEND_RECORDS..many.len()]);
    }

    /// What happens to the seat while a fresh round is out.
    enum DuringRound {
        /// The round answers from the old segment, and its answer arrives after the roll.
        Rolls,
        /// Every round answers from the segment that the seat rolls off before the answer arrives.
        KeepsRolling,
        /// The roll has fenced the old segment and waits for its registration, so the round finds no open segment.
        IsRolling,
    }

    struct RollingReads {
        inner: Arc<dyn logkeeper_contract::HeadReads>,
        seat: Arc<crate::seat::Seat>,
        during: std::sync::Mutex<Option<DuringRound>>,
        registrar: Arc<GatedRegistrar>,
    }

    impl logkeeper_contract::HeadReads for RollingReads {
        fn head<'a>(
            &'a self, log: &'a logkeeper_contract::LogRef,
        ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Option<logkeeper_contract::Versioned<logkeeper_contract::Head>>>> {
            self.inner.head(log)
        }

        fn fresh<'a>(&'a self, log: &'a logkeeper_contract::LogRef) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Fresh>> {
            Box::pin(async move {
                let during = self.during.lock().unwrap().take();
                let from = self.seat.segment().id;
                match during {
                    None => self.inner.fresh(log).await,
                    Some(DuringRound::Rolls) => {
                        let answer = self.inner.fresh(log).await;
                        self.seat.roll(from, None).await.unwrap();
                        answer
                    }
                    Some(DuringRound::KeepsRolling) => {
                        let answer = self.inner.fresh(log).await;
                        self.seat.roll(from, None).await.unwrap();
                        *self.during.lock().unwrap() = Some(DuringRound::KeepsRolling);
                        answer
                    }
                    Some(DuringRound::IsRolling) => {
                        self.registrar.held.store(true, std::sync::atomic::Ordering::Release);
                        let seat = Arc::clone(&self.seat);
                        tokio::spawn(async move { seat.roll(from, None).await });
                        self.registrar.entered.notified().await;
                        Err(Refusal::Unreachable)
                    }
                }
            })
        }

        fn feed<'a>(
            &'a self, log: &'a logkeeper_contract::LogRef, from: Lsn, max: usize,
        ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Feed>> {
            self.inner.feed(log, from, max)
        }
    }

    #[derive(Default)]
    struct GatedRegistrar {
        held: std::sync::atomic::AtomicBool,
        entered: tokio::sync::Notify,
        released: Arc<tokio::sync::Notify>,
    }

    impl crate::seat::SegmentRegistrar for GatedRegistrar {
        fn binding(&self) -> u128 { 7 }

        fn register(&self, _: crate::seat::SegmentOpening) -> futures::future::BoxFuture<'static, Result<()>> {
            let held = self.held.load(std::sync::atomic::Ordering::Acquire);
            if held { self.entered.notify_one(); }
            let released = Arc::clone(&self.released);
            Box::pin(async move {
                if held { released.notified().await; }
                Ok(())
            })
        }
    }

    async fn log_with_a_roll(during: DuringRound) -> (SegmentLog, Arc<GatedRegistrar>) {
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;

        let world = MemoryLog::world(std::time::Duration::from_millis(100));
        let scope = named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let db = crate::log_address::log_ref(&scope.db(Uuid::from_u128(7)));
        let born = handle.birth(&db, Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { writer, .. } = handle.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer") };
        let database = Uuid::from_u128(db.log.0);
        let mut log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(),
                crate::CellLimits::TEST_DEFAULT, scope,
            ).database(database)
        };
        let seat = Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now).with_segment_registration());
        let registrar = Arc::new(GatedRegistrar::default());
        seat.register_segment(Arc::clone(&registrar) as Arc<dyn crate::seat::SegmentRegistrar>).await.unwrap();
        log.set_fixture_head_reads(Arc::new(RollingReads {
            inner: Arc::clone(log.head_reads()), seat: Arc::clone(&seat), during: std::sync::Mutex::new(Some(during)),
            registrar: Arc::clone(&registrar),
        }));
        let log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
            log, writer: seat, epoch: WriterEpoch(1), witnessed: Arc::new(crate::WitnessedTime::new()),
        });
        (log, registrar)
    }

    #[tokio::test]
    async fn a_round_answered_before_a_roll_in_place_reads_no_fence() {
        let (log, _) = log_with_a_roll(DuringRound::Rolls).await;
        let old = log.seat().unwrap().stand();
        assert!(!matches!(log.fresh_head().await, Ok(FreshHead::Fenced)));
        assert_ne!(log.seat().unwrap().segment().id, old.segment.id);
        assert!(!old.fence_seen(), "packets that settled on the old segment stay settled");
        log.seat().unwrap().require_current().unwrap();
    }

    #[tokio::test]
    async fn the_fence_of_a_roll_in_flight_does_not_end_the_seat() {
        let (log, registrar) = log_with_a_roll(DuringRound::IsRolling).await;
        let old = log.seat().unwrap().stand();
        let release = async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            registrar.released.notify_one();
        };
        let (answer, ()) = tokio::join!(log.fresh_head(), release);
        assert!(matches!(answer, Err(SegmentLogError::Unavailable)));
        assert_ne!(log.seat().unwrap().segment().id, old.segment.id, "the roll finished");
        log.seat().unwrap().require_current().unwrap();
    }

    #[tokio::test]
    async fn rounds_that_only_answer_from_left_segments_end_as_unavailable() {
        let (log, _) = log_with_a_roll(DuringRound::KeepsRolling).await;
        let old = log.seat().unwrap().stand();
        assert!(matches!(log.fresh_head().await, Err(SegmentLogError::Unavailable)));
        assert!(!old.fence_seen());
        log.seat().unwrap().require_current().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_stuck_roll_ends_a_head_read_as_unavailable() {
        let (log, registrar) = log_with_a_roll(DuringRound::IsRolling).await;
        let old = log.seat().unwrap().stand();
        assert!(matches!(log.fresh_head().await, Err(SegmentLogError::Unavailable)));
        assert!(!old.fence_seen(), "a stuck roll shows no other writer");
        registrar.released.notify_one();
        log.seat().unwrap().writer.settled().await;
        log.seat().unwrap().require_current().unwrap();
    }

    #[tokio::test]
    async fn delayed_verified_completion_on_rolled_predecessor_observes_cleanly_after_in_place_roll() {
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;

        let world = MemoryLog::world(std::time::Duration::from_millis(100));
        let scope = named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let db = crate::log_address::log_ref(&scope.db(Uuid::from_u128(7)));
        let born = handle.birth(&db, Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { writer, .. } = handle.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer") };
        let database = Uuid::from_u128(db.log.0);
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let seat_writer = Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now));
        let witnessed = Arc::new(crate::WitnessedTime::new());
        let s1 = seat_writer.segment();
        let segment_log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
            log, writer: Arc::clone(&seat_writer), epoch: WriterEpoch(1), witnessed: Arc::clone(&witnessed),
        });
        let Claim::Sent(pending) = segment_log.send(
            SealedRows::raw(vec![(s1.genesis.base, KeeperRecord::new(Bytes::from_static(b"r1"), [1; 32]))]),
            AppendKind::Other,
        ).await.unwrap() else { panic!("expected idle seat") };
        // Complete verifies the reply against S1 and releases `held`, allowing an in-place roll S1 -> S2
        // before the ordered owner observes the completion.
        let completed = pending.complete().await;
        seat_writer.roll(s1.id, None).await.unwrap();
        assert_ne!(seat_writer.segment().id, s1.id);
        let observed = completed.observe().unwrap();
        assert_eq!(observed.head, s1.genesis.base);
        assert!(observed.stamps.is_some());
        assert_eq!(observed.authority, ObservedAuthority::RolledPredecessor);
        assert_eq!(witnessed.unfolded(Lsn(s1.genesis.base.0 + 1)).iter().map(|w| w.through).collect::<Vec<_>>(), [s1.genesis.base]);

        let seat = segment_log.seat().unwrap();
        assert!(seat.require_settlement(&observed.packets).unwrap()
            .holds(seat.database_id(), WriterEpoch(1), observed.packets.last().unwrap().end()));
        let other_epoch = SeatedLog { epoch: WriterEpoch(2), ..seat.clone() };
        assert_eq!(other_epoch.require_settlement(&observed.packets), Err(SegmentLogError::Unavailable));
        assert_eq!(other_epoch.writer.recover_append(&other_epoch.log, s1.id, 2).await,
            Err(Refusal::Fenced.into()));
        assert!(matches!(other_epoch.send_group(
            SealedGroup::raw(&[(seat.segment().genesis.base, KeeperRecord::new(Bytes::from_static(b"stale"), [2; 32]))]),
            AppendKind::Other, None,
        ).await, Err(WriteError::Definite(Refusal::Fenced))));
        let other_witness = SeatedLog { witnessed: Arc::new(crate::WitnessedTime::new()), ..seat.clone() };
        assert_eq!(other_witness.require_settlement(&observed.packets), Err(SegmentLogError::Unavailable));
        let retained = observed.packets[0].receipt;
        let prepared = [(s1.genesis.base, KeeperRecord::new(Bytes::from_static(b"r1"), [1; 32]))];
        assert_eq!(seat.settle_prepared(&observed.packets, &prepared, None), Ok(s1.genesis.base));
        let changed = [(s1.genesis.base, KeeperRecord::new(Bytes::from_static(b"r2"), [1; 32]))];
        assert_eq!(seat.settle_prepared(&observed.packets, &changed, None), Err(SegmentLogError::Corrupted));
        observed.packets[0].stand.mark_unknown();
        assert_eq!(PacketSettlement::settled_end(&observed.packets, &prepared, None), Some(s1.genesis.base));
        assert_eq!(seat.settle_prepared(&observed.packets, &prepared, None), Err(SegmentLogError::Unavailable));
        assert_eq!(observed.packets[0].receipt, retained);
        assert_eq!(observed.packets[0].authority, ObservedAuthority::RolledPredecessor);
        assert_eq!(seat.require_settlement(&observed.packets), Err(SegmentLogError::Unavailable));
        seat.require_current().unwrap();
        let s2 = seat.segment();
        let Claim::Sent(pending) = segment_log.send(
            SealedRows::raw(vec![(s2.genesis.base, KeeperRecord::new(Bytes::from_static(b"r2"), [2; 32]))]),
            AppendKind::Other,
        ).await.unwrap() else { panic!("expected idle seat") };
        let completed = pending.complete().await;
        let before = seat.stand();
        seat_writer.forget(&[s1.id]);
        assert!(!Arc::ptr_eq(&before, &seat.stand()));
        let observed = completed.observe().unwrap();
        assert_eq!(observed.authority, ObservedAuthority::CurrentActive);
        seat.require_settlement(&observed.packets).unwrap();
        before.mark_unknown();
        assert_eq!(seat.require_settlement(&observed.packets), Err(SegmentLogError::Unavailable));
        drop(seat_writer.withdraw().await);
        assert!(before.fence_seen());
        assert_eq!(seat.require_settlement(&observed.packets), Err(SegmentLogError::Fenced));
    }

    #[tokio::test]
    async fn late_verified_reply_after_takeover_settles_originating_prefix_as_historical_only() {
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;

        let world = MemoryLog::world(std::time::Duration::from_millis(100));
        let scope = named("cell", "pool");
        let handle_a = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let handle_b = Arc::new(MemoryLog::handle(&world, [2; 32], NodeId(2), cluster(&scope.cell), group_id(&scope.pool)));
        let db = crate::log_address::log_ref(&scope.db(Uuid::from_u128(17)));
        let born = handle_a.birth(&db, Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head: head_a, writer: writer_a } = handle_a.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer A") };
        let database = Uuid::from_u128(db.log.0);
        let log_a = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::clone(&handle_a), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            )
            .database(database)
        };
        let seat_a = Arc::new(crate::seat::Seat::new(writer_a, Vec::new(), std::time::Instant::now));
        let witnessed_a = Arc::new(crate::WitnessedTime::new());
        let s1 = seat_a.segment();
        let seg_log_a = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
            log: log_a,
            writer: Arc::clone(&seat_a),
            epoch: WriterEpoch(head_a.version.0),
            witnessed: Arc::clone(&witnessed_a),
        });
        let Claim::Sent(pending_a) = seg_log_a.send(
            SealedRows::raw(vec![
                (s1.genesis.base, KeeperRecord::new(Bytes::from_static(b"g1-0"), [1; 32])),
                (Lsn(s1.genesis.base.0 + 1), KeeperRecord::new(Bytes::from_static(b"g1-1"), [2; 32])),
            ]),
            AppendKind::Other,
        ).await.unwrap() else { panic!("expected idle seat A") };
        let completed_a = pending_a.complete().await;

        let second_at = Lsn(s1.genesis.base.0 + 2);
        let second = seg_log_a.seated_on().unwrap().send_group(
            SealedGroup::raw(&[(second_at, KeeperRecord::new(Bytes::from_static(b"second"), [3; 32]))]),
            AppendKind::Other, None,
        ).await.unwrap().await.unwrap();
        assert_eq!(second.authority(), ObservedAuthority::CurrentActive);
        assert!(witnessed_a.unfolded(Lsn(second_at.0 + 1)).is_empty());

        // Writer B takes over after quiet silence and A withdraws its stale capability before observing the late reply.
        world.lock().unwrap().silence([1; 32]);
        let Sealed::Hot { head: head_b, writer: writer_b } = handle_b.seal(
            logkeeper_contract::SealEnvelope::new(&db, head_a.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected takeover writer B") };
        let _ = seat_a.withdraw().await;

        let observed = completed_a.observe().unwrap();
        assert_eq!(observed.head, Lsn(s1.genesis.base.0 + 1));
        assert_eq!(observed.authority, ObservedAuthority::HistoricalOnly);
        assert!(seg_log_a.seated_on().unwrap().require_settlement(&observed.packets).is_err());
        assert!(seat_a.is_withdrawn());
        assert!(seat_a.stand().fence_seen());
        assert_eq!(
            witnessed_a.unfolded(Lsn(s1.genesis.base.0 + 2)).iter().map(|w| w.through).collect::<Vec<_>>(),
            [Lsn(s1.genesis.base.0 + 1)],
        );
        assert_eq!(second.authority(), ObservedAuthority::HistoricalOnly);
        let late = second.observe();
        assert_eq!((late.packet.receipt.expectation().at(), late.packet.end(), late.packet.authority), (second_at, second_at, ObservedAuthority::HistoricalOnly));
        assert!(late.packet.follows(&observed.packets[0]));
        let next = Lsn(second_at.0 + 1);
        assert_eq!(writer_b.segment().genesis.base, next);
        let successor = SeatedLog {
            log: {
                let state = world.lock().unwrap();
                crate::PoolLog::over(
                    rtdb_effects::system::monotonic(), handle_b, state.segment_keys(), state.identities(),
                    crate::CellLimits::TEST_DEFAULT, named("cell", "pool"),
                ).database(database)
            },
            writer: Arc::new(crate::seat::Seat::new(writer_b, Vec::new(), std::time::Instant::now)),
            epoch: WriterEpoch(head_b.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let history = [observed.packets[0].clone(), late.packet];
        assert_eq!(successor.require_settlement(&history), Err(SegmentLogError::Unavailable));
        assert!(successor.witnessed.unfolded(next).is_empty());
        let fresh = successor.send_group(
            SealedGroup::raw(&[(next, KeeperRecord::new(Bytes::from_static(b"successor"), [4; 32]))]),
            AppendKind::Other, None,
        ).await.unwrap().await.unwrap().observe();
        assert_eq!((fresh.packet.end(), fresh.packet.authority), (next, ObservedAuthority::CurrentActive));
        successor.require_settlement(&[fresh.packet]).unwrap();
        assert_eq!(successor.require_settlement(&history), Err(SegmentLogError::Unavailable));
    }

    #[tokio::test]
    async fn trailing_unknown_or_ok_behind_definite_initial_refusal_upgrades_to_unknown_without_filling_hole() {
        // Case 1: Group 0 returns definite refusal while trailing immediate send error is Unknown.
        let fixture = VerifiedFixture::new();
        let mut inflight: FuturesOrdered<std::pin::Pin<Box<dyn Future<Output = Delivery> + Send>>> = FuturesOrdered::new();
        inflight.push_back(Box::pin(std::future::ready(
            Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Full))),
        )));
        let mut landed = Landed::open(Lsn(1));
        let _ = landed.drain(&mut inflight).await;
        assert!(landed.is_definite_initial_refusal());
        landed.record_send_error(WriteError::unknown(UnknownCause::Append), &fixture.stand);
        assert!(fixture.stand.unknown_seen());
        assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Unavailable)));
        assert_eq!(fixture.witnessed.latest(), None);

        // Case 2: Group 0 returns definite refusal while Group 1 returns Ok(verified) — Group 1 is discarded, never folded.
        let fixture = VerifiedFixture::new();
        let ok_group_1 = fixture.verify_observation(Lsn(2), Lsn(2), &[10, 20], logkeeper_contract::ClockBounds::DEFAULT, None);
        let mut inflight: FuturesOrdered<std::pin::Pin<Box<dyn Future<Output = Delivery> + Send>>> = FuturesOrdered::new();
        inflight.push_back(Box::pin(std::future::ready(
            Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Full))),
        )));
        inflight.push_back(Box::pin(std::future::ready(ok_group_1)));
        let mut landed = Landed::open(Lsn(1));
        assert!(landed.drain(&mut inflight).await.is_err());
        assert!(fixture.stand.unknown_seen());
        assert_eq!(landed.observe(), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
        assert_eq!(fixture.witnessed.latest(), None);
    }

    #[tokio::test]
    async fn dropping_segment_pending_or_unobserved_completed_append_marks_stand_unknown_immediately() {
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;

        let world = MemoryLog::world(std::time::Duration::from_millis(100));
        let scope = named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let db = crate::log_address::log_ref(&scope.db(Uuid::from_u128(19)));
        let born = handle.birth(&db, Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer") };
        let database = Uuid::from_u128(db.log.0);
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let seat = Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now));
        let seg_log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
            log,
            writer: Arc::clone(&seat),
            epoch: WriterEpoch(head.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        });
        let base = seat.segment().genesis.base;

        // 1. Dropping an unobserved CompletedAppend carrying a verified prefix marks the stand unknown immediately.
        let Claim::Sent(pending) = seg_log.send(
            SealedRows::raw(vec![(base, KeeperRecord::new(Bytes::from_static(b"c1"), [1; 32]))]),
            AppendKind::Other,
        ).await.unwrap() else { panic!("expected idle seat") };
        let completed = pending.complete().await;
        assert!(!seat.stand().unknown_seen());
        drop(completed);
        assert!(seat.stand().unknown_seen());

        // 2. Dropping a SegmentPending before completion marks the stand unknown immediately.
        let next_base = match seat.recover_append(&seg_log.seat().unwrap().log, seat.segment().id, head.version.0).await {
            Ok(Some(crate::seat::Recovered::Resumed { through })) => Lsn(through.end() + 1),
            recovered => panic!("a held append resumes its segment live, not {recovered:?}"),
        };
        assert!(!seat.stand().unknown_seen());
        let Claim::Sent(pending) = seg_log.send(
            SealedRows::raw(vec![(next_base, KeeperRecord::new(Bytes::from_static(b"c2"), [2; 32]))]),
            AppendKind::Other,
        ).await.unwrap() else { panic!("expected idle seat") };
        drop(pending);
        assert!(seat.stand().unknown_seen());
    }

    #[test]
    fn stricter_clock_policy_before_prepare_plain_strengthens_pending_append_witness() {
        let fixture = VerifiedFixture::new();
        let w0 = fixture
            .verify_observation(Lsn(1), Lsn(1), &[10_000_000, 10_200_000], logkeeper_contract::ClockBounds::DEFAULT, None)
            .unwrap();
        let _ = w0.observe();

        let seg_log = SegmentLog::aligned(Uuid::from_u128(7), logkeeper_contract::Replication::Standard).seated(SeatedLog {
            log: fixture.log.clone(),
            writer: Arc::clone(&fixture.writer),
            epoch: WriterEpoch(1),
            witnessed: Arc::clone(&fixture.witnessed),
        });
        let stricter = logkeeper_contract::ClockBounds::new(2_000_000, 4_000_000, 500).unwrap();
        fixture.log.widen_policy_floor(stricter);

        let plain = seg_log.prepare_plain(Lsn(2), WriterEpoch(1), b"entry", true, false).unwrap();
        assert_eq!(plain.witnessed.len(), 1);
        assert_eq!(plain.witnessed[0].through, Lsn(1));
        assert_eq!(plain.witnessed[0].safe_lower().as_micros(), 6_000_000);
    }

    #[tokio::test]
    async fn folded_witness_through_in_collects_framed_witnesses_and_all_idle_rounds() {
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;
        use rtdb_frame_evidence::frame_header::{ContinuingTime, FrameCoordinates, HeaderInput};

        let world = MemoryLog::world(std::time::Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let scope = named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let db = crate::log_address::log_ref(&scope.db(Uuid::from_u128(9)));
        let born = handle.birth(&db, Birth::empty(db.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer") };
        let database = Uuid::from_u128(db.log.0);
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let epoch = WriterEpoch(head.version.0);
        let seat_writer = Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now));
        let segment_log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(SeatedLog {
                log, writer: seat_writer, epoch, witnessed: Arc::default(),
            });

        // Entry 1 produces an unfolded pending witness at Lsn(1).
        let f1 = segment_log.frame(
            Lsn(1), FrameCoordinates::default(), epoch, b"first", true, false,
            HeaderInput::Continuing { time: ContinuingTime::Untimed, decision: None },
        ).await.unwrap();
        segment_log.append(SealedRows::one(Lsn(1), f1.record)).await.unwrap();

        // Entry 2 folds Lsn(1) into ordinary `framed.witnessed` and leaves Lsn(2) pending.
        let f2 = segment_log.frame(
            Lsn(2), FrameCoordinates::default(), epoch, b"second", true, false,
            HeaderInput::Continuing { time: ContinuingTime::Untimed, decision: None },
        ).await.unwrap();
        segment_log.append(SealedRows::one(Lsn(2), f2.record)).await.unwrap();

        // Entry 3 is an idle Beacon carrying BOTH earlier pending witness Lsn(2) and fresh round Lsn(3) in `header.idle_rounds()`.
        world.lock().unwrap().set_time(110_000_000);
        let sample = segment_log.sample_idle_time().await.unwrap();
        let beacon = segment_log.frame_idle_beacon(
            Lsn(3), FrameCoordinates::default(), epoch, b"beacon", sample,
        ).await.unwrap();
        segment_log.append(SealedRows::one(Lsn(3), beacon.record)).await.unwrap();

        assert_eq!(
            segment_log.folded_witness_through_in(Lsn(2)..=Lsn(2)).await.unwrap(),
            std::collections::BTreeSet::from([Lsn(1)]),
        );
        assert_eq!(
            segment_log.folded_witness_through_in(Lsn(3)..=Lsn(3)).await.unwrap(),
            std::collections::BTreeSet::from([Lsn(2), Lsn(3)]),
        );
        assert_eq!(
            segment_log.folded_witness_through_in(Lsn(1)..=Lsn(3)).await.unwrap(),
            std::collections::BTreeSet::from([Lsn(1), Lsn(2), Lsn(3)]),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_caught_up_tail_poll_holds_until_its_deadline_without_spinning() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (found, _) = tokio::sync::watch::channel(0u64);
        let reads = AtomicUsize::new(0);
        let clock = rtdb_effects::system::monotonic();
        let start = clock.now();
        let until = start + std::time::Duration::from_secs(1);
        poll_committed(clock.as_ref(), &found, Lsn(4), until, || {
            reads.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok(Lsn(4)))
        }).await.unwrap();
        assert!(clock.now() >= until);
        let reads = reads.load(Ordering::Relaxed);
        assert!((2..=10).contains(&reads), "a caught-up poll backs off between reads: {reads}");
        assert_eq!(*found.borrow(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tail_poll_returns_once_a_record_follows_the_applied_position() {
        let (found, _) = tokio::sync::watch::channel(0u64);
        let mut committed = [Lsn(4), Lsn(4), Lsn(6)].into_iter();
        let clock = rtdb_effects::system::monotonic();
        let until = clock.now() + std::time::Duration::from_secs(60);
        poll_committed(clock.as_ref(), &found, Lsn(4), until, || std::future::ready(Ok(committed.next().unwrap()))).await.unwrap();
        assert!(clock.now() < until);
        assert_eq!(*found.borrow(), 6);
        assert!(committed.next().is_none());
    }

    #[test]
    fn record_scan_unchanged_tail_requires_the_same_head_floor_and_position() {
        let frame = Bytes::from_static(b"frame");
        let page = Page { floor: Lsn(2), head: Lsn(3), active: true, records: vec![(Lsn(3), frame.clone())], ends: Vec::new(), tail: None };
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(2)), Some(frame));
        assert_eq!(page.clone().unchanged_tail(Lsn(2), Lsn(2)), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(1)), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(4), Lsn(2)), None, "lower commit evidence certifies nothing and faults nothing");
        for floor in [Lsn(0), Lsn(4)] {
            let impossible = Page { floor, ..page.clone() };
            assert_eq!(impossible.unchanged_tail(Lsn(3), floor), None);
        }
        let newer = Page { head: Lsn(4), ..page.clone() };
        assert_eq!(newer.unchanged_tail(Lsn(3), Lsn(2)), None);
        let mut duplicate = page.clone();
        duplicate.records.extend(page.records.clone());
        assert_eq!(duplicate.unchanged_tail(Lsn(3), Lsn(2)), None);
        let wrong_position = Page { records: vec![(Lsn(2), Bytes::new())], ..page };
        assert_eq!(wrong_position.unchanged_tail(Lsn(3), Lsn(2)), None);
        let last = Lsn(u64::MAX);
        let tip = Page { floor: last, head: last, active: true, records: vec![(last, Bytes::from_static(b"tip"))], ends: Vec::new(), tail: None };
        assert_eq!(tip.unchanged_tail(last, last), Some(Bytes::from_static(b"tip")));
    }

    #[test]
    fn a_regressed_log_is_one_fault() {
        let shortened = log_head_regressed(Lsn(41), Lsn(50));
        assert_eq!(shortened.code.name, "rtdb/log-regressed");
        assert!(shortened.message.unwrap().contains("ends at 41"));
        let rewritten = log_record_regressed(Lsn(50));
        assert_eq!(rewritten.code.name, "rtdb/log-regressed");
        assert!(rewritten.message.unwrap().contains("position 50"));
    }

    #[test]
    fn raw_and_compressed_payloads_decode_to_the_same_positioned_entry() {
        let record = vec![42; APPEND_BYTES];
        let raw = encode_entry(false, 7, &[], &record, None).unwrap();
        let compressed = PreparedPlain::new(WriterEpoch(7), &record, Vec::new(), false).unwrap();
        assert_eq!(&raw[..4], b"RTE\x05");
        assert_eq!(&compressed.bytes()[..4], b"RTZ\x05");
        assert!(compressed.bytes().len() < raw.len());
        let decoded = unframe_payload(compressed.bytes()).unwrap();
        assert_eq!(decoded, unframe_payload(&raw).unwrap());
        assert_eq!(decoded.record, record);
        assert!(unframe_payload(&compressed.bytes()[..compressed.bytes().len() - 1]).is_err());
    }

    #[test]
    fn raw_record_bytes_never_select_a_codec() {
        let mut marker = b"RTDBZ\x01".to_vec();
        marker.extend_from_slice(&7u32.to_be_bytes());
        marker.extend_from_slice(&zstd::bulk::compress(b"payload", 1).unwrap());
        for record in [b"".as_slice(), b"RTDBZ\x01", b"RTZ\x05", b"RTE\x05", &marker] {
            let frame = PreparedPlain::new(WriterEpoch(7), record, Vec::new(), false).unwrap();
            assert_eq!(frame.bytes().len(), 17 + record.len());
            assert_eq!(&frame.bytes()[..4], b"RTE\x05");
            assert_eq!(unframe_payload(frame.bytes()).unwrap().record, record);
        }
        let tied = encode_entry(false, 7, &[], b"body", Some(b"")).unwrap();
        assert_eq!(unframe_payload(&tied).unwrap().record, b"body");
    }

    #[test]
    fn a_record_is_refused_by_its_stored_size_and_every_admitted_one_fits_an_append() {
        use sha2::{Digest as _, Sha256};
        // Hash output does not compress.
        let mut noise = Vec::new();
        while noise.len() < APPEND_BYTES + 1 {
            noise.extend_from_slice(&<[u8; 32]>::from(Sha256::digest((noise.len() as u64).to_be_bytes())));
        }
        let too_large = |record: &[u8]| require_record_fits(record).unwrap_err().code == crate::errors::RECORD_TOO_LARGE;
        assert!(too_large(&noise));
        assert!(too_large(&noise[..RECORD_ROOM + 1]));
        assert!(too_large(&vec![0; MAX_DECODED_RECORD_BYTES + 1]), "the decoded bound holds for a record that compresses");
        for record in [&noise[..RECORD_ROOM], vec![42; 2 * APPEND_BYTES].as_slice()] {
            require_record_fits(record).unwrap();
            let stored = PreparedPlain::new(WriterEpoch(7), record, Vec::new(), false).unwrap().bytes().len();
            assert!(stored + 32 * 1024 <= APPEND_BYTES);
        }

        // Bytes that go with the record leave it less room, of either kind.
        let excess = |record: &[u8], beside| record_excess(record, beside).unwrap().map(|excess| (excess.bytes > excess.room, excess.room));
        assert_eq!(excess(&noise[..RECORD_ROOM], 0), None);
        assert_eq!(excess(&noise[..RECORD_ROOM], 1024), Some((true, RECORD_ROOM - 1024)));
        assert_eq!(excess(&vec![0; MAX_DECODED_RECORD_BYTES], 0), None);
        assert_eq!(excess(&vec![0; MAX_DECODED_RECORD_BYTES], 1024), Some((true, MAX_DECODED_RECORD_BYTES - 1024)));
    }

    #[test]
    fn a_record_whose_parts_pass_the_decoded_bound_is_refused_as_the_whole_is() {
        let mut room = RecordRoom::whole();
        room.take(MAX_DECODED_RECORD_BYTES - 1).unwrap();
        room.take(1).unwrap();
        assert_eq!(room.take(1).unwrap_err().code, crate::errors::RECORD_TOO_LARGE);
    }

    #[test]
    fn compressed_log_record_requires_a_bounded_exact_expanded_length() {
        let record = vec![42; APPEND_BYTES];
        let mut frame = PreparedPlain::new(WriterEpoch(7), &record, Vec::new(), false).unwrap().bytes;
        assert_eq!(unframe_payload(&frame).unwrap().record, record);
        for size in [0, MAX_DECODED_RECORD_BYTES + 1, record.len() + 1] {
            frame[17..21].copy_from_slice(&(size as u32).to_be_bytes());
            assert_eq!(unframe_payload(&frame).unwrap_err().code.name, "rtdb/log-record-compression");
        }
        assert_eq!(unframe_payload(&frame[..20]).unwrap_err().code.name, "rtdb/log-record-compression");
    }

    #[test]
    fn entry_and_opened_frame_refuse_other_formats() {
        let mut bytes = encode_entry(false, 7, &[], b"record", None).unwrap();
        assert_eq!(unframe(&bytes).unwrap_err().code.name, "rtdb.log/record-opening");
        for tag in [3, 4, 6] {
            bytes[3] = tag;
            assert_eq!(unframe_payload(&bytes).unwrap_err().code, crate::errors::LOG_ENTRY);
        }
    }

    #[test]
    fn an_entry_carries_its_masking_bit_and_refuses_every_other_value() {
        let record = vec![42; APPEND_BYTES];
        for masking in [false, true] {
            let raw = encode_entry(masking, 7, &[], b"record", None).unwrap();
            let packed = PreparedPlain::new(WriterEpoch(7), &record, Vec::new(), masking).unwrap().bytes;
            assert_eq!(&packed[..4], b"RTZ\x05");
            for mut bytes in [raw, packed] {
                assert_eq!(bytes[4], u8::from(masking));
                assert_eq!(unframe_payload(&bytes).unwrap().masking, masking);
                for other in [2, 0xff] {
                    bytes[4] = other;
                    assert_eq!(unframe_payload(&bytes).unwrap_err().code, crate::errors::LOG_ENTRY);
                }
            }
        }
    }

    #[test]
    fn a_head_agrees_with_a_mirror_only_where_both_end() {
        let head = QuorumHead { head: Lsn(5) };
        assert!(head.agrees_through(Lsn(5)).unwrap());
        assert!(!head.agrees_through(Lsn(4)).unwrap(), "position 5 may hold an erase");
        assert_eq!(head.agrees_through(Lsn(6)).unwrap_err().code, crate::errors::LOG_REGRESSED);
    }

    #[test]
    fn an_entry_carries_its_writer_epoch_ahead_of_the_record() {
        let encoded = encode_entry(false, 7, &[], b"record", None).unwrap();
        assert_eq!(unframe_payload(&encoded).unwrap(), Framed {
            epoch: WriterEpoch(7), masking: false, witnessed: Vec::new(), record: b"record".to_vec(),
        });
        assert!(unframe_payload(&encoded[..7]).is_err());
    }

    #[test]
    fn an_entry_folds_intervals_without_writing_stamps_or_merging_append_groups() {
        use crate::signed_time::test_stamps;
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let witnessed = vec![
            crate::FoldedWitness::from_stamps_with_bounds(Lsn(3), &test_stamps(Lsn(3), 10_000_700, 10_001_000), 1, bounds),
            crate::FoldedWitness::from_stamps_with_bounds(Lsn(5), &test_stamps(Lsn(5), 10_001_100, 10_001_550), 1, bounds),
        ];
        assert_eq!(witnessed[0].safe_lower().as_micros(), 8_500_700);
        assert_eq!(witnessed[1].safe_lower().as_micros(), 8_501_100);
        let encoded = encode_entry(false, 7, &witnessed, b"record", None).unwrap();
        assert_eq!(encoded.len() - b"record".len(), 17 + 2 * 24);
        assert_eq!(encode_entry(false, 7, &witnessed[..1], b"", None).unwrap().len(), 41);
        let record = vec![42; APPEND_BYTES];
        let packed = PreparedPlain::new(WriterEpoch(7), &record, witnessed.clone(), false).unwrap();
        assert_eq!(&packed.bytes()[..4], b"RTZ\x05");
        assert_eq!(&packed.bytes()[4..65], &encoded[4..65]);
        assert_eq!(&packed.bytes()[65..69], &(record.len() as u32).to_be_bytes());
        assert_eq!(unframe_payload(packed.bytes()).unwrap(), Framed {
            epoch: WriterEpoch(7), masking: false, witnessed: witnessed.clone(), record,
        });
        assert_eq!(unframe_payload(&encoded).unwrap(), Framed {
            epoch: WriterEpoch(7), masking: false, witnessed, record: b"record".to_vec(),
        });
        assert!(unframe_payload(&encoded[..20]).is_err());
        let mut malformed = encoded;
        malformed[25..33].copy_from_slice(&20_000_000i64.to_be_bytes());
        assert!(unframe_payload(&malformed).is_err());
        malformed[3] = 2;
        assert!(unframe_payload(&malformed).is_err());
    }

    #[test]
    fn a_beacon_keeps_each_signed_round_and_certificate_once() {
        use logkeeper_contract::{
            FeedKey, KeeperId, LOG_FORMAT, LogId, LogRef, Member, NodeId, PositionState,
            SegmentHeader, SignedPosition, Zone, EvidenceVerifier as _,
        };
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, HeaderCommitment, IdleRound};
        use rtdb_value::timestamp::Timestamp;

        let identities = Arc::new(logkeeper_testkit::TestIdentities::new());
        let named = named("cell", "pool");
        let log_ref = LogRef { cluster: cluster(&named.cell), owner: group_id(&named.pool), log: LogId(1) };
        let genesis = SegmentHeader {
            writer_binding: [5; 32],
            format: LOG_FORMAT, admission: 0, quiet_ms: 0, feed_key: FeedKey::for_log(log_ref.log), log_ref,
            writer: [1; 32], writer_node: NodeId(1), segment_key: [2; 32], base: Lsn(3),
            predecessor_digest: [3; 32], nonce: 1, last_allowed: Lsn(100),
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
        };
        let signers: Vec<_> = genesis.members[..2].iter().map(|member| identities.issue(member.keeper, member.zone.clone())).collect();
        let round = |segment: &SegmentHeader, through, accepted, nonce: Option<[u8; 32]>, lo| {
            let stamps = signers.iter().zip([lo, lo + 300]).map(|(signer, time)| {
                SignedPosition::sign(
                    signer,
                    logkeeper_contract::StoreIncarnation::volatile_for(signer),
                    segment.id(),
                    PositionState::Open,
                    accepted,
                    [7; 32],
                    time,
                    logkeeper_contract::ClockBounds::DEFAULT,
                    nonce.unwrap_or([0; 32]),
                )
                .unwrap()
            }).collect();
            IdleRound { through, stamps: Stamps { segment: segment.id(), nonce, stamps } }
        };
        let at = Lsn(9);
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let raw_lo = 10_001_000_i64;
        let widened_lo = raw_lo - i64::try_from(bounds.max_ahead_us).unwrap();
        let fresh = round(&genesis, at, Lsn(8), Some([8; 32]), raw_lo);
        let header = |idle_rounds, commitment| FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(), idle_rounds, time: ContinuingTime::Idle(Timestamp(widened_lo)),
            coordinates: FrameCoordinates::default(), digest: [9; 32], commitment,
        });
        let singleton = header(vec![fresh.clone()], None);
        let singleton_bytes = singleton.encode().unwrap();
        let mut prefix = vec![10, 0x41];
        prefix.extend(genesis.id().0.to_be_bytes());
        prefix.extend([9; 32]);
        prefix.push(1);
        prefix.extend(widened_lo.to_be_bytes());
        prefix.extend(logkeeper_contract::ClockBounds::EXACT.to_be_bytes());
        prefix.extend(0_u32.to_be_bytes());
        assert!(singleton_bytes.starts_with(&prefix));
        assert_eq!(singleton_bytes.len(), 638);
        assert_eq!(FrameHeader::decode(&singleton_bytes).unwrap(), singleton);

        let append = round(&genesis, Lsn(8), Lsn(8), None, raw_lo - 300);
        let same_segment = header(vec![append, fresh.clone()], None);
        let encoded = same_segment.encode().unwrap();
        assert_eq!(encoded.len(), 995);
        let opening = rtdb_frame_evidence::frame_header::FrameOpening { header: same_segment.clone(), record_leaf: [0; 32] };
        let ciphertext = b"sealed bytes";
        let stored = commitment::StoredFrame { opening, ciphertext }.encode().unwrap();
        assert_eq!(stored.len() - ciphertext.len(), 1_043);
        assert_eq!(FrameHeader::decode(&encoded).unwrap(), same_segment);
        assert_eq!(same_segment.checked_idle_witness(&genesis, at, identities.as_ref()), Some(Timestamp(widened_lo)));
        assert_eq!(
            same_segment.checked_idle_witness_bound(&genesis, at, identities.as_ref()).ok(),
            logkeeper_contract::SafeLowerBound::from_widened(widened_lo, bounds),
        );
        for stamp in &fresh.stamps.stamps {
            let cert = &stamp.signature.chain()[0];
            assert_eq!(encoded.windows(cert.len()).filter(|bytes| *bytes == cert.as_slice()).count(), 1);
        }

        let prior = SegmentHeader { base: Lsn(1), nonce: 2, ..genesis.clone() };
        let old_round = round(&prior, Lsn(2), Lsn(2), None, raw_lo - 500);
        let tail = HeaderCommitment::idle_tail([(prior.id(), prior.clone())].into_iter().collect());
        let rolled = header(vec![old_round.clone(), fresh.clone()], tail.clone());
        let rolled_bytes = rolled.encode().unwrap();
        assert_eq!(rolled_bytes.len(), 1_296);
        assert_eq!(rolled_bytes.len(), encoded.len() + 4 + prior.bytes().len());
        let decoded = FrameHeader::decode(&rolled_bytes).unwrap();
        assert_eq!(decoded, rolled);
        assert_eq!(decoded.checked_idle_witness(&genesis, at, identities.as_ref()), Some(Timestamp(widened_lo)));

        // An un-widened raw timestamp fails checked_idle_witness under signed DEFAULT bounds.
        let FrameHeader::Continuing(mut raw_unwidened) = singleton.clone() else { unreachable!() };
        raw_unwidened.time = ContinuingTime::Idle(Timestamp(raw_lo));
        assert_eq!(FrameHeader::Continuing(raw_unwidened).checked_idle_witness(&genesis, at, identities.as_ref()), None);

        let mut corrupt = fresh.clone();
        corrupt.stamps.stamps[0].chain[0] ^= 1;
        assert_eq!(header(vec![old_round, corrupt], tail).checked_idle_witness(&genesis, at, identities.as_ref()), None);
        let FrameHeader::Continuing(mut high) = singleton else { unreachable!() };
        high.time = ContinuingTime::Idle(Timestamp(widened_lo + 300));
        assert_eq!(FrameHeader::Continuing(high).checked_idle_witness(&genesis, at, identities.as_ref()), None);
        let already_accepted = round(&genesis, at, at, Some([8; 32]), raw_lo);
        assert_eq!(header(vec![already_accepted], None).checked_idle_witness(&genesis, at, identities.as_ref()), None);

        // The CA of these rounds retires: a stored Beacon still opens, and no new one is sealed over them.
        let retired = logkeeper_testkit::RotatedCa::at(&identities, 20_000, Some(11_000));
        assert_eq!(decoded.checked_idle_witness(&genesis, at, &retired), Some(Timestamp(widened_lo)));
        assert_eq!(decoded.sealed_idle_witness(&genesis, at, retired.now()), None);
        assert!(decoded.sealed_idle_witness(&genesis, at, identities.now()).is_some());
        let unlisted = logkeeper_testkit::RotatedCa::at(&identities, 20_000, None);
        assert_eq!(decoded.checked_idle_witness(&genesis, at, &unlisted), None);

        let plain = encode_entry(false, 7, &[], b"record", None).unwrap();
        assert_eq!(plain.len() - b"record".len(), 17);
        let folded = unframe_frame_payload(&plain, &decoded).unwrap().witnessed;
        assert_eq!(folded.iter().map(|witness| witness.safe_lower().as_micros()).collect::<Vec<_>>(), vec![widened_lo]);
        assert_eq!(folded[0].durable_fact().widened_under(), bounds);
        assert!(encode_entry(false, 7, &folded, b"record", None).is_err(), "the entry format cannot say that an upper bound is unknown");
        let bounded = [crate::FoldedWitness::from_persisted(folded[0].through, widened_lo, widened_lo).unwrap()];
        let duplicate = encode_entry(false, 7, &bounded, b"record", None).unwrap();
        assert!(unframe_frame_payload(&duplicate, &decoded).is_err());
    }

    #[test]
    fn derive_idle_witness_handles_mixed_inverse_rollover_and_tampering() {
        use logkeeper_contract::{
            ClockBounds, FeedKey, KeeperId, LOG_FORMAT, LogId, LogRef, Member, NodeId, PositionState,
            SegmentHeader, SignedPosition, Zone,
        };
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, HeaderCommitment, IdleRound, RoundJudge, derive_idle_witness};
        use rtdb_value::timestamp::Timestamp;

        let identities = logkeeper_testkit::TestIdentities::new();
        let named = named("cell", "pool");
        let log_ref = LogRef { cluster: cluster(&named.cell), owner: group_id(&named.pool), log: LogId(4) };
        let genesis = SegmentHeader {
            writer_binding: [5; 32],
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            feed_key: FeedKey::for_log(log_ref.log),
            log_ref,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: [2; 32],
            base: Lsn(5),
            predecessor_digest: [3; 32],
            nonce: 1,
            last_allowed: Lsn(100),
            members: (1..=3)
                .map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) })
                .collect(),
        };
        let signers: Vec<_> = genesis
            .members
            .iter()
            .map(|member| identities.issue(member.keeper, member.zone.clone()))
            .collect();
        let make_round = |segment: &SegmentHeader,
                          through: Lsn,
                          accepted: Lsn,
                          nonce: Option<[u8; 32]>,
                          readings: &[(usize, i64, ClockBounds)]| {
            let stamps = readings
                .iter()
                .map(|&(idx, at_us, bounds)| {
                    SignedPosition::sign(
                        &signers[idx],
                        logkeeper_contract::StoreIncarnation::volatile_for(&signers[idx]),
                        segment.id(),
                        PositionState::Open,
                        accepted,
                        [7; 32],
                        at_us,
                        bounds,
                        nonce.unwrap_or([0; 32]),
                    )
                    .unwrap()
                })
                .collect();
            IdleRound { through, stamps: Stamps { segment: segment.id(), nonce, stamps } }
        };

        let at = Lsn(12);
        let b_1_5s = ClockBounds::DEFAULT;
        let b_3s = ClockBounds::new(500_000, 3_000_000, 500).unwrap();
        let b_4s = ClockBounds::new(500_000, 4_000_000, 1_000).unwrap();
        let b_6s = ClockBounds::new(500_000, 6_000_000, 1_500).unwrap();

        // 1. Inverse bounds: keepers sign 3s while header floor is 500ms (< 3s):
        //    derive_idle_witness MUST NOT shrink below signed 3s; round-trip encode/decode preserves floor.
        let b_500ms = ClockBounds::new(500_000, 500_000, 500).unwrap();
        let raw = 50_000_000_i64;
        let fresh_3s = make_round(&genesis, at, Lsn(11), Some([9; 32]), &[(0, raw, b_3s), (1, raw + 100, b_3s)]);
        let derived_3s =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&fresh_3s), at, RoundJudge::Kept(&identities), b_500ms).unwrap();
        assert_eq!(derived_3s.as_micros(), raw - 3_000_000);
        assert_eq!(derived_3s.clock_bounds(), b_3s);
        let hdr_3s = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: vec![fresh_3s.clone()],
            time: ContinuingTime::Idle(Timestamp(derived_3s.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [4; 32],
            commitment: HeaderCommitment::idle(b_500ms, Default::default()),
        });
        assert_eq!(FrameHeader::decode(&hdr_3s.encode().unwrap()).unwrap(), hdr_3s);
        assert_eq!(hdr_3s.checked_idle_witness_bound(&genesis, at, &identities), Ok(derived_3s));
        let plain = encode_entry(false, 1, &[], b"beacon", None).unwrap();
        let folded = unframe_frame_payload(&plain, &hdr_3s).unwrap().witnessed;
        assert_eq!(folded[0].safe_lower().as_micros(), raw - 3_000_000);
        assert_eq!(folded[0].durable_fact().widened_under(), b_3s);

        // 1b. Configured 3s floor vs signed 1.5s: floor widens conservatively and round-trips cleanly.
        let fresh_1_5s = make_round(&genesis, at, Lsn(11), Some([12; 32]), &[(0, raw, b_1_5s), (1, raw + 100, b_1_5s)]);
        let derived_floor_3s =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&fresh_1_5s), at, RoundJudge::Kept(&identities), b_3s).unwrap();
        assert_eq!(derived_floor_3s.as_micros(), raw - 3_000_000);
        assert_eq!(derived_floor_3s.clock_bounds(), b_3s);
        let hdr_floor_3s = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: vec![fresh_1_5s.clone()],
            time: ContinuingTime::Idle(Timestamp(derived_floor_3s.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [5; 32],
            commitment: HeaderCommitment::idle(b_3s, Default::default()),
        });
        let decoded_floor_3s = FrameHeader::decode(&hdr_floor_3s.encode().unwrap()).unwrap();
        assert_eq!(decoded_floor_3s, hdr_floor_3s);
        assert_eq!(decoded_floor_3s.idle_floor(), Some(b_3s));
        assert_eq!(decoded_floor_3s.checked_idle_witness_bound(&genesis, at, &identities), Ok(derived_floor_3s));
        let folded_floor_3s = unframe_frame_payload(&plain, &decoded_floor_3s).unwrap().witnessed;
        assert_eq!(folded_floor_3s[0].safe_lower().as_micros(), raw - 3_000_000);
        assert_eq!(folded_floor_3s[0].durable_fact().widened_under(), b_3s);

        // 2. Strict equality tampering: +/- 1 us, tampered signed ClockBounds, shrinking below signed,
        //    or mutating header floor without matching time MUST fail.
        for delta in [-1_i64, 1_i64, 1_500_000_i64, 2_500_000_i64] {
            let FrameHeader::Continuing(mut bad) = hdr_3s.clone() else { unreachable!() };
            bad.time = ContinuingTime::Idle(Timestamp(derived_3s.as_micros() + delta));
            assert_eq!(FrameHeader::Continuing(bad).checked_idle_witness(&genesis, at, &identities), None);
        }
        let FrameHeader::Continuing(mut mutated_floor) = hdr_floor_3s else { unreachable!() };
        mutated_floor.commitment = HeaderCommitment::idle(b_1_5s, Default::default());
        assert_eq!(FrameHeader::Continuing(mutated_floor).checked_idle_witness(&genesis, at, &identities), None);
        let mut tampered_bounds = fresh_3s.clone();
        tampered_bounds.stamps.stamps[0].clock_bounds = b_1_5s;
        assert_eq!(
            derive_idle_witness(&genesis, None, std::slice::from_ref(&tampered_bounds), at, RoundJudge::Kept(&identities), ClockBounds::EXACT),
            None,
        );

        // 3. Mixed keeper bounds across a 3-keeper quorum (f = 1):
        //    k0: (raw + 1.5s, 1.5s) -> raw; k1: (raw + 3s, 4s) -> raw - 1s; k2 (faulty): (raw + 50s, 1.5s) -> raw + 48.5s.
        //    sorted_lo = [raw - 1s, raw, raw + 48.5s]; index n - 1 - f = 1 -> raw, union = b_4s.
        let mixed_fresh = make_round(
            &genesis,
            at,
            Lsn(11),
            Some([10; 32]),
            &[(0, raw + 1_500_000, b_1_5s), (1, raw + 3_000_000, b_4s), (2, raw + 50_000_000, b_1_5s)],
        );
        let derived_mixed =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&mixed_fresh), at, RoundJudge::Kept(&identities), ClockBounds::EXACT).unwrap();
        assert_eq!(derived_mixed.as_micros(), raw);
        assert_eq!(derived_mixed.clock_bounds(), b_4s);

        // 4. Rolled-over predecessor tail with wider signed bounds (6s) and higher widened lower bound
        //    than the fresh round: derive_idle_witness takes max lower and unions 6s provenance.
        let prior = SegmentHeader { base: Lsn(1), nonce: 2, ..genesis.clone() };
        let prior_raw = raw + 8_000_000;
        let prior_append = make_round(
            &prior,
            Lsn(4),
            Lsn(4),
            None,
            &[(0, prior_raw, b_6s), (1, prior_raw + 500, b_6s)],
        );
        let fresh_lower = make_round(
            &genesis,
            at,
            Lsn(11),
            Some([11; 32]),
            &[(0, raw + 1_500_000, b_1_5s), (1, raw + 1_500_500, b_1_5s)],
        );
        let tail_map: std::collections::BTreeMap<_, _> = [(prior.id(), prior.clone())].into_iter().collect();
        let rolled_rounds = vec![prior_append.clone(), fresh_lower.clone()];
        let derived_rolled =
            derive_idle_witness(&genesis, Some(&tail_map), &rolled_rounds, at, RoundJudge::Kept(&identities), b_3s).unwrap();
        assert_eq!(derived_rolled.as_micros(), prior_raw - 6_000_000);
        assert_eq!(derived_rolled.clock_bounds(), b_6s);
        let rolled_hdr = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: rolled_rounds,
            time: ContinuingTime::Idle(Timestamp(derived_rolled.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [6; 32],
            commitment: HeaderCommitment::idle(b_3s, tail_map.clone()),
        });
        assert_eq!(FrameHeader::decode(&rolled_hdr.encode().unwrap()).unwrap(), rolled_hdr);
        assert_eq!(rolled_hdr.checked_idle_witness_bound(&genesis, at, &identities), Ok(derived_rolled));
        let folded_rolled = unframe_frame_payload(&plain, &rolled_hdr).unwrap().witnessed;
        assert_eq!(folded_rolled[0].safe_lower().as_micros(), prior_raw - 6_000_000);
        assert_eq!(folded_rolled[0].durable_fact().widened_under(), b_6s);

        // 5. Extra unused tail entry, non-monotonic append rounds, and invalid floor MUST be rejected.
        let extra = SegmentHeader { base: Lsn(2), nonce: 3, ..genesis.clone() };
        let mut bloated_tail = tail_map;
        bloated_tail.insert(extra.id(), extra);
        assert_eq!(
            derive_idle_witness(
                &genesis,
                Some(&bloated_tail),
                &[prior_append.clone(), fresh_lower.clone()],
                at,
                RoundJudge::Kept(&identities),
                ClockBounds::EXACT,
            ),
            None,
        );
        assert_eq!(
            derive_idle_witness(
                &genesis,
                Some(&[(prior.id(), prior)].into_iter().collect()),
                &[prior_append.clone(), prior_append, fresh_lower.clone()],
                at,
                RoundJudge::Kept(&identities),
                ClockBounds::EXACT,
            ),
            None,
        );
        assert_eq!(
            derive_idle_witness(
                &genesis,
                None,
                &[fresh_lower],
                at,
                RoundJudge::Kept(&identities),
                ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 1_000_000 },
            ),
            None,
        );
    }

    #[derive(Default)]
    struct PassthroughProtection {
        splits: std::sync::Mutex<Vec<(Lsn, rtdb_frame_evidence::frame_header::SplitHistory)>>,
    }

    #[async_trait::async_trait]
    impl commitment::RecordProtection for PassthroughProtection {
        async fn seal(
            &self,
            _: Lsn,
            _: rtdb_frame_evidence::frame_header::FrameAddress,
            header: commitment::SealHeader<'_>,
            plain: &[u8],
        ) -> Result<(
            rtdb_frame_evidence::frame_header::FrameOpening,
            Bytes,
            Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
        )> {
            let commitment::SealHeader::Continuing(encode) = header else {
                panic!("PassthroughProtection only seals continuing frames");
            };
            let header = encode([0; 32])?;
            Ok((
                rtdb_frame_evidence::frame_header::FrameOpening { header, record_leaf: [0; 32] },
                Bytes::copy_from_slice(plain),
                None,
            ))
        }

        async fn open(
            &self,
            _: Lsn,
            _: &rtdb_frame_evidence::frame_header::FrameOpening,
            _: &[u8; 32],
            sealed: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
            _: commitment::OpeningPurpose,
        ) -> Result<Option<Bytes>> {
            Ok(Some(Bytes::copy_from_slice(sealed)))
        }

        async fn open_restore_opening(
            &self,
            _: Lsn,
            _: &rtdb_frame_evidence::frame_header::FrameOpening,
            _: &[u8; 32],
            _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
            Ok(None)
        }

        async fn puncture(
            &self,
            _: crate::ReleasedRecord,
            _: &rtdb_frame_evidence::frame_header::FrameOpening,
            _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<()> {
            Ok(())
        }

        async fn fault(&self, _: &SegmentRef, _: Lsn, _: BatchSeal) {}

        async fn split_history(&self, at: Lsn, found: &rtdb_frame_evidence::frame_header::SplitHistory) {
            self.splits.lock().unwrap().push((at, found.clone()));
        }
    }

    /// The writer that met the votes stays, and the refusal is neither an unreadable record nor an outage.
    #[tokio::test]
    async fn a_beacon_with_two_histories_is_refused_with_both_votes_and_keeps_the_writer() {
        use logkeeper_contract::{ClockBounds, Next, NodeId, PositionState, Sealed, SignedPosition, root_digest};
        use logkeeper_testkit::{FaultLog, MemoryLog};
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameOpening, IdleRound};

        let db = Uuid::from_u128(905);
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let identities = world.lock().unwrap().identities();
        world.lock().unwrap().set_time(100_000_000);
        let scope = named("test", "pool");
        let inner = MemoryLog::handle(&world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool));
        let db_log = crate::PoolLog::over(
            rtdb_effects::system::monotonic(), Arc::new(FaultLog::new(inner)), world.lock().unwrap().segment_keys(),
            identities.clone(), crate::CellLimits::TEST_DEFAULT, scope,
        ).database(db);
        let cold = db_log.heads().birth(&db_log.db, logkeeper_contract::Birth::empty(db_log.log_ref().log, root_digest(b"root0")))
            .await.unwrap();
        let Sealed::Hot { head, writer } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let segment = head.value.segment().unwrap();
        let protection = Arc::new(PassthroughProtection::default());
        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(protection.clone())
            .seated(SeatedLog {
                log: db_log, writer: Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now)),
                epoch: WriterEpoch(head.version.0), witnessed: Arc::new(crate::WitnessedTime::new()),
            });

        let genesis = segment.genesis.header();
        let votes = |accepted: Lsn, chains: [[u8; 32]; 2], nonce: [u8; 32]| genesis.members.iter().zip(chains).map(|(member, chain)| {
            let signer = identities.issue(member.keeper, member.zone.clone());
            SignedPosition::sign(&signer, member.store, segment.id, PositionState::Open, accepted, chain, 100_000_000, ClockBounds::DEFAULT, nonce)
                .unwrap()
        }).collect::<Vec<_>>();
        let round = |through, nonce, stamps| IdleRound { through, stamps: Stamps { segment: segment.id, nonce, stamps } };
        let at = Lsn(9);
        let fresh = round(at, Some([8; 32]), votes(Lsn(8), [[7; 32]; 2], [8; 32]));
        let time = rtdb_value::timestamp::Timestamp(100_000_000 - i64::try_from(ClockBounds::DEFAULT.max_ahead_us).unwrap());
        let opened = |append: IdleRound| {
            let opening = FrameOpening {
                header: FrameHeader::Continuing(ContinuingHeader {
                    segment: segment.id, idle_rounds: vec![append, fresh.clone()], time: ContinuingTime::Idle(time),
                    coordinates: FrameCoordinates::default(), digest: [9; 32], commitment: None,
                }),
                record_leaf: [0; 32],
            };
            let commit = opening.commitment().unwrap();
            let signer = logkeeper_contract::Signer::from_seed(&[1; 32]);
            let chain = logkeeper_contract::chain_base(segment.id);
            let root = logkeeper_contract::plain_root(at, [commit].into_iter()).unwrap();
            let seal = BatchSeal::sign_batch(&signer, segment.id, at, Lsn(8), chain, chain, root, at);
            let batch = logkeeper_contract::PlainBatch::new(seal, vec![commit]).unwrap();
            let bytes = commitment::StoredFrame { opening: opening.clone(), ciphertext: b"sealed" }.encode().unwrap();
            (opening, KeeperRecord::new(bytes, commit), batch)
        };
        // The fresh round signs another chain than this one, at a later position: a longer history.
        let whole = round(Lsn(5), None, votes(Lsn(5), [[6; 32]; 2], [0; 32]));
        let split = round(Lsn(5), None, votes(Lsn(5), [[7; 32], [6; 32]], [0; 32]));
        let mut unsigned = split.clone();
        unsigned.stamps.stamps[1].chain = [5; 32];
        // Each round is on one history, and the two name one position.
        let across = round(Lsn(5), None, votes(Lsn(8), [[6; 32]; 2], [0; 32]));
        let mut minority = across.clone();
        minority.stamps.stamps.truncate(1);
        let mut repeated = minority.clone();
        repeated.stamps.stamps.push(minority.stamps.stamps[0].clone());
        let in_one = [split.stamps.stamps[0].clone(), split.stamps.stamps[1].clone()];
        let in_two = [across.stamps.stamps[0].clone(), fresh.stamps.stamps[0].clone()];

        for (append, expected) in [
            (whole, Ok(())), (split, Err(Some(in_one))), (unsigned, Err(None)), (minority, Err(None)),
            (repeated, Err(None)), (across, Err(Some(in_two))),
        ] {
            let (opening, record, batch) = opened(append);
            let frame = commitment::StoredFrame { opening, ciphertext: b"sealed" };
            let answer = log.open_verified(
                at, &record, &segment, &batch, &frame, protection.as_ref(), commitment::OpeningPurpose::Read,
            ).await;
            match expected {
                Ok(()) => assert!(answer.is_ok(), "{answer:?}"),
                // Votes that no keeper signed prove nothing about a keeper.
                Err(None) => assert_eq!(answer, Err(SegmentLogError::Corrupted)),
                Err(Some([one, other])) => {
                    let Err(SegmentLogError::SplitHistory(found)) = answer else { panic!("{answer:?}") };
                    assert_eq!((&found.one, &found.other), (&one, &other));
                    assert_eq!(protection.splits.lock().unwrap().last(), Some(&(at, (*found).clone())));
                    let error = segment_log_error(SegmentLogError::SplitHistory(found));
                    assert_eq!((error.code, error.kind), (crate::errors::LOG_HISTORY_SPLIT, Kind::Fault(FaultKind::Internal)));
                }
            }
            assert!(log.seat().unwrap().require_current().is_ok(), "the votes say nothing against the writer");
        }
        assert_eq!(protection.splits.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn idle_beacon_seal_reopen_and_offline_verify_agree_across_config_and_observed_bounds() {
        use logkeeper_contract::{ClockBounds, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::{FaultLog, MemoryLog};
        use rtdb_value::timestamp::Timestamp;
        use std::time::Duration;

        let db = Uuid::from_u128(904);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|p| p.into_inner()).identities();
        let scope = named("test", "pool");
        let t1 = 100_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.silence([1; 32]);
            w.silence([2; 32]);
            w.set_time(t1);
            w.set_clock_bounds(ClockBounds::DEFAULT); // keepers sign 1.5s ahead
        }

        // 1. Configured 3s vs signed 1.5s (F14-1 core pair):
        //    live sample, sealed Beacon, reopen, and offline certificate check all agree on
        //    conservative (raw - 3s) via the authenticated durable widening floor.
        let configured_3s = ClockBounds::new(500_000, 3_000_000, 500).unwrap();
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let db_log = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(FaultLog::new(inner)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_3s),
            scope.clone(),
        ).database(db);
        let cold = db_log.heads().birth(
            &db_log.db,
            logkeeper_contract::Birth::empty(db_log.log_ref().log, root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        let epoch = WriterEpoch(first.version.0);
        let seat1 = SeatedLog {
            log: db_log.clone(),
            writer: Arc::new(crate::seat::Seat::new(w1, Vec::new(), std::time::Instant::now)),
            epoch,
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(seat1.clone());

        let sample = log.sample_idle_time().await.unwrap();
        assert_eq!(sample.lower(), Timestamp(t1 - 3_000_000));
        let framed = log
            .frame_idle_beacon(Lsn(1), FrameCoordinates::default(), epoch, b"beacon-1", sample)
            .await
            .unwrap();
        let stored = commitment::StoredFrame::decode(&framed.record.bytes).unwrap();
        assert_eq!(stored.opening.header.idle_witness(), Some(Timestamp(t1 - 3_000_000)));
        assert_eq!(stored.opening.header.idle_floor(), Some(configured_3s));
        assert_eq!(
            stored.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(1), verifier.as_ref()),
            Some(Timestamp(t1 - 3_000_000)),
        );
        assert_eq!(framed.witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(framed.witnessed[0].durable_fact().widened_under(), configured_3s);
        log.append(SealedRows::one(Lsn(1), framed.record)).await.unwrap();

        // 2. Changed observed maxima (observed rises to 5s, then keepers return to 1.5s):
        //    reopening Lsn(1) still verifies at its recorded 3s floor; fleet clock_bounds() retains 5s
        //    for lease/rate margins without latching policy_floor() above 3s, while explicit
        //    widen_policy_floor(5s) raises the skew floor to 5s and agrees with offline verification.
        let signed_5s = ClockBounds::new(500_000, 5_000_000, 500).unwrap();
        let t2 = 120_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t2);
            w.set_clock_bounds(signed_5s);
        }
        let sample_5s = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_5s.lower(), Timestamp(t2 - 5_000_000));
        assert_eq!(db_log.clock_bounds().max_ahead_us, 5_000_000);
        assert_eq!(db_log.policy_floor(), configured_3s);
        let page1 = log.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await.unwrap();
        assert_eq!(page1.records.len(), 1);
        // This log began empty, and its first record is no birth.
        assert_eq!(db_log.birth_evidence(&first.value).await.unwrap_err().code.name, crate::errors::CUT_EVIDENCE.name);
        let unframed1 = unframe(&page1.records[0].1).unwrap();
        assert_eq!(unframed1.witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(unframed1.witnessed[0].durable_fact().widened_under(), configured_3s);

        let t3 = 140_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t3);
            w.set_clock_bounds(ClockBounds::DEFAULT);
        }
        // Without explicit policy widening, rolling keepers back to 1.5s leaves policy_floor at 3s
        // (zero permanent process-local 5s skew latch) while fleet clock_bounds stays at 5s.
        let sample_unlatched = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_unlatched.policy_floor(), configured_3s);
        assert_eq!(sample_unlatched.lower(), Timestamp(t3 - 3_000_000));
        assert_eq!(db_log.clock_bounds().max_ahead_us, 5_000_000);
        // Explicitly widening policy_floor to 5s applies 5s monotonically to subsequent rounds.
        assert_eq!(db_log.widen_policy_floor(signed_5s), signed_5s);
        let sample_after_obs = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_after_obs.lower(), Timestamp(t3 - 5_000_000));
        let framed2 = log
            .frame_idle_beacon(Lsn(2), FrameCoordinates::default(), epoch, b"beacon-2", sample_after_obs)
            .await
            .unwrap();
        let stored2 = commitment::StoredFrame::decode(&framed2.record.bytes).unwrap();
        assert_eq!(stored2.opening.header.idle_floor(), Some(signed_5s));
        assert_eq!(
            stored2.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(2), verifier.as_ref()),
            Some(Timestamp(t3 - 5_000_000)),
        );
        assert_eq!(framed2.witnessed[0].durable_fact().widened_under(), signed_5s);
        log.append(SealedRows::one(Lsn(2), framed2.record)).await.unwrap();

        // 3. Cut/reopen on a fresh process with narrower deployment config (500ms, observed = None)
        //    AND inverse bounds (configured 500ms vs signed 4s on a rolled successor segment):
        //    both historical Lsn(1..=2) Beacons reopen cleanly (C05-1 closed) with their original
        //    3s and 5s bounds preserved, and the new segment widens by signed 4s.
        let inner_reopen = MemoryLog::handle(
            &world, [2; 32], NodeId(2), cluster(&scope.cell), group_id(&scope.pool),
        );
        let configured_500ms = ClockBounds::new(500_000, 500_000, 500).unwrap();
        let db_log_reopen = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(FaultLog::new(inner_reopen)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_500ms),
            scope.clone(),
        ).database(db);
        let Sealed::Hot { head: second, writer: w2 } = db_log_reopen.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log_reopen.log_ref(), first.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        let epoch2 = WriterEpoch(second.version.0);
        let log_reopen = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(SeatedLog {
                log: db_log_reopen.clone(),
                writer: Arc::new(crate::seat::Seat::new(w2, vec![s1.clone()], std::time::Instant::now)),
                epoch: epoch2,
                witnessed: Arc::new(crate::WitnessedTime::new()),
            });
        let replacement = log.seated(log_reopen.seat().unwrap().clone());
        let observer = replacement.clone();
        let wake = observer.tail.found.subscribe();
        log.tail.found.send_replace(41);
        assert!(!wake.has_changed().unwrap());
        replacement.tail.found.send_replace(42);
        assert!(wake.has_changed().unwrap());
        assert_eq!(replacement.replication(), db_log_reopen.verifier.now().replication());
        let reopened_tail = log_reopen.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await.unwrap();
        assert_eq!(reopened_tail.records.len(), 2);
        assert_eq!(unframe(&reopened_tail.records[0].1).unwrap().witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(unframe(&reopened_tail.records[1].1).unwrap().witnessed[0].safe_lower().as_micros(), t3 - 5_000_000);

        let signed_4s = ClockBounds::new(500_000, 4_000_000, 500).unwrap();
        let t4 = 160_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t4);
            w.set_clock_bounds(signed_4s);
        }
        let inverse_sample = log_reopen.sample_idle_time().await.unwrap();
        assert_eq!(inverse_sample.lower(), Timestamp(t4 - 4_000_000));
        assert_eq!(db_log_reopen.clock_bounds().max_ahead_us, 4_000_000);
        let framed3 = log_reopen
            .frame_idle_beacon(s2.genesis.base, FrameCoordinates::default(), epoch2, b"beacon-3", inverse_sample)
            .await
            .unwrap();
        let stored3 = commitment::StoredFrame::decode(&framed3.record.bytes).unwrap();
        assert_eq!(
            stored3.opening.header.checked_idle_witness(&s2.genesis.header(), s2.genesis.base, verifier.as_ref()),
            Some(Timestamp(t4 - 4_000_000)),
        );
        assert_eq!(framed3.witnessed[0].durable_fact().widened_under(), signed_4s);

        // 4. Tight signed-bounds cluster disagreement is NOT masked by a wider local config:
        //    keepers sign 1.5s ahead / 500ms behind (2s band), node has 10s config, and keeper skew
        //    exceeds the 2s signed band across all subsets of size n - f.
        let inner_wide = MemoryLog::handle(
            &world, [3; 32], NodeId(3), cluster(&scope.cell), group_id(&scope.pool),
        );
        let configured_10s = ClockBounds::new(10_000_000, 10_000_000, 500).unwrap();
        let db_log_wide = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(FaultLog::new(inner_wide)),
            world.lock().unwrap().segment_keys(),
            verifier,
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_10s),
            scope,
        ).database(db);
        let Sealed::Hot { head: third, writer: w3 } = db_log_wide.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log_wide.log_ref(), second.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s3 = third.value.segment().unwrap();
        let members = s3.genesis.header().members;
        {
            let mut w = world.lock().unwrap();
            w.set_time(180_000_000);
            w.set_clock_bounds(ClockBounds::DEFAULT);
            // Spread 3 keepers by 3s each (0, +3s, +6s): every 2-of-3 subset has spread >= 3s > 2s signed band.
            w.skew(members[0].keeper, 0);
            w.skew(members[1].keeper, 3_000_000);
            w.skew(members[2].keeper, 6_000_000);
        }
        let log_wide = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(SeatedLog {
                log: db_log_wide,
                writer: Arc::new(crate::seat::Seat::new(w3, vec![s1, s2], std::time::Instant::now)),
                epoch: WriterEpoch(third.version.0),
                witnessed: Arc::new(crate::WitnessedTime::new()),
            });
        assert!(log_wide.sample_idle_time().await.is_err());
    }

    /// The record of `segment` that stores `payload` in a frame, under the commitment of that frame's opening.
    fn framed(segment: logkeeper_contract::SegmentId, payload: &'static [u8]) -> KeeperRecord {
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameOpening};
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                segment, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(), digest: [7; 32], commitment: None,
            }),
            record_leaf: [9; 32],
        };
        let commit = opening.commitment().unwrap();
        KeeperRecord::new(commitment::StoredFrame { opening, ciphertext: payload }.encode().unwrap(), commit)
    }

    /// The keepers store what the writer sent, whatever it says. The reader refuses a frame whose record names another
    /// commitment, a frame of another segment and bytes that are no frame, and reads the good frame before each.
    #[tokio::test]
    async fn a_page_refuses_a_frame_that_its_record_does_not_commit() {
        use logkeeper_contract::{Next, NodeId, Sealed};
        use logkeeper_testkit::MemoryLog;

        for broken in 0..3_u8 {
            let db = Uuid::from_u128(910 + u128::from(broken));
            let world = MemoryLog::world(std::time::Duration::from_millis(50));
            let verifier = world.lock().unwrap().identities();
            let scope = named("test", "pool");
            let inner = MemoryLog::handle(
                &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
            );
            let keys = world.lock().unwrap().segment_keys();
            let db_log = crate::PoolLog::over(
                rtdb_effects::system::monotonic(), Arc::new(inner), keys, verifier, crate::CellLimits::TEST_DEFAULT, scope,
            ).database(db);
            let cold = db_log.create(Bytes::from_static(b"root0")).await.unwrap();
            let Sealed::Hot { head, writer } = db_log.seal(cold.version, Next::Open { checkpoint: None, last_allowed: None })
                .await.unwrap() else { unreachable!() };
            let segment = head.value.segment().unwrap();
            let good = framed(segment.id, b"good");
            let bad = match broken {
                0 => KeeperRecord::new(good.bytes.clone(), [1; 32]),
                1 => framed(logkeeper_contract::SegmentId(segment.id.0 ^ 1), b"foreign"),
                _ => KeeperRecord::new(Bytes::from_static(b"no frame"), [0; 32]),
            };
            writer.send(Lsn(1), vec![good, bad]).unwrap().await.unwrap();
            let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
                .with_record_protection(Arc::new(PassthroughProtection::default())).seated(SeatedLog {
                    log: db_log,
                    writer: Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now)),
                    epoch: WriterEpoch(head.version.0),
                    witnessed: Arc::new(crate::WitnessedTime::new()),
                });
            let page = log.page(None, Lsn(1), 1, commitment::OpeningPurpose::Read).await.unwrap();
            assert_eq!(page.records.iter().map(|(at, _)| *at).collect::<Vec<_>>(), [Lsn(1)]);
            assert!(matches!(log.page(None, Lsn(2), 1, commitment::OpeningPurpose::Read).await,
                Err(SegmentLogError::Equivocated { .. })), "case {broken}");
        }
    }

    #[tokio::test]
    async fn a_lower_read_bound_cannot_turn_a_held_packet_into_missing_history() {
        use logkeeper_contract::{Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};

        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let scope = named("test", "pool");
        let faults = Arc::new(FaultLog::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        )));
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(), Arc::clone(&faults), state.segment_keys(),
                state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            ).database(Uuid::from_u128(908))
        };
        let cold = log.heads().birth(
            &log.db, logkeeper_contract::Birth::empty(log.log_ref().log, root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head, writer } = log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let segment = head.value.segment().unwrap();
        let at = Lsn(3);
        let low_batch = log.segments().read(&segment, Lsn(1), 3).await.unwrap();
        let low_point = log.segments().read(&segment, at, 1).await.unwrap();
        assert_eq!(log.retained_frame(&segment, at, None).await.unwrap(), crate::HistoryRead::Uncommitted);
        writer.send(Lsn(1), vec![framed(segment.id, b"a"), framed(segment.id, b"b"), framed(segment.id, b"c")])
            .unwrap().await.unwrap();
        let high = log.segments().read(&segment, at, 1).await.unwrap();
        assert_eq!(high.committed, at);
        faults.answer_read(high);
        faults.answer_read(low_batch);
        assert_eq!(log.retained_frame_batch(&segment, at, None).await.unwrap_err().code, crate::errors::LOG_BUSY);
        assert!(matches!(log.retained_frame_batch(&segment, at, None).await, Ok(crate::HistoryRead::Held(_))));

        for end in [None, Some(at)] {
            faults.answer_read(low_point.clone());
            assert_eq!(log.retained_frame(&segment, at, end).await.unwrap_err().code, crate::errors::LOG_BUSY);
            faults.inject(LogCall::Read, Refusal::Uncommitted { commit: Lsn(0) }.into());
            assert_eq!(log.seal_holding_on(&segment, at, end).await, Err(Refusal::Busy));
            faults.inject(LogCall::Read, Refusal::NotFound.into());
            assert!(matches!(log.seal_holding_on(&segment, at, end).await, Ok(crate::HistoryRead::Lost(_))));
        }
        assert!(matches!(log.retained_frame(&segment, at, None).await, Ok(crate::HistoryRead::Held(_))));
    }

    #[tokio::test]
    async fn page_rejects_not_found_and_active_puncture_without_guessing_trimmed() {
        use logkeeper_contract::{Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};
        use std::time::Duration;

        let db = Uuid::from_u128(901);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), world.lock().unwrap().segment_keys(), verifier, crate::CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = db_log.heads().birth(
            &db_log.db, logkeeper_contract::Birth::empty(db_log.log_ref().log, root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![framed(s1.id, b"r1")])
            .unwrap().await.unwrap();
        let Sealed::Hot { head: second, writer: w2 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), first.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        assert_eq!(s2.genesis.base, Lsn(2));
        w2.send(Lsn(2), vec![framed(s2.id, b"r2")])
            .unwrap().await.unwrap();

        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default())).seated(SeatedLog {
            log: db_log,
            writer: Arc::new(crate::seat::Seat::new(w2, vec![s1], std::time::Instant::now)),
            epoch: WriterEpoch(second.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        });

        // Missing keeper history on fenced tail segment s1 MUST return NotFound, never Trimmed.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        assert_eq!(
            log.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::NotFound)
        );

        // Punctured active segment s2 MUST return Unavailable, never Trimmed { base: from + 1 }.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log.page(None, Lsn(2), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Unavailable)
        );

        // Punctured fenced tail segment s1 advances to its successor's base (Lsn(2)), not from + 1.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Trimmed { base: Lsn(2) })
        );

        // A trim at or past `from` on fenced tail s1 breaks the trim law: Corrupted.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(1) }));
        assert_eq!(
            log.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Corrupted)
        );

        // The same trim on active s2 is past its committed end (`law::TrimmedRead::PastEnd`), never Corrupted (bug #3).
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(2) }));
        let past_end = log.page(None, Lsn(2), 16, commitment::OpeningPurpose::Read).await.unwrap();
        assert_eq!((past_end.head, past_end.records.len()), (Lsn(1), 0));

        // Concurrent trim past the requested open end (`floor > end`) returns HISTORY_WINDOW instead of an empty prefix (C15-10).
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(3) }));
        let trimmed = log.read_retained_prefix(Lsn(1), |_, _| Ok(())).await.err().expect("trimmed prefix");
        assert_eq!(trimmed.code, crate::errors::HISTORY_WINDOW);

        // A trim to `end + 1` leaves the checkpoint at `end`, which still serves the read at `end`
        // (`Logkeeper.Fold.Fold.clean_reads`): the read restarts at the floor and reads on past `end` to the head the
        // log evidences, where the checkpoint's publication lies (`Controls.trim_serves_the_checkpoint_read`).
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(2) }));
        let (floor, past, end) = log.read_retained_prefix(Lsn(1), |at, _| Ok(at)).await.expect("the checkpoint read restarts");
        assert_eq!(floor, Lsn(2));
        assert!(matches!(end, RetainedEnd::Complete));
        assert_eq!(past.iter().map(|frame| frame.entry).collect::<Vec<_>>(), vec![Lsn(2)]);
    }

    #[tokio::test]
    async fn read_retained_prefix_crosses_multiple_segments_to_the_actual_log_head() {
        use logkeeper_contract::{Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};
        use std::time::Duration;

        let db = Uuid::from_u128(902);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), world.lock().unwrap().segment_keys(), verifier, crate::CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = db_log.heads().birth(
            &db_log.db, logkeeper_contract::Birth::empty(db_log.log_ref().log, root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: h1, writer: w1 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = h1.value.segment().unwrap();
        w1.send(Lsn(1), vec![
            framed(s1.id, b"r1"),
            framed(s1.id, b"r2"),
        ]).unwrap().await.unwrap();

        // Single-frame intermediate segment s2 at Lsn(3).
        let Sealed::Hot { head: h2, writer: w2 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), h1.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = h2.value.segment().unwrap();
        assert_eq!(s2.genesis.base, Lsn(3));
        w2.send(Lsn(3), vec![
            framed(s2.id, b"r3"),
        ]).unwrap().await.unwrap();

        // Third segment s3 holding Lsn(4) and Lsn(5) (e.g., where a later RootPublish lives).
        let Sealed::Hot { head: h3, writer: w3 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), h2.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s3 = h3.value.segment().unwrap();
        assert_eq!(s3.genesis.base, Lsn(4));
        w3.send(Lsn(4), vec![
            framed(s3.id, b"r4"),
            framed(s3.id, b"r5"),
        ]).unwrap().await.unwrap();

        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default())).seated(SeatedLog {
            log: db_log.clone(),
            writer: Arc::new(crate::seat::Seat::new(w3, vec![s1.clone(), s2.clone()], std::time::Instant::now)),
            epoch: WriterEpoch(h3.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        });

        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Trimmed { base: Lsn(3) })
        );

        let expected = vec![Lsn(1), Lsn(2), Lsn(3), Lsn(4), Lsn(5)];
        for target in [Lsn(1), Lsn(2), Lsn(3), Lsn(4), Lsn(5)] {
            let (floor, frames, end) = log.read_retained_prefix(target, |at, _| Ok(at)).await.unwrap();
            assert_eq!(floor, Lsn(1));
            assert!(matches!(end, RetainedEnd::Complete));
            assert_eq!(
                frames.iter().map(|frame| frame.entry).collect::<Vec<_>>(),
                expected,
                "target {target:?} must still read through the newest segment's head",
            );
        }

        // Identical projections still consume every occurrence across segment boundaries.
        let (_, silent, end) = log.read_retained_prefix(Lsn(0), |_, _| Ok(None::<u64>)).await.unwrap();
        assert!(matches!(end, RetainedEnd::Complete));
        assert_eq!(silent.iter().map(|frame| frame.at).collect::<Vec<_>>(), expected);
        assert!(silent.iter().filter_map(|frame| frame.entry).next().is_none());

        // An empty rolled active segment s4 at Lsn(6) completes only an unpromised probe.
        let Sealed::Hot { head: h4, writer: w4 } = db_log.heads().seal(
            logkeeper_contract::SealEnvelope::new(&db_log.log_ref(), h3.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        assert_eq!(h4.value.segment().unwrap().genesis.base, Lsn(6));
        let with_empty_tail = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default())).seated(SeatedLog {
            log: db_log,
            writer: Arc::new(crate::seat::Seat::new(w4, vec![s1, s2, s3], std::time::Instant::now)),
            epoch: WriterEpoch(h4.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        });
        assert!(with_empty_tail.read_retained_prefix(Lsn(6), |_, _| Ok(())).await.is_err());
        let (floor, frames, end) = with_empty_tail.read_retained_prefix(Lsn(1), |at, _| Ok(at)).await.unwrap();
        assert_eq!(floor, Lsn(1));
        assert!(matches!(end, RetainedEnd::Complete));
        assert_eq!(frames.iter().map(|frame| frame.entry).collect::<Vec<_>>(), expected);
    }

    #[tokio::test]
    async fn idle_beacon_c05_9_mixed_fleet_in_flight_widening_and_pending_intervals() {
        use logkeeper_contract::{ClockBounds, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::{FaultLog, MemoryLog};
        use rtdb_value::timestamp::Timestamp;
        use std::time::Duration;

        let db = Uuid::from_u128(905);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|p| p.into_inner()).identities();
        let scope = named("test", "pool");
        let tight = ClockBounds::DEFAULT; // behind 500ms, ahead 1.5s, 500ppm
        let wide_10s = ClockBounds::new(500_000, 10_000_000, 500).unwrap();
        let tight_500ms = ClockBounds::new(500_000, 500_000, 500).unwrap();
        let wide_30s = ClockBounds::new(500_000, 30_000_000, 500).unwrap();

        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let db_log = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(FaultLog::new(inner)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(tight),
            scope.clone(),
        )
        .database(db);
        let cold = db_log
            .heads()
            .birth(&db_log.db, logkeeper_contract::Birth::empty(db_log.log_ref().log, root_digest(b"root0")))
            .await
            .unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log
            .heads()
            .seal(logkeeper_contract::SealEnvelope::new(
                &db_log.log_ref(),
                cold.version,
                Next::Open { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap()
        else {
            unreachable!()
        };
        let s1 = first.value.segment().unwrap();
        let members = s1.genesis.header().members;
        let epoch = WriterEpoch(first.version.0);
        let seat1 = SeatedLog {
            log: db_log.clone(),
            writer: Arc::new(crate::seat::Seat::new(w1, Vec::new(), std::time::Instant::now)),
            epoch,
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let log = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(seat1.clone());

        // 1. C05-9 mixed fleet: configured 1.5s, k0/k1 signed (21.5s, 1.5s), k2 signed (30.0s, 10.0s).
        //    Sampling updates fleet clock_bounds() to 10.0s WITHOUT smearing 10.0s onto policy_floor()
        //    (F12-08), so sampled, projected, sealed, and offline-verified bounds ALL agree on 20.0s
        //    (never sampling 20.0s and sealing 11.5s).
        {
            let mut w = world.lock().unwrap();
            w.silence([1; 32]);
            w.silence([2; 32]);
            w.silence([3; 32]);
            w.silence([4; 32]);
            w.set_time(21_500_000);
            w.set_clock_bounds(tight);
            w.set_keeper_clock_bounds(members[2].keeper, wide_10s);
            w.skew(members[2].keeper, 8_500_000);
        }
        let sample = log.sample_idle_time().await.unwrap();
        assert_eq!(db_log.configured_clock_bounds(), tight);
        assert_eq!(db_log.policy_floor(), tight);
        assert_eq!(db_log.fleet_clock_bounds(), wide_10s);
        assert_eq!(db_log.clock_bounds(), wide_10s);
        assert_eq!(sample.policy_floor(), tight);
        assert_eq!(sample.signed_bounds(), wide_10s);
        assert_eq!(sample.effective_bounds(), wide_10s);
        assert_eq!(sample.lower(), Timestamp(20_000_000));
        assert_eq!(sample.upper(), Timestamp(22_000_000));
        let proj = log.project_idle_beacon(&sample).unwrap();
        assert_eq!(proj.policy_floor, tight);
        assert_eq!(proj.lower, Timestamp(20_000_000));
        assert_eq!(proj.upper, Timestamp(22_000_000));

        let framed1 = log
            .frame_idle_beacon(Lsn(1), FrameCoordinates::default(), epoch, b"c05-9", sample)
            .await
            .unwrap();
        let stored1 = commitment::StoredFrame::decode(&framed1.record.bytes).unwrap();
        assert_eq!(stored1.opening.header.idle_witness(), Some(Timestamp(20_000_000)));
        assert_eq!(stored1.opening.header.idle_floor(), Some(tight));
        assert_eq!(
            stored1.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(1), verifier.as_ref()),
            Some(Timestamp(20_000_000)),
        );
        assert_eq!(framed1.witnessed[0].durable_fact().widened_under(), wide_10s);
        log.append(SealedRows::one(Lsn(1), framed1.record)).await.unwrap();

        // 2. Keepers return to tight 1.5s: fleet clock_bounds() retains 10.0s for lease/rate waits
        //    while policy_floor() remains 1.5s (zero permanent 8.5s process-local skew latch).
        {
            let mut w = world.lock().unwrap();
            w.set_time(40_000_000);
            w.set_clock_bounds(tight);
            w.set_keeper_clock_bounds(members[2].keeper, tight);
            w.skew(members[2].keeper, 0);
        }
        let sample_ret = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_ret.signed_bounds(), tight);
        assert_eq!(sample_ret.policy_floor(), tight);
        assert_eq!(sample_ret.effective_bounds(), tight);
        assert_eq!(db_log.clock_bounds(), wide_10s);
        assert_eq!(sample_ret.lower(), Timestamp(38_500_000));
        let framed2 = log
            .frame_idle_beacon(Lsn(2), FrameCoordinates::default(), epoch, b"return-tight", sample_ret)
            .await
            .unwrap();
        let stored2 = commitment::StoredFrame::decode(&framed2.record.bytes).unwrap();
        assert_eq!(stored2.opening.header.idle_witness(), Some(Timestamp(38_500_000)));
        assert_eq!(stored2.opening.header.idle_floor(), Some(tight));
        log.append(SealedRows::one(Lsn(2), framed2.record)).await.unwrap();

        // 3. Pending earlier append interval at 70s dominates a slower fresh round at 65s
        //    under the active 1.5s policy floor, and project_idle_beacon matches sealing.
        {
            let mut w = world.lock().unwrap();
            w.set_time(70_000_000);
        }
        let plain3 = log
            .frame(Lsn(3), FrameCoordinates::default(), epoch, b"tx-70s", true, false, HeaderInput::Continuing { time: ContinuingTime::Untimed, decision: None })
            .await
            .unwrap();
        log.append(SealedRows::one(Lsn(3), plain3.record)).await.unwrap();
        assert_eq!(seat1.witnessed.peek_unfolded_rounds().len(), 1);
        {
            let mut w = world.lock().unwrap();
            w.set_time(65_000_000);
        }
        let fresh_slower = log.sample_idle_time().await.unwrap();
        assert_eq!(fresh_slower.lower(), Timestamp(63_500_000));
        let proj_pending = log.project_idle_beacon(&fresh_slower).unwrap();
        assert_eq!(proj_pending.lower, Timestamp(68_500_000));
        assert_eq!(seat1.witnessed.peek_unfolded_rounds().len(), 1);
        let framed4 = log
            .frame_idle_beacon(Lsn(4), FrameCoordinates::default(), epoch, b"beacon-pending", fresh_slower)
            .await
            .unwrap();
        let stored4 = commitment::StoredFrame::decode(&framed4.record.bytes).unwrap();
        assert_eq!(stored4.opening.header.idle_witness(), Some(Timestamp(68_500_000)));
        assert_eq!(
            stored4.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(4), verifier.as_ref()),
            Some(Timestamp(68_500_000)),
        );
        log.append(SealedRows::one(Lsn(4), framed4.record)).await.unwrap();

        // 4. During-flight policy floor widening (C12-08) on a fresh tight handle:
        //    both regressive pre-append refusal (IDLE_BEACON_SUPERSEDED) and advancing strengthened seal.
        let inner2 = MemoryLog::handle(
            &world, [2; 32], NodeId(2), cluster(&scope.cell), group_id(&scope.pool),
        );
        let db_log2 = crate::PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(FaultLog::new(inner2)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(tight),
            scope.clone(),
        )
        .database(db);
        let Sealed::Hot { head: second, writer: w2 } = db_log2
            .heads()
            .seal(logkeeper_contract::SealEnvelope::new(
                &db_log2.log_ref(),
                first.version,
                Next::Open { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap()
        else {
            unreachable!()
        };
        let s2 = second.value.segment().unwrap();
        let epoch2 = WriterEpoch(second.version.0);
        let seat2 = SeatedLog {
            log: db_log2.clone(),
            writer: Arc::new(crate::seat::Seat::new(w2, vec![s1.clone()], std::time::Instant::now)),
            epoch: epoch2,
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let log2 = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
            .with_record_protection(Arc::new(PassthroughProtection::default()))
            .seated(seat2.clone());
        {
            let mut w = world.lock().unwrap();
            w.set_time(50_000_000);
        }
        let in_flight_reg = log2.sample_idle_time().await.unwrap();
        let in_flight_adv = log2.sample_idle_time().await.unwrap();
        assert_eq!(in_flight_reg.policy_floor(), tight);
        assert_eq!(in_flight_reg.lower(), Timestamp(48_500_000));
        assert_eq!(in_flight_adv.policy_floor(), tight);
        assert_eq!(in_flight_adv.lower(), Timestamp(48_500_000));
        // Required policy floor widens to 10s while BOTH samples are in flight.
        assert_eq!(db_log2.widen_policy_floor(wide_10s), wide_10s);
        let widened_proj = log2.project_idle_beacon(&in_flight_reg).unwrap();
        assert_eq!(widened_proj.policy_floor, wide_10s);
        assert_eq!(widened_proj.lower, Timestamp(40_000_000));
        // Regressive against min_strict_floor 42s -> fails closed pre-append with IDLE_BEACON_SUPERSEDED.
        let superseded = log2
            .frame_idle_beacon(
                s2.genesis.base,
                FrameCoordinates::default(),
                epoch2,
                b"superseded",
                in_flight_reg.with_min_strict_floor(Timestamp(42_000_000)),
            )
            .await
            .unwrap_err();
        assert_eq!(superseded.code, crate::errors::IDLE_BEACON_SUPERSEDED);
        // Advancing past min_strict_floor 35s seals under strengthened 10s floor (never shrinking to 1.5s).
        let framed5 = log2
            .frame_idle_beacon(
                s2.genesis.base,
                FrameCoordinates::default(),
                epoch2,
                b"strengthened",
                in_flight_adv.with_min_strict_floor(Timestamp(35_000_000)),
            )
            .await
            .unwrap();
        let stored5 = commitment::StoredFrame::decode(&framed5.record.bytes).unwrap();
        assert_eq!(stored5.opening.header.idle_witness(), Some(Timestamp(40_000_000)));
        assert_eq!(stored5.opening.header.idle_floor(), Some(wide_10s));
        log2.append(SealedRows::one(s2.genesis.base, framed5.record)).await.unwrap();

        // 5. Reopen under BOTH tighter (500ms) and wider (30s) config reads historical Beacons identically.
        let mut head_version = second.version;
        let mut tail = vec![s1.clone(), s2.clone()];
        for (idx, cfg) in [tight_500ms, wide_30s].into_iter().enumerate() {
            let key = [(idx as u8) + 3; 32];
            let node = NodeId((idx as u128) + 3);
            let inner_cfg = MemoryLog::handle(
                &world, key, node, cluster(&scope.cell), group_id(&scope.pool),
            );
            let db_log_cfg = crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(FaultLog::new(inner_cfg)),
                world.lock().unwrap().segment_keys(),
                verifier.clone(),
                crate::CellLimits::TEST_DEFAULT.with_clock_bounds(cfg),
                scope.clone(),
            )
            .database(db);
            let Sealed::Hot { head: next_head, writer: next_writer } = db_log_cfg
                .heads()
                .seal(logkeeper_contract::SealEnvelope::new(
                    &db_log_cfg.log_ref(),
                    head_version,
                    Next::Open { checkpoint: None, last_allowed: None },
                ))
                .await
                .unwrap()
            else {
                unreachable!()
            };
            let next_seg = next_head.value.segment().unwrap();
            let reopened = SegmentLog::aligned(db, logkeeper_contract::Replication::Standard)
                .with_record_protection(Arc::new(PassthroughProtection::default()))
                .seated(SeatedLog {
                    log: db_log_cfg,
                    writer: Arc::new(crate::seat::Seat::new(next_writer, tail.clone(), std::time::Instant::now)),
                    epoch: WriterEpoch(next_head.version.0),
                    witnessed: Arc::new(crate::WitnessedTime::new()),
                });
            let page = reopened.page(None, Lsn(1), 16, commitment::OpeningPurpose::Read).await.unwrap();
            assert_eq!(page.records.len(), 4);
            assert_eq!(unframe(&page.records[0].1).unwrap().witnessed[0].safe_lower().as_micros(), 20_000_000);
            assert_eq!(unframe(&page.records[1].1).unwrap().witnessed[0].safe_lower().as_micros(), 38_500_000);
            assert_eq!(unframe(&page.records[3].1).unwrap().witnessed[0].safe_lower().as_micros(), 68_500_000);
            let page2 = reopened.page(None, s2.genesis.base, 16, commitment::OpeningPurpose::Read).await.unwrap();
            assert_eq!(page2.records.len(), 1);
            assert_eq!(unframe(&page2.records[0].1).unwrap().witnessed[0].safe_lower().as_micros(), 40_000_000);
            head_version = next_head.version;
            tail.push(next_seg);
        }

        // 6. Near-overflow boundary in derive_idle_witness: i64::MAX - 2 passes, i64::MAX - 1 fails closed.
        let identities = logkeeper_testkit::TestIdentities::new();
        let hdr = s1.genesis.header();
        let signers: Vec<_> = hdr.members[..2]
            .iter()
            .map(|m| identities.issue(m.keeper, m.zone.clone()))
            .collect();
        let make_exact = |at_us: i64| {
            let nonce = [21; 32];
            let stamps = signers
                .iter()
                .map(|signer| {
                    logkeeper_contract::SignedPosition::sign(
                        signer,
                        logkeeper_contract::StoreIncarnation::volatile_for(signer),
                        hdr.id(),
                        logkeeper_contract::PositionState::Open,
                        Lsn(1),
                        [7; 32],
                        at_us,
                        ClockBounds::EXACT,
                        nonce,
                    )
                    .unwrap()
                })
                .collect();
            rtdb_frame_evidence::frame_header::IdleRound {
                through: Lsn(2),
                stamps: Stamps { segment: hdr.id(), nonce: Some(nonce), stamps },
            }
        };
        let ok_max = rtdb_frame_evidence::frame_header::derive_idle_witness(
            &hdr,
            None,
            &[make_exact(i64::MAX - 2)],
            Lsn(2),
            rtdb_frame_evidence::frame_header::RoundJudge::Kept(&identities),
            ClockBounds::EXACT,
        );
        assert_eq!(ok_max.map(|b| b.as_micros()), Some(i64::MAX - 2));
        let rejected_sentinel = rtdb_frame_evidence::frame_header::derive_idle_witness(
            &hdr,
            None,
            &[make_exact(i64::MAX - 1)],
            Lsn(2),
            rtdb_frame_evidence::frame_header::RoundJudge::Kept(&identities),
            ClockBounds::EXACT,
        );
        assert_eq!(rejected_sentinel, None);
    }
}
