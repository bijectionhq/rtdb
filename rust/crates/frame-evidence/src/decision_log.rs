//! The port between a database that one process owns and the log that keeps its decisions.
//!
//! The port carries whole decisions: what kind of decision it is, the tip that it leaves behind and its bytes. So the log can
//! sign the kind and the place of each frame ([`crate::frame_header::LocalHeader`]), and an unknown outcome names exactly what
//! has to be settled. The writer above is passive, and the host supplies the log.
use std::{fmt, io, sync::Arc};

use {logkeeper_proto::{AppendExpectation, LossCertificate, LostClaim, SegmentRef}, logkeeper_contract::{Lsn, PlainBatch, Record}};
use rtdb_storage_encoding::coord::Version;

use crate::{certificate::SealedFrame, frame_header::{DecisionKind, FrameHeader, FrameOpening, LocalHeader, LocalPlace}};

#[path = "decision_log_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_log_step;
#[path = "decision_log_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_log_w35_step;

/// The last decision of a log. `sequence` counts every decision, and `ordinal` those that left `version` as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tip {
    pub sequence: u64,
    pub version: Version,
    pub ordinal: u32,
}

impl Tip {
    /// The tip of a new log over an image at `version`.
    pub fn birth(version: Version) -> Self { Self { sequence: 0, version, ordinal: 0 } }

    /// The tip behind one more decision, which leaves the database at `version`. `None` where a decision of this kind cannot
    /// do that, or where a counter is used up.
    pub fn after(self, kind: DecisionKind, version: Version) -> Option<Self> {
        let (sequence, ordinal) = decision_log_step::counters_after(self.sequence, self.version.0, self.ordinal, version.0)?;
        kind.stands_at(ordinal).then_some(Self { sequence, version, ordinal })
    }
}

/// One decision between the tip before it and the tip behind it. The bytes include what the host attached to it.
#[derive(Clone, Copy, Debug)]
pub struct Decision<'a> {
    kind: DecisionKind,
    prior: Tip,
    next: Tip,
    body: &'a [u8],
}

impl<'a> Decision<'a> {
    pub fn new(prior: Tip, kind: DecisionKind, version: Version, body: &'a [u8]) -> Option<Self> {
        Some(Self { kind, prior, next: prior.after(kind, version)?, body })
    }

    pub fn kind(&self) -> DecisionKind { self.kind }
    pub fn prior(&self) -> Tip { self.prior }
    pub fn next(&self) -> Tip { self.next }
    pub fn body(&self) -> &'a [u8] { self.body }
}

/// Why the log took nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The decision does not follow the last one.
    OutOfOrder,
    /// The decisions of one barrier are one append, which holds at most `limit` bytes.
    TooLarge { limit: usize },
    /// Another opening of the log took it over.
    Superseded,
    /// The log settled that the append is not in it, and never will be.
    Excluded,
    /// The log refused the append before anything was sent.
    NotSent,
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfOrder => formatter.write_str("the decision does not follow the last one"),
            Self::TooLarge { limit } => write!(formatter, "the decisions of one barrier exceed {limit} bytes"),
            Self::Superseded => formatter.write_str("another opening took the log over"),
            Self::Excluded => formatter.write_str("the log excludes the decision"),
            Self::NotSent => formatter.write_str("the log refused the decision before it was sent"),
        }
    }
}

impl std::error::Error for Refusal {}

/// An append whose outcome nobody knows. Whoever has it can ask the log again, also after a new opening.
#[derive(Clone, Debug)]
pub struct Claim {
    origin: SegmentRef,
    expectation: AppendExpectation,
    tip: Tip,
    last_commitment: [u8; 32],
}

impl Claim {
    /// Fix the expectation and the last decision's opening from one batch
    /// before sending it. A claim retains no record bodies.
    pub fn for_append(
        origin: SegmentRef, at: Lsn, prior: Tip, records: &[Record], last: &FrameOpening,
    ) -> Option<Self> {
        let FrameHeader::Local(header) = &last.header else { return None };
        let decides = matches!(header.place(), LocalPlace::Decision(_));
        if !decision_log_w35_step::is_claimable(at.0, origin.genesis.base.0, header.segment() == origin.id, decides) {
            return None;
        }
        let last_commitment = Self::signed_commitment(records, last)?;
        let expectation = AppendExpectation::for_records(origin.id, at, records)?;
        let tip = Self::proposed_tip(prior, header, expectation.last(), records.len())?;
        Some(Self { origin, expectation, tip, last_commitment })
    }

    /// The commitment of the last record, where `last` opens that record.
    fn signed_commitment(records: &[Record], last: &FrameOpening) -> Option<[u8; 32]> {
        let signed = last.commitment().ok()?;
        (records.last()?.plain_commit == signed).then_some(signed)
    }

    /// The tip behind `count` decisions, of which the one at `position` is the last and has `header`.
    fn proposed_tip(prior: Tip, header: &LocalHeader, position: Lsn, count: usize) -> Option<Tip> {
        Some(Tip {
            sequence: decision_log_w35_step::sequence_after(prior.sequence, u64::try_from(count).ok()?)?,
            version: header.coordinates().version(position).ok()?,
            ordinal: header.ordinal(),
        })
    }

    pub fn origin(&self) -> &SegmentRef { &self.origin }
    pub fn expectation(&self) -> &AppendExpectation { &self.expectation }
    /// The proposed tip. Only a settled batch establishes that the log holds it.
    pub fn tip(&self) -> Tip { self.tip }

    /// The last signed decision fixes version and ordinal. The segment's
    /// authenticated opening and the position fix the absolute sequence.
    pub fn admitted_tip(&self, batch: &PlainBatch, opening: Tip) -> Option<Tip> {
        let last = self.expectation.last();
        let count = decision_log_w35_step::positions_to(last.0, self.origin.genesis.base.0)?;
        let same = batch.commit(last)? == self.last_commitment;
        decision_log_w35_step::shows_tip(same, opening.sequence, count, self.tip.sequence).then_some(self.tip)
    }
}

/// A terminal database loss supersedes earlier evidence. Coverage describes
/// positions only. It cannot say whether this packet was ever admitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredLoss(Box<LostClaim>);

impl From<Box<LostClaim>> for DeclaredLoss {
    fn from(loss: Box<LostClaim>) -> Self { Self(loss) }
}

impl DeclaredLoss {
    pub fn certificate(&self) -> &LossCertificate { &self.0.certificate }

    /// The durable point reaches the last claimed position. This does not
    /// guarantee a readable restart image or establish the packet identity.
    pub fn covers_positions(&self) -> bool { self.0.covered }
}

impl fmt::Display for DeclaredLoss {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let coverage = if self.covers_positions() { "covers" } else { "falls short of" };
        write!(out, "declared database loss, durable point {coverage} the claimed positions, append outcome undetermined")
    }
}

impl std::error::Error for DeclaredLoss {}

/// What the log says of one barrier. No other value exists, so a timeout is never a failure.
#[derive(Debug)]
pub enum Settled {
    /// Every decision up to the tip is durable.
    Held(Tip),
    /// Nothing of the barrier is in the log, for good.
    Refused(Refusal),
    /// The writer stops. A new opening fixes the outcome, and [`DecisionLog::settle`] then tells it.
    Unknown(Box<Claim>),
    /// The database ended by declared loss. No individual append verdict follows.
    DeclaredLoss(DeclaredLoss),
}

pub type Replay<'a> = dyn FnMut(Decision<'_>) -> io::Result<()> + 'a;

/// One open log with its writer. Every call ends on the caller's thread.
pub trait DecisionLog: Send + Sync {
    /// Identity of this log's birth. It survives checkpoint, erasure of
    /// earlier segments and reopening. Creating another log with the same
    /// database id, key and initial image gives it a different identity.
    fn incarnation(&self) -> [u8; 16];
    /// Refuses once another opening has the log. Every cached answer asks first, and no other opening gets the log while the
    /// guard lives.
    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>>;
    /// The tip that the selected image covers, and the image.
    fn root(&self) -> (Tip, &[u8]);
    /// The tip of the last barrier that held.
    fn tip(&self) -> Tip;
    /// The most bytes that the decisions of one barrier have together.
    fn append_limit(&self) -> usize;
    /// Buffers one decision. A refusal leaves nothing behind.
    fn append(&mut self, decision: Decision<'_>) -> Result<(), Refusal>;
    /// Waits until every buffered decision is durable. All of them are one append.
    fn barrier(&mut self) -> Settled;
    /// The append that stopped this writer, if its outcome is unknown.
    fn unsettled(&self) -> Option<&Claim>;
    /// Asks the log about an append of this or of an earlier opening.
    fn settle(&self, claim: &Claim) -> io::Result<Settled>;
    /// Delivers every decision after the root, in order.
    fn replay(&self, each: &mut Replay<'_>) -> io::Result<()>;
    /// Makes `image` the root at the current tip, and returns once the log signed that everything it replaces is erased. An
    /// error leaves the erasure pending, and the next opening goes on with it.
    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()>;
    /// The newest frame that shows a version was committed, and its tip. It is behind the current tip where the last
    /// decisions made no such frame.
    fn witness(&self) -> io::Result<(Tip, SealedFrame)>;
    /// Whether the log would rather be compacted before it grows further.
    fn compaction_due(&self) -> bool;
}

/// Where a host puts a new log.
pub trait CreateLog {
    /// `image` is the root of the log, and `tip` is what the image covers.
    fn create(self, id: [u8; 16], key: [u8; 32], tip: Tip, image: &[u8]) -> io::Result<Box<dyn DecisionLog>>;
}

/// Where a host keeps a log.
pub trait OpenLog {
    /// Selects the existing image under exclusive ownership. No takeover yet.
    fn open(self, id: [u8; 16], key: [u8; 32]) -> io::Result<impl ReplayLog>;
}

/// The database checks this image before asking the log to fence the old writer.
pub trait ReplayLog {
    type Replayed: ReplayedLog;

    fn root(&self) -> (Tip, &[u8]);
    /// Fix the old end and deliver its suffix once. A failed replay can leave
    /// an empty successor but cannot publish an opening or retire any history.
    fn replay(self, each: &mut Replay<'_>) -> io::Result<Self::Replayed>;
}

/// No append authority until the caller accepts its projection at this tip.
pub trait ReplayedLog {
    fn tip(&self) -> Tip;
    /// Publish the opening and finish pending retirement under the same exclusion.
    fn activate(self) -> io::Result<Box<dyn DecisionLog>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT: Tip = Tip { sequence: 9, version: Version(4), ordinal: 2 };

    #[test]
    fn a_stationary_decision_adds_to_the_ordinal_and_a_new_version_starts_it_again() {
        assert_eq!(AT.after(DecisionKind::Answers, Version(4)), Some(Tip { sequence: 10, version: Version(4), ordinal: 3 }));
        assert_eq!(AT.after(DecisionKind::Submit, Version(5)), Some(Tip { sequence: 10, version: Version(5), ordinal: 0 }));
        assert_eq!(AT.after(DecisionKind::Register, Version(4)).map(|tip| tip.ordinal), Some(3));
        assert_eq!(AT.after(DecisionKind::Register, Version(5)).map(|tip| tip.ordinal), Some(0));
    }

    #[test]
    fn no_kind_takes_a_step_that_is_not_its_own() {
        assert_eq!(AT.after(DecisionKind::Submit, Version(4)), None);
        assert_eq!(AT.after(DecisionKind::Witness, Version(5)), None);
        assert_eq!(AT.after(DecisionKind::Submit, Version(3)), None);
        assert_eq!(Tip { sequence: u64::MAX, ..AT }.after(DecisionKind::Submit, Version(5)), None);
        assert_eq!(Tip { ordinal: u32::MAX, ..AT }.after(DecisionKind::Witness, Version(4)), None);
    }
}
