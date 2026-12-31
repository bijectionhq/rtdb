//! The port between a database that one process owns and the log that keeps its decisions.
//!
//! The port carries whole decisions: what kind of decision it is, the tip that it leaves behind and its bytes. So the log can
//! sign the kind and the place of each frame , and an unknown outcome names exactly what
//! has to be settled. The writer above is passive, and the host supplies the log.
use std::{fmt, io, sync::Arc};

use rtdb_frame_evidence::frame_header::DecisionKind;
use rtdb_storage_encoding::coord::Version;
use rtdb_log::VerifiedAppend;

#[path = "decision_log_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_log_step;
pub use decision_log_step::Tip;

#[cfg(feature = "sim")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod volatile_step;

impl Tip {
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

/// The proposed projection is bound to this installation before the barrier.
#[derive(Clone, Debug)]
pub struct Claim {
    pub(crate) incarnation: [u8; 16],
    pub(crate) packet: Pending,
    pub(crate) tip: Tip,
}

#[derive(Clone, Debug)]
pub(crate) enum Pending {
    Submitted(rtdb_log::Claim),
    /// Dispatch ended before the worker returned its claim. Only a fenced replay can decide it.
    Interrupted { at: rtdb_storage_encoding::coord::Lsn, through: rtdb_storage_encoding::coord::Lsn, generation: rtdb_log::Generation, digest: [u8; 32] },
}

impl Claim {
    pub fn tip(&self) -> Tip { self.tip }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredLoss {
    pub covered: bool,
}

impl DeclaredLoss {
    pub fn covers_positions(&self) -> bool { self.covered }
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
    /// Reads the log's keeper clock and verifies writer ownership in a single
    /// cross-runtime dispatch when supported.
    fn guarded_clock(&self) -> io::Result<Option<rtdb_local_log::ClockReading>> { Ok(None) }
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
    fn witness(&self) -> io::Result<(Tip, VerifiedAppend)>;
    /// Whether the log persists serialized decision bytes. Volatile in-memory
    /// simulation logs discard decision payloads and advance tips directly.
    fn records_bytes(&self) -> bool { true }
    /// Whether the log would rather be compacted before it grows further.
    fn compaction_due(&self) -> bool;
}

/// Zero-thread, zero-crypto in-memory decision log for volatile simulation databases
/// and O(1) CoW forks. Preserves exact tip progression and size-limit enforcement
/// without spawning Logkeeper workers or signing frames.
#[cfg(feature = "sim")]
pub(crate) struct VolatileLog {
    incarnation: [u8; 16],
    root: (Tip, Vec<u8>),
    tip: Tip,
    buffered: Tip,
    append_limit: usize,
    guard: Arc<dyn Send + Sync>,
}

#[cfg(feature = "sim")]
impl VolatileLog {
    pub(crate) fn new(incarnation: [u8; 16], tip: Tip, append_limit: usize) -> Self {
        Self {
            incarnation,
            root: (tip, Vec::new()),
            tip,
            buffered: tip,
            append_limit,
            guard: Arc::new(()),
        }
    }
}

#[cfg(feature = "sim")]
impl DecisionLog for VolatileLog {
    fn incarnation(&self) -> [u8; 16] { self.incarnation }
    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>> { Ok(Arc::clone(&self.guard)) }
    fn root(&self) -> (Tip, &[u8]) { (self.root.0, &self.root.1) }
    fn tip(&self) -> Tip { self.tip }
    fn append_limit(&self) -> usize { self.append_limit }

    fn append(&mut self, decision: Decision<'_>) -> Result<(), Refusal> {
        use volatile_step::Append;
        match volatile_step::append(
            self.buffered, decision.prior(), decision.next(), decision.body().len(), self.append_limit,
        ) {
            Append::Buffer(next) => {
                self.buffered = next;
                Ok(())
            }
            Append::TooLarge { limit } => Err(Refusal::TooLarge { limit }),
            Append::OutOfOrder => Err(Refusal::OutOfOrder),
        }
    }

    fn barrier(&mut self) -> Settled {
        self.tip = self.buffered;
        Settled::Held(self.tip)
    }

    fn unsettled(&self) -> Option<&Claim> { None }

    fn settle(&self, _claim: &Claim) -> io::Result<Settled> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "volatile log has no unsettled claims"))
    }

    fn replay(&self, _each: &mut Replay<'_>) -> io::Result<()> { Ok(()) }

    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> {
        self.root = (self.tip, image.to_vec());
        Ok(())
    }

    fn witness(&self) -> io::Result<(Tip, VerifiedAppend)> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "volatile log has no signed append witness"))
    }

    fn records_bytes(&self) -> bool { false }

    fn compaction_due(&self) -> bool { false }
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

    #[cfg(feature = "sim")]
    #[test]
    fn volatile_refusals_preserve_the_buffered_tip_until_the_barrier() {
        let mut log = VolatileLog::new([0; 16], AT, 2);
        let exact = Decision::new(AT, DecisionKind::Answers, AT.version, b"ab").unwrap();
        let oversized = Decision::new(AT, DecisionKind::Submit, Version(5), b"abc").unwrap();
        let stale = Decision::new(AT, DecisionKind::Submit, Version(5), b"a").unwrap();
        assert_eq!(log.append(exact), Ok(()));
        assert_eq!(log.append(oversized), Err(Refusal::TooLarge { limit: 2 }));
        assert_eq!(log.append(stale), Err(Refusal::OutOfOrder));
        assert_eq!(log.tip(), AT);
        assert!(matches!(log.barrier(), Settled::Held(tip) if tip == exact.next()));
    }

    #[test]
    fn a_new_log_keeps_the_image_version_and_begins_both_counts_at_zero() {
        let version = Version(u64::MAX);
        assert_eq!(Tip::birth(version), Tip { sequence: 0, version, ordinal: 0 });
    }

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
