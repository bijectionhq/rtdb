//! What a frame's public header says to a reader who holds nothing else of the frame.
//!
//! The kinds of header say different things. A genesis has a birth and no time. A continuing frame has at most one
//! time, and the lower bound of an idle Beacon is no commit time. A frame of an embedded database's log has its decision's kind
//! and no time. An extension has a segment and a digest: whoever does not
//! interpret it is refused what it holds, and is never told that it holds nothing. The Verus area is `signed_header`.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use {rtdb_domain::lapse::ClockBounds, logkeeper_contract::{SegmentHeader, SegmentId}};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{commitment::{self, Commitment}, coordinates::{FrameAddress, FrameCoordinates}, idle::IdleRound, local::LocalHeader};
use rtdb_history::lineage::Birth;

#[cfg(verus_keep_ghost)]
use super::{commitment::{named, recorded}, coordinates::has_own_number, decision_kind::DecisionKind, local::LocalPlace};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ContinuingTime {
    Untimed,
    Committed(Timestamp),
    /// A keeper lower bound folded by an idle single-log Beacon.
    Idle(Timestamp),
}

/// Public facts authenticated by the writer's seal.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum FrameHeader {
    Genesis {
        segment: SegmentId,
        birth: Birth,
        coordinates: FrameCoordinates,
        digest: [u8; 32],
    },
    Continuing(ContinuingHeader),
    /// A frame in the log of an embedded database.
    Local(LocalHeader),
    /// The original signed v10 envelope. Its owner interprets the opaque bytes.
    Extension { tag: u8, digest: [u8; 32], bytes: ExtensionBytes },
}

/// An opaque header with the common v10 prefix checked.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct ExtensionBytes {
    pub(super) segment: SegmentId,
    pub(super) encoded: Vec<u8>,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct ContinuingHeader {
    pub segment: SegmentId,
    pub idle_rounds: Vec<IdleRound>,
    pub time: ContinuingTime,
    pub coordinates: FrameCoordinates,
    pub digest: [u8; 32],
    /// Additional evidence attached to an aligned restore or idle Beacon.
    pub commitment: Option<HeaderCommitment>,
}

/// Authenticated widening floor and rolled-over predecessor segment headers
/// attached to an idle Beacon frame (`IDLE_BEACON`).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct IdleEvidence {
    /// Minimum [`rtdb_domain::lapse::ClockBounds`] floor under which the writer
    /// widened the idle Beacon's signed rounds (`stamp.clock_bounds.union(floor)`).
    /// Always validated (`floor.is_valid()`), so a writer can only widen
    /// conservatively and can never shrink any keeper's signed bounds.
    pub floor: ClockBounds,
    /// Membership headers for earlier segments whose unfolded append rounds the
    /// idle Beacon folds.
    pub tail: BTreeMap<SegmentId, SegmentHeader>,
}

/// Additional evidence carried by a continuing frame's public commitment.
pub type HeaderCommitment = Commitment<IdleEvidence>;

#[cfg(verus_keep_ghost)]
verus! {

/// The restore that a commitment names.
pub open spec fn restored(commitment: Option<HeaderCommitment>) -> Option<Seq<u8>> {
    match commitment {
        Some(Commitment::Restore(digest)) => Some(digest@),
        _ => None,
    }
}

impl FrameHeader {
    /// Whether a reader who doesn't interpret extensions may ask what the header holds.
    pub open spec fn readable(self) -> bool {
        !(self is Extension)
    }

    pub open spec fn stands(self) -> Option<FrameCoordinates> {
        match self {
            Self::Genesis { coordinates, .. } => Some(coordinates),
            Self::Continuing(next) => Some(next.coordinates),
            Self::Local(next) => Some(next.line()),
            Self::Extension { .. } => None,
        }
    }

    pub open spec fn time(self) -> ContinuingTime {
        match self {
            Self::Continuing(next) => next.time,
            _ => ContinuingTime::Untimed,
        }
    }

    pub open spec fn evidence(self) -> Option<HeaderCommitment> {
        match self {
            Self::Continuing(next) => next.commitment,
            _ => None,
        }
    }

    pub open spec fn digest_said(self) -> Seq<u8> {
        match self {
            Self::Genesis { digest, .. } => digest@,
            Self::Extension { digest, .. } => digest@,
            Self::Continuing(next) => next.digest@,
            Self::Local(next) => next.hides()@,
        }
    }

    pub closed spec fn on_segment(self) -> SegmentId {
        match self {
            Self::Genesis { segment, .. } => segment,
            Self::Continuing(next) => next.segment,
            Self::Local(next) => next.on_segment(),
            Self::Extension { bytes, .. } => bytes.segment,
        }
    }

    /// The bytes that the owner of an extension interprets.
    pub closed spec fn envelope(self) -> Option<Seq<u8>> {
        match self {
            Self::Extension { bytes, .. } => Some(bytes.encoded@),
            _ => None,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ContinuingHeader {
    /// A continuing header carrying no idle rounds on segment 0, for tests that do not depend on `logkeeper_contract`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.segment.0 == 0,
        out.idle_rounds@.len() == 0,
        out.time == time,
        out.coordinates == coordinates,
        out.digest == digest,
        out.commitment == commitment,
    ))]
    pub fn unsegmented(
        time: ContinuingTime, coordinates: FrameCoordinates, digest: [u8; 32], commitment: Option<HeaderCommitment>,
    ) -> Self {
        Self { segment: SegmentId(0), idle_rounds: Vec::new(), time, coordinates, digest, commitment }
    }

    /// The restore commitment, where the frame is a `Restored` marker's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures recorded(out) == restored(self.commitment)))]
    pub fn restore_digest(&self) -> Option<[u8; 32]> {
        match &self.commitment {
            Some(Commitment::Restore(digest)) => Some(*digest),
            Some(Commitment::IdleTail(_) | Commitment::Decision(_)) | None => None,
        }
    }

    /// The decision commitment, where the frame records a typed decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures recorded(out) == named(self.commitment)))]
    pub fn decision_digest(&self) -> Option<[u8; 32]> {
        commitment::decision(&self.commitment)
    }

    /// Whether the frame commits to neither a restore nor a decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (restored(self.commitment) is None && named(self.commitment) is None),
    ))]
    pub fn idle_only_commitment(&self) -> bool {
        match &self.commitment {
            None | Some(Commitment::IdleTail(_)) => true,
            Some(Commitment::Restore(_) | Commitment::Decision(_)) => false,
        }
    }

    /// The segments before this one whose rounds the Beacon folds, `None` where there is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.commitment matches Some(Commitment::IdleTail(evidence)) && !evidence.tail@.is_empty()),
        out matches Some(tail) ==> (self.commitment matches Some(Commitment::IdleTail(evidence)) && *tail == evidence.tail),
    ))]
    pub(super) fn idle_tail(&self) -> Option<&BTreeMap<SegmentId, SegmentHeader>> {
        match &self.commitment {
            Some(Commitment::IdleTail(evidence)) => if evidence.tail.is_empty() { None } else { Some(&evidence.tail) },
            _ => None,
        }
    }

    /// Authenticated widening floor recorded on an idle Beacon header, defaulting
    /// to [`rtdb_domain::lapse::ClockBounds::EXACT`] when absent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.commitment {
            Some(Commitment::IdleTail(evidence)) => evidence.floor,
            _ => ClockBounds::EXACT,
        },
    ))]
    pub fn idle_floor(&self) -> ClockBounds {
        match &self.commitment {
            Some(Commitment::IdleTail(evidence)) => evidence.floor,
            _ => ClockBounds::EXACT,
        }
    }

    /// The commit time. The lower bound of an idle Beacon is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(time) ==> self.time == ContinuingTime::Committed(time),
        out is None ==> !(self.time is Committed),
    ))]
    pub fn system_time(&self) -> Option<Timestamp> {
        match self.time {
            ContinuingTime::Committed(time) => Some(time),
            ContinuingTime::Untimed | ContinuingTime::Idle(_) => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameHeader {
    /// A header that only its owner interprets, by the bytes that were read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.readable(), out.envelope() == Some(encoded@), out.on_segment() == segment, out.digest_said() == digest@,
    ))]
    pub(super) fn extension(tag: u8, segment: SegmentId, digest: [u8; 32], encoded: Vec<u8>) -> Self {
        Self::Extension { tag, digest, bytes: ExtensionBytes { segment, encoded } }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Genesis)))]
    pub fn is_genesis(&self) -> bool {
        matches!(self, Self::Genesis { .. })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (birth_only ==> self is Genesis)))]
    pub(crate) fn admits_opening(&self, birth_only: bool) -> bool {
        !birth_only || self.is_genesis()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (local == (self is Local))))]
    pub(crate) fn matches_cell(&self, local: bool) -> bool {
        matches!(self, Self::Local(_)) == local
    }

    /// Whether this opening requires the frame extension's interpreter.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.readable()))]
    pub fn requires_extension(&self) -> bool {
        matches!(self, Self::Extension { .. })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == !self.readable(),
        out matches Some(bytes) ==> self.envelope() == Some(bytes@),
    ))]
    pub fn extension_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Extension { bytes, .. } => Some(bytes.encoded.as_slice()),
            Self::Genesis { .. } | Self::Continuing(_) | Self::Local(_) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (match *self { Self::Genesis { birth, .. } => Some(birth), _ => None }),
    ))]
    pub fn birth(&self) -> Option<Birth> {
        match self {
            Self::Genesis { birth, .. } => Some(*birth),
            Self::Continuing(_) | Self::Local(_) | Self::Extension { .. } => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.readable(),
        out matches Ok(coordinates) ==> self.stands() == Some(coordinates),
    ))]
    pub fn coordinates(&self) -> Result<FrameCoordinates> {
        match self {
            Self::Genesis { coordinates, .. } => Ok(*coordinates),
            Self::Continuing(header) => Ok(header.coordinates),
            Self::Local(header) => Ok(header.coordinates()),
            Self::Extension { .. } => Err(super::extension_unsupported()),
        }
    }

    /// The appended payload must name this opening at the requested database and position.
    /// Only the extension interpreter can check an opaque header's version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (database == expected && position == at.0 && same_opening
            && (!self.readable() || (self.stands() matches Some(line)
                && line.versioned(at) && version == at.0 + line.offset))),
    ))]
    pub(crate) fn payload_step(
        &self, database: u128, expected: u128, position: u64, at: Lsn, same_opening: bool, version: u64,
    ) -> bool {
        if database != expected || position != at.0 || !same_opening { return false; }
        if self.requires_extension() { return true; }
        let Ok(line) = self.coordinates() else { return false; };
        let Ok(mapped) = line.version(at) else { return false; };
        mapped.0 == version
    }

    /// Whether the frame shows that the version it stands at was committed. In a hosted log every frame has a version of its
    /// own. In the log of an embedded database a stationary decision stands at a version that another frame made.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> self.readable(),
        self matches Self::Local(next) ==> out == (next.at_place() is Opening
            || next.at_place() == LocalPlace::Decision(DecisionKind::Submit)),
    ))]
    pub fn witnesses_version(&self) -> bool {
        match self {
            Self::Genesis { .. } | Self::Continuing(_) => true,
            Self::Local(header) => header.witnesses_version(),
            Self::Extension { .. } => false,
        }
    }

    /// What the frame at `at` binds besides its database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (self.stands() matches Some(line) && line.versioned(at) && has_own_number(line.stream)),
        out matches Ok(address) ==> (self.stands() matches Some(line) && line.names(at, address)),
    ))]
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        match self.coordinates() {
            Ok(coordinates) => coordinates.address(at),
            Err(refusal) => Err(refusal),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (match *self {
            Self::Genesis { digest, .. } => digest,
            Self::Extension { digest, .. } => digest,
            Self::Continuing(next) => next.digest,
            Self::Local(next) => next.hides(),
        }),
    ))]
    pub fn digest(&self) -> [u8; 32] {
        match self {
            Self::Genesis { digest, .. } => *digest,
            Self::Extension { digest, .. } => *digest,
            Self::Continuing(header) => header.digest,
            Self::Local(header) => header.digest(),
        }
    }

    /// The commitment to the typed decision that the frame records. An extension has none a reader may rely on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures recorded(out) == named(self.evidence())))]
    pub fn decision_digest(&self) -> Option<[u8; 32]> {
        match self {
            Self::Continuing(header) => header.decision_digest(),
            Self::Genesis { .. } | Self::Local(_) | Self::Extension { .. } => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.readable(),
        out matches Ok(digest) ==> recorded(digest) == restored(self.evidence()),
    ))]
    pub fn restore_digest(&self) -> Result<Option<[u8; 32]>> {
        match self {
            Self::Genesis { .. } | Self::Local(_) => Ok(None),
            Self::Continuing(header) => Ok(header.restore_digest()),
            Self::Extension { .. } => Err(super::extension_unsupported()),
        }
    }

    /// The committed time opened by a continuing frame's header.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.readable(),
        out matches Ok(Some(time)) ==> self.time() == ContinuingTime::Committed(time),
        out matches Ok(None) ==> !(self.time() is Committed),
    ))]
    pub fn system_time(&self) -> Result<Option<Timestamp>> {
        match self {
            Self::Genesis { .. } | Self::Local(_) => Ok(None),
            Self::Continuing(header) => Ok(header.system_time()),
            Self::Extension { .. } => Err(super::extension_unsupported()),
        }
    }

    /// The lower bound authenticated by a committed single-log idle Beacon.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(time) ==> self.time() == ContinuingTime::Idle(time),
        out is None ==> !(self.time() is Idle),
    ))]
    pub fn idle_witness(&self) -> Option<Timestamp> {
        let Self::Continuing(header) = self else { return None; };
        match header.time {
            ContinuingTime::Idle(time) => Some(time),
            ContinuingTime::Untimed | ContinuingTime::Committed(_) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on_segment()))]
    pub fn segment(&self) -> SegmentId {
        match self {
            Self::Genesis { segment, .. } => *segment,
            Self::Continuing(next) => next.segment,
            Self::Local(next) => next.segment(),
            Self::Extension { bytes, .. } => bytes.segment,
        }
    }

    /// Authenticated widening floor recorded on an idle Beacon header, or `None`
    /// for non-idle headers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.time() is Idle),
        out matches Some(floor) ==> floor == match self.evidence() {
            Some(Commitment::IdleTail(evidence)) => evidence.floor,
            _ => ClockBounds::EXACT,
        },
    ))]
    pub fn idle_floor(&self) -> Option<ClockBounds> {
        let Self::Continuing(header) = self else { return None; };
        match header.time {
            ContinuingTime::Idle(_) => Some(header.idle_floor()),
            ContinuingTime::Untimed | ContinuingTime::Committed(_) => None,
        }
    }
}
