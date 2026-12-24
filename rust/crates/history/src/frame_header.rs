//! Public metadata authenticated by the log writer's batch seal.

use sha2::{Digest as _, Sha256};
use logkeeper_contract::{BatchSeal, EvidenceVerifier, IdentityVerifier, Lsn, PlainCommitmentPath, SegmentGenesis, SegmentHeader, SegmentId};
use std::collections::{BTreeMap, BTreeSet};
use crate::lineage::Birth;
use crate::fork_filter::ForkFilter;
use rtdb_value::{error::{Anomaly, Result}, coord::{DatabaseId, Version}, timestamp::Timestamp};

/// Aligned header fields supplied by the appender before committing to the payload.
pub enum HeaderInput<'a> {
    Genesis { birth: Birth, filter: Option<&'a ForkFilter> },
    Idle {
        time: Timestamp,
        floor: logkeeper_contract::ClockBounds,
        rounds: Vec<IdleRound>,
        tail: BTreeMap<SegmentId, SegmentHeader>,
    },
    /// `decision` commits a typed decision's recorded outcome ([`HeaderCommitment::Decision`]).
    Continuing { time: ContinuingTime, decision: Option<[u8; 32]> },
    Restored { fields: RestoredControlFields },
}

mod restored;
pub use restored::RestoredControlFields;

impl RestoredControlFields {
    /// A compact marker followed by the physical slot, previous version
    /// and commit instant. The compact marker fixes the total length.
    pub fn encode_canonical(&self) -> Result<Vec<u8>> {
        self.write().ok_or_else(malformed)
    }

    /// Rejects extra bytes and any opening with an invalid control field.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self> {
        Self::read(bytes).ok_or_else(malformed)
    }
}

const RESTORED_OPENING_VERSION: u8 = 4;

/// Keyless opening of a `Record::Restored` through `FrameHeader.restore_digest`.
/// The compact marker binds both logical endpoints and the optional data time.
/// The suffix binds the physical slot, previous marker and commit time.
/// Only the domain-separated sub-salt `salt_r` leaves the protected record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredRecordOpening {
    pub fields: RestoredControlFields,
    pub salt: [u8; 32],
}

impl RestoredRecordOpening {
    pub fn plaintext(&self) -> Result<Vec<u8>> {
        self.fields.encode_canonical()
    }

    pub fn from_plaintext(salt: [u8; 32], plaintext: &[u8]) -> Result<Self> {
        let fields = RestoredControlFields::decode_canonical(plaintext)?;
        Ok(Self { fields, salt })
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        restore_digest(&self.salt, &self.fields)
    }

    /// Checks the opening against an authenticated restore commitment.
    pub fn verifies_digest(&self, digest: [u8; 32]) -> Result<bool> {
        Ok(self.fields.valid() && self.digest()? == digest)
    }

    pub fn verifies_commitment(&self, commitment: &crate::frame_facts::RestoreCommitment) -> Result<bool> {
        Ok(commitment.at == self.fields.marker_position && commitment.version == self.fields.marker_version
            && self.verifies_digest(commitment.digest)?)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let canonical = self.fields.encode_canonical()?;
        let mut bytes = Vec::with_capacity(1 + 32 + canonical.len());
        bytes.push(RESTORED_OPENING_VERSION);
        bytes.extend_from_slice(&self.salt);
        bytes.extend_from_slice(&canonical);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut cursor = bytes.strip_prefix(&[RESTORED_OPENING_VERSION]).ok_or_else(malformed)?;
        let salt = take(&mut cursor)?;
        Self::from_plaintext(salt, cursor)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuingTime {
    Untimed,
    Committed(Timestamp),
    /// A keeper lower bound folded by an idle single-log Beacon.
    Idle(Timestamp),
}

/// The stream a frame belongs to (SHARD-v1 §1, V9).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FrameStream {
    /// Home's stream, whose authority is the writer epoch its entry carries: the only stream at N = 1.
    #[default]
    Home,
    /// Another shard's stream, with the `(shard, epoch, home epoch)` its grant named.
    Shard { shard: std::num::NonZeroU32, epoch: u64, home_epoch: u64 },
    /// The placement-control stream of a home prepared for a split.
    Control,
}

impl FrameStream {
    /// The reserved stream ordinal of placement control, outside the shard ID space.
    pub const CONTROL_ORDINAL: u32 = u32::MAX;

    /// The stream's ordinal in a frame address.
    pub fn ordinal(self) -> u32 {
        match self {
            Self::Home => 0,
            Self::Control => Self::CONTROL_ORDINAL,
            Self::Shard { shard, .. } => shard.get(),
        }
    }
}

mod placement;
mod plain_commitment;
mod version_line;
pub(crate) use placement::open_receipt;
pub(crate) use version_line::alignment;

fn unmapped_version() -> Anomaly {
    Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A log position's version is outside the version range")
}

/// Where a frame sits on its database's version line (SHARD-v1 §3 step 4, §11 F2): its stream, its version as an
/// offset from its own log position, and its ordinal among its stream's frames at that version.
/// The header elides each one while it holds its N = 1 value, so a database that never split writes none.
///
/// The offset is signed. In aligned mode it is the stream's constant `d ≥ 0`. In stage 1 home appends every shard's
/// frames to its one log in arrival order, and versions increase only along each stream (V1), so a frame granted early
/// and appended late lands above its version and its offset is negative.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameCoordinates {
    pub stream: FrameStream,
    /// `version − lsn`.
    pub offset: i64,
    pub ordinal: u32,
}

impl FrameCoordinates {
    /// Home's frame in a stream whose versions are the log positions plus `offset`: in that aligned stream every frame
    /// has a version of its own, so its ordinal is 0.
    pub fn aligned(offset: i64) -> Self {
        Self { stream: FrameStream::Home, offset, ordinal: 0 }
    }

    /// Home's alignment at an authenticated predecessor cut.
    pub fn aligned_at(at: Lsn, version: Version) -> Result<Self> {
        version_line::alignment(at.0, version.0).map(Self::aligned)
            .ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "The predecessor cut is outside the aligned frame offset range"))
    }

    /// The coordinates that a one-stream replay can use as its own alignment.
    pub fn require_aligned(self) -> Result<Self> {
        if self.offset >= 0 && self == Self::aligned(self.offset) {
            return Ok(self);
        }
        Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, format!(
            "A frame of stream {} at ordinal {} and offset {} is not supported at N = 1",
            self.stream.ordinal(), self.ordinal, self.offset,
        )))
    }

    /// The version of the frame at its log position.
    pub fn version(&self, at: Lsn) -> Result<Version> {
        version_line::version(at.0, self.offset).map(Version).ok_or_else(unmapped_version)
    }

    /// The log position of a version at this frame's offset.
    pub fn lsn(&self, version: Version) -> Option<Lsn> {
        version_line::position(version.0, self.offset).map(Lsn)
    }

    /// Does this frame name a strictly earlier cut at the supplied version?
    pub fn earlier_cut(&self, publication: Lsn, through: Lsn, frontier: Version) -> Result<bool> {
        version_line::earlier_cut(publication.0, through.0, frontier.0, self.offset).ok_or_else(unmapped_version)
    }

    pub fn own_lsn(&self, version: Version) -> Result<Lsn> {
        self.lsn(version).ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A version names no record of this stream"))
    }

    pub fn check_aligned(&self, at: Lsn, version: Version) -> Result<()> {
        if self.version(at).is_ok_and(|at_version| at_version == version) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::STREAM_MISALIGNED, format!(
            "The record at log position {} holds version {}, not the one at the stream's offset {}",
            at.0, version.0, self.offset,
        )))
    }

    /// What the frame at its log position binds besides its database.
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        let version = self.version(at).map_err(|_| malformed())?;
        if matches!(self.stream, FrameStream::Shard { shard, .. } if shard.get() == FrameStream::CONTROL_ORDINAL) {
            return Err(malformed());
        }
        Ok(FrameAddress { stream: self.stream.ordinal(), version, ordinal: self.ordinal })
    }
}

/// What a frame's associated data and its keyring unit name bind besides its database (SHARD-v1 §3 step 4, §11 F3).
/// It never names the frame's log position.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FrameAddress {
    pub stream: u32,
    pub version: Version,
    pub ordinal: u32,
}

impl FrameAddress {
    /// Home's frame at `at` on a line whose versions are its log positions, as in a new database and every fork of one. A
    /// child of a line that an import began starts above its log position, so a birth takes its address from its root.
    #[allow(clippy::expect_used, reason = "The default coordinates name Home at offset zero, which gives every log position its own number as version.")]
    pub fn birth(at: Lsn) -> Self {
        FrameCoordinates::default().address(at).expect("A zero offset fits every log position")
    }
}

const HEADER_VERSION: u8 = 10;

const PLAIN_HEADER: &[u8] = b"rtdb/plain-header/v1\0";
const PLAIN_COMMIT: &[u8] = b"rtdb/plain-commit/v1\0";
const _: () = assert!(rtdb_value::framing::apart(PLAIN_HEADER, PLAIN_COMMIT));

/// The most bytes a continuing frame header encodes to ([`FrameHeader::encode`]): the header version, the variant and the
/// hiding digest (1 + 1 + 32), the tag byte (1), a time (8), an offset (8), a shard stream's shard, epoch and home
/// epoch (4 + 8 + 8), an ordinal (4), and a restore, decision or control commitment (1 + 32;
/// no two coexist, and a control
/// commitment's kind rides in its tag byte, R79 §3.1), each counted whether or not the others can occur with it.
const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + 8 + (4 + 8 + 8) + 4 + (1 + 32);
/// Retained evidence keeps this header and the record leaf, never the body. `RTDB.Writer.LogHeadroom.openingBytes` is this
/// limit for every client record, whatever its submit holds.
const _: () = assert!(32 + CONTINUING_FRAME_HEADER_MAX_BYTES <= 160);
/// Genesis uses the same fixed prefix and coordinates, with a canonical birth in place of time and restore or control commitment.
const GENESIS_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + (4 + 8 + 8) + 4 + Birth::MAX_CANONICAL_BYTES;
pub const FRAME_HEADER_MAX_BYTES: usize = if GENESIS_FRAME_HEADER_MAX_BYTES > CONTINUING_FRAME_HEADER_MAX_BYTES {
    GENESIS_FRAME_HEADER_MAX_BYTES
} else {
    CONTINUING_FRAME_HEADER_MAX_BYTES
};

/// The magic, the opened frame's stored length, the opening length, and the record leaf.
const FRAME_ENVELOPE_MAX_BYTES: usize = 12 + 4 + 4 + 32;
/// The most a continuing frame can add to its payload, including the opened representation.
pub const CONTINUING_FRAME_OVERHEAD_MAX: usize = FRAME_ENVELOPE_MAX_BYTES + CONTINUING_FRAME_HEADER_MAX_BYTES;
/// The most any frame can add to its payload, including the opened representation and genesis birth evidence.
pub const FRAME_OVERHEAD_MAX: usize = FRAME_ENVELOPE_MAX_BYTES + FRAME_HEADER_MAX_BYTES;
const GENESIS: u8 = 0;
const CONTINUING: u8 = 1;
const IDLE_BEACON: u8 = 0x40;
const HEADER_RESTORE: u8 = 2;
const HEADER_DECISION: u8 = 4;
/// R79 §3.1: `HEADER_CONTROL`, variant 3 of the commitment that follows the coordinates. Its low nibble is 3, and its high
/// nibble names the control kind, so a control commitment is as long as a restore commitment.
const HEADER_CONTROL: u8 = 3;
const CONTROL_MARK: u8 = 0x10 | HEADER_CONTROL;
const CONTROL_XACT: u8 = 0x20 | HEADER_CONTROL;
/// R79 §3.1: bit 0x80 of the variant byte.
/// It marks versioned Home frames from the first `Place`, every Control frame, and every frame of a non-home owner's own database.
/// Only the continuing variant carries it: a genesis is never placed.
const PLACED: u8 = 0x80;
const TIME: u8 = 0x03;
// Coordinate bit 0x04 is reserved (former custody commitment).
/// R87 §2.10.6: the stream discriminator in the coordinate tag, separate from the R79 commitment kind.
const CONTROL: u8 = 0x08;
const OFFSET: u8 = 0x10;
const SHARD: u8 = 0x20;
const ORDINAL: u8 = 0x40;
/// With [`OFFSET`]: the offset is negative and its bytes are its magnitude.
const NEGATIVE: u8 = 0x80;

/// Public facts authenticated by the writer's seal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameHeader {
    Genesis {
        segment: SegmentId,
        birth: Birth,
        coordinates: FrameCoordinates,
        digest: [u8; 32],
    },
    Continuing(ContinuingHeader),
    /// The original signed v10 envelope. Its owner interprets the opaque bytes.
    Extension { tag: u8, digest: [u8; 32], bytes: ExtensionBytes },
}

/// An opaque header with the common v10 prefix checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionBytes {
    segment: SegmentId,
    encoded: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuingHeader {
    pub segment: SegmentId,
    pub idle_rounds: Vec<IdleRound>,
    pub time: ContinuingTime,
    pub coordinates: FrameCoordinates,
    pub digest: [u8; 32],
    /// Additional evidence attached to an aligned restore or idle Beacon.
    pub commitment: Option<HeaderCommitment>,
}

mod idle;
pub use idle::{IdleRound, RoundJudge};

/// Authenticated widening floor and rolled-over predecessor segment headers
/// attached to an idle Beacon frame (`IDLE_BEACON`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleEvidence {
    /// Minimum [`logkeeper_contract::ClockBounds`] floor under which the writer
    /// widened the idle Beacon's signed rounds (`stamp.clock_bounds.union(floor)`).
    /// Always validated (`floor.is_valid()`), so a writer can only widen
    /// conservatively and can never shrink any keeper's signed bounds.
    pub floor: logkeeper_contract::ClockBounds,
    /// Membership headers for earlier segments whose unfolded append rounds the
    /// idle Beacon folds.
    pub tail: BTreeMap<SegmentId, SegmentHeader>,
}

pub mod commitment;

/// Additional evidence carried by a continuing frame's public commitment.
pub type HeaderCommitment = commitment::Commitment<IdleEvidence>;

impl HeaderCommitment {
    pub fn idle_tail(tail: BTreeMap<SegmentId, SegmentHeader>) -> Option<Self> {
        Self::idle(logkeeper_contract::ClockBounds::EXACT, tail)
    }

    pub fn idle(
        floor: logkeeper_contract::ClockBounds,
        tail: BTreeMap<SegmentId, SegmentHeader>,
    ) -> Option<Self> {
        (floor != logkeeper_contract::ClockBounds::EXACT || !tail.is_empty())
            .then_some(Self::IdleTail(IdleEvidence { floor, tail }))
    }
}

mod control;
pub use control::{ControlCommitment, ControlKind, mark_fold_digest, xact_control_digest};

impl ContinuingHeader {
    /// The restore commitment, where the frame is a `Restored` marker's.
    pub fn restore_digest(&self) -> Option<[u8; 32]> {
        match &self.commitment {
            Some(HeaderCommitment::Restore(digest)) => Some(*digest),
            Some(HeaderCommitment::IdleTail(_) | HeaderCommitment::Decision(_)) | None => None,
        }
    }

    /// The decision commitment, where the frame records a typed decision.
    pub fn decision_digest(&self) -> Option<[u8; 32]> {
        commitment::decision(&self.commitment)
    }

    pub fn idle_only_commitment(&self) -> bool {
        matches!(&self.commitment, None | Some(HeaderCommitment::IdleTail(_)))
    }

    fn idle_tail(&self) -> Option<&BTreeMap<SegmentId, SegmentHeader>> {
        match &self.commitment {
            Some(HeaderCommitment::IdleTail(evidence)) if !evidence.tail.is_empty() => Some(&evidence.tail),
            _ => None,
        }
    }

    /// Authenticated widening floor recorded on an idle Beacon header, defaulting
    /// to [`logkeeper_contract::ClockBounds::EXACT`] when absent.
    pub fn idle_floor(&self) -> logkeeper_contract::ClockBounds {
        match &self.commitment {
            Some(HeaderCommitment::IdleTail(evidence)) => evidence.floor,
            _ => logkeeper_contract::ClockBounds::EXACT,
        }
    }

    pub fn system_time(&self) -> Option<Timestamp> {
        match self.time {
            ContinuingTime::Committed(time) => Some(time),
            ContinuingTime::Untimed | ContinuingTime::Idle(_) => None,
        }
    }
}

/// Single pure derivation of an idle Beacon's authenticated X-7 widened lower
/// bound from its committed signed rounds (`[unfolded_appends..., fresh]`) and
/// durable widening `floor`.
///
/// Every round (`fresh` and each unfolded append round, including rolled-over
/// predecessor tail segments) is verified against its segment header and
/// `judge`, and each keeper reading is widened by
/// `stamp.clock_bounds.union(floor)` (never shrinking any keeper's signed
/// bounds). Neither process state nor node deployment configuration participates
/// in the derivation during verification or replay, so writer sealing, log
/// reopen/replay, and offline certificate verification derive the exact same
/// [`logkeeper_contract::SafeLowerBound`].
///
/// The writer that seals a Beacon judges its rounds as fresh evidence, and a reader of the frame as kept evidence.
/// `judge` says which.
pub fn derive_idle_witness(
    genesis: &SegmentHeader,
    tail: Option<&BTreeMap<SegmentId, SegmentHeader>>,
    rounds: &[IdleRound],
    at: Lsn,
    judge: RoundJudge<'_>,
    floor: logkeeper_contract::ClockBounds,
) -> Option<logkeeper_contract::SafeLowerBound> {
    if !floor.is_valid() {
        return None;
    }
    let (fresh, appends) = rounds.split_last()?;
    if !fresh.check(genesis, at, judge)
        || !appends.is_sorted_by(|earlier, later| earlier.through < later.through)
    {
        return None;
    }
    let fresh_bound = judge.asked_bound(&fresh.stamps, genesis, floor)?;
    let mut proven_lo = fresh_bound.as_micros();
    let mut union_bounds = fresh_bound.clock_bounds();
    let mut referenced_older = BTreeSet::new();
    for round in appends {
        let segment = round.stamps.segment;
        let header = if segment == genesis.id() {
            Some(genesis)
        } else {
            referenced_older.insert(segment);
            tail.and_then(|tail| tail.get(&segment))
        }?;
        if !round.check_append(genesis, header, at, judge) {
            return None;
        }
        let append_bound = judge.append_bound(&round.stamps, header, floor).ok()?;
        proven_lo = proven_lo.max(append_bound.as_micros());
        union_bounds = union_bounds.union(append_bound.clock_bounds())?;
    }
    if !referenced_older
        .into_iter()
        .eq(tail.into_iter().flat_map(|t| t.keys().copied()))
    {
        return None;
    }
    if proven_lo >= i64::MAX - 1 {
        return None;
    }
    logkeeper_contract::SafeLowerBound::from_widened(proven_lo, union_bounds)
}

impl FrameHeader {
    pub fn is_genesis(&self) -> bool {
        matches!(self, Self::Genesis { .. })
    }

    /// Whether this opening requires the frame extension's interpreter.
    pub fn requires_extension(&self) -> bool {
        matches!(self, Self::Extension { .. })
    }

    pub fn extension_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Extension { bytes, .. } => Some(&bytes.encoded),
            Self::Genesis { .. } | Self::Continuing(_) => None,
        }
    }

    /// Shortest encoded `FrameHeader::Continuing` (version, variant, hiding digest, zero flags).
    pub const MIN_CONTINUING_BYTES: usize = 1 + 1 + 16 + 32 + 1;
    /// Shortest encoded `FrameHeader::Genesis` (fixed continuing prefix plus minimal canonical `Birth`).
    pub const MIN_GENESIS_BYTES: usize = Self::MIN_CONTINUING_BYTES + Birth::MIN_CANONICAL_BYTES;

    pub fn birth(&self) -> Option<Birth> {
        match self {
            Self::Genesis { birth, .. } => Some(*birth),
            Self::Continuing(_) | Self::Extension { .. } => None,
        }
    }

    pub fn coordinates(&self) -> Result<FrameCoordinates> {
        Ok(match self {
            Self::Genesis { coordinates, .. } => *coordinates,
            Self::Continuing(header) => header.coordinates,
            Self::Extension { .. } => return Err(extension_unsupported()),
        })
    }

    pub fn digest(&self) -> [u8; 32] {
        match self {
            Self::Genesis { digest, .. } | Self::Extension { digest, .. } => *digest,
            Self::Continuing(header) => header.digest,
        }
    }

    /// The commitment to the typed decision that the frame records. An extension has none a reader may rely on.
    pub fn decision_digest(&self) -> Option<[u8; 32]> {
        match self {
            Self::Continuing(header) => header.decision_digest(),
            Self::Genesis { .. } | Self::Extension { .. } => None,
        }
    }

    pub fn restore_digest(&self) -> Result<Option<[u8; 32]>> {
        Ok(match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.restore_digest(),
            Self::Extension { .. } => return Err(extension_unsupported()),
        })
    }

    /// The committed time opened by a continuing frame's header.
    pub fn system_time(&self) -> Result<Option<Timestamp>> {
        Ok(match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.system_time(),
            Self::Extension { .. } => return Err(extension_unsupported()),
        })
    }

    /// The lower bound authenticated by a committed single-log idle Beacon.
    pub fn idle_witness(&self) -> Option<Timestamp> {
        match self {
            Self::Continuing(ContinuingHeader { time: ContinuingTime::Idle(time), .. }) => Some(*time),
            _ => None,
        }
    }

    pub fn segment(&self) -> SegmentId {
        match self {
            Self::Genesis { segment, .. } => *segment,
            Self::Continuing(next) => next.segment,
            Self::Extension { bytes, .. } => bytes.segment,
        }
    }

    pub fn idle_rounds(&self) -> &[IdleRound] {
        match self {
            Self::Continuing(next) => &next.idle_rounds,
            Self::Genesis { .. } | Self::Extension { .. } => &[],
        }
    }

    /// Componentwise union of the authenticated widening floor and every
    /// keeper-signed [`logkeeper_contract::ClockBounds`] across
    /// [`Self::idle_rounds`], or `None` if no idle rounds or invalid bounds
    /// are present.
    pub fn idle_rounds_clock_bounds(&self) -> Option<logkeeper_contract::ClockBounds> {
        let Self::Continuing(next) = self else { return None };
        let floor = next.idle_floor();
        if !floor.is_valid() {
            return None;
        }
        let mut bounds: Vec<logkeeper_contract::ClockBounds> = self
            .idle_rounds()
            .iter()
            .flat_map(|round| round.stamps.stamps.iter().map(|stamp| stamp.clock_bounds))
            .collect();
        if bounds.is_empty() {
            return None;
        }
        bounds.push(floor);
        logkeeper_contract::ClockBounds::union_all(&bounds)
    }

    /// Authenticated widening floor recorded on an idle Beacon header, or `None`
    /// for non-idle headers.
    pub fn idle_floor(&self) -> Option<logkeeper_contract::ClockBounds> {
        match self {
            Self::Continuing(next) if matches!(next.time, ContinuingTime::Idle(_)) => Some(next.idle_floor()),
            _ => None,
        }
    }

    /// Verifies an idle Beacon header's signed rounds under its durable widening
    /// floor (`stamp.clock_bounds.union(floor)`) and checks that
    /// `ContinuingTime::Idle` equals the exact derived lower bound.
    /// The witness of a stored frame. Kept evidence.
    pub fn checked_idle_witness(&self, genesis: &SegmentHeader, at: Lsn, verifier: &dyn EvidenceVerifier) -> Option<Timestamp> {
        self.checked_idle_witness_bound(genesis, at, verifier).map(|bound| Timestamp(bound.as_micros()))
    }

    /// Verifies an idle Beacon header's signed rounds under its durable widening
    /// floor and returns its authenticated [`logkeeper_contract::SafeLowerBound`]
    /// (carrying the union of the signed keeper bounds and widening floor) iff
    /// `ContinuingTime::Idle` equals the exact derived lower bound from
    /// [`derive_idle_witness`]. Kept evidence.
    pub fn checked_idle_witness_bound(
        &self,
        genesis: &SegmentHeader,
        at: Lsn,
        verifier: &dyn EvidenceVerifier,
    ) -> Option<logkeeper_contract::SafeLowerBound> {
        self.judged_idle_witness(genesis, at, RoundJudge::Kept(verifier))
    }

    /// [`Self::checked_idle_witness_bound`] for the writer that seals this header now. Fresh evidence.
    pub fn sealed_idle_witness(
        &self, genesis: &SegmentHeader, at: Lsn, verifier: &dyn IdentityVerifier,
    ) -> Option<logkeeper_contract::SafeLowerBound> {
        self.judged_idle_witness(genesis, at, RoundJudge::Fresh(verifier))
    }

    /// The rule of both.
    fn judged_idle_witness(
        &self, genesis: &SegmentHeader, at: Lsn, judge: RoundJudge<'_>,
    ) -> Option<logkeeper_contract::SafeLowerBound> {
        let Self::Continuing(next) = self else { return None };
        let lo = self.idle_witness()?;
        if self.segment() != genesis.id() {
            return None;
        }
        let proven = derive_idle_witness(genesis, next.idle_tail(), self.idle_rounds(), at, judge, next.idle_floor())?;
        (proven.as_micros() == lo.0).then_some(proven)
    }

    /// The version, header variant and hiding digest precede the time and coordinate flags.
    /// Present times and coordinates follow the flags, then any birth or control commitment.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![HEADER_VERSION];
        let (time, commitment) = match self {
            Self::Extension { tag, digest, bytes: ExtensionBytes { encoded, .. } } => {
                if encoded.get(1) != Some(tag) || encoded.get(18..50) != Some(digest.as_slice()) {
                    return Err(malformed());
                }
                return Ok(encoded.clone());
            }
            Self::Genesis { .. } => {
                bytes.push(GENESIS);
                (ContinuingTime::Untimed, None)
            }
            Self::Continuing(header) => {
                let variant = match header.time {
                    ContinuingTime::Idle(time)
                        if header.idle_only_commitment()
                            && header.idle_floor().is_valid()
                            && !header.idle_rounds.is_empty()
                            && time < Timestamp(i64::MAX - 1) =>
                        CONTINUING | IDLE_BEACON,
                    ContinuingTime::Idle(_) => return Err(malformed()),
                    _ if !header.idle_rounds.is_empty()
                        || matches!(header.commitment, Some(HeaderCommitment::IdleTail(_))) =>
                        return Err(malformed()),
                    _ => CONTINUING,
                };
                bytes.push(variant);
                (header.time, header.commitment.as_ref())
            }
        };
        bytes.extend(self.segment().0.to_be_bytes());
        bytes.extend(self.digest());
        let offset = self.coordinates()?.require_aligned()?.offset;
        let mut tag = match time {
            ContinuingTime::Untimed => 0,
            ContinuingTime::Committed(_) | ContinuingTime::Idle(_) => 1,
        };
        if offset != 0 { tag |= OFFSET; }
        bytes.push(tag);
        if let ContinuingTime::Committed(time) | ContinuingTime::Idle(time) = time {
            bytes.extend(time.0.to_be_bytes());
        }
        if offset != 0 { bytes.extend(offset.unsigned_abs().to_be_bytes()); }
        if let Self::Continuing(next) = self
            && matches!(time, ContinuingTime::Idle(_))
        {
            idle::encode(&mut bytes, next.segment, next.idle_floor(), next.idle_tail(), &next.idle_rounds)?;
            return Ok(bytes);
        }
        match commitment {
            None => {}
            Some(HeaderCommitment::Restore(digest)) => {
                if time != ContinuingTime::Untimed {
                    return Err(malformed());
                }
                bytes.push(HEADER_RESTORE);
                bytes.extend_from_slice(digest);
                return Ok(bytes);
            }
            Some(HeaderCommitment::Decision(digest)) => {
                if !matches!(time, ContinuingTime::Committed(_)) {
                    return Err(malformed());
                }
                bytes.push(HEADER_DECISION);
                bytes.extend_from_slice(digest);
                return Ok(bytes);
            }
            Some(HeaderCommitment::IdleTail(_)) => return Err(malformed()),
        }
        if let Some(birth) = self.birth() {
            if let Birth::Created { database, writer_epoch, .. } = birth
                && (database == DatabaseId::default() || writer_epoch.0 == 0)
            {
                return Err(malformed());
            }
            bytes.extend(birth.canonical_bytes());
        }
        Ok(bytes)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let mut bytes = encoded.strip_prefix(&[HEADER_VERSION]).ok_or_else(malformed)?;
        let [variant] = take(&mut bytes)?;
        let (continuing, placed, idle) = match variant {
            GENESIS => (false, false, false),
            CONTINUING => (true, false, false),
            _ if variant == CONTINUING | PLACED => (true, true, false),
            _ if variant == CONTINUING | IDLE_BEACON => (true, false, true),
            _ => return Err(malformed()),
        };
        let segment = SegmentId(u128::from_be_bytes(take(&mut bytes)?));
        let digest = take(&mut bytes)?;
        let [tag] = take(&mut bytes)?;
        if placed {
            return Self::opaque(encoded, variant, segment, digest);
        }
        if tag & !(TIME | CONTROL | OFFSET | SHARD | ORDINAL | NEGATIVE) != 0 {
            return Err(malformed());
        }
        let extension_coordinates = tag & !(1 | OFFSET) != 0;
        if continuing && !idle && extension_coordinates {
            return Self::opaque(encoded, variant, segment, digest);
        }
        if extension_coordinates {
            return Err(malformed());
        }
        let time = match tag & TIME {
            0 => ContinuingTime::Untimed,
            1 => ContinuingTime::Committed(Timestamp(i64::from_be_bytes(take(&mut bytes)?))),
            _ => return Err(malformed()),
        };
        let offset = if tag & OFFSET == 0 { 0 } else {
            i64::try_from(nonzero(u64::from_be_bytes(take(&mut bytes)?))?).map_err(|_| malformed())?
        };
        let coordinates = FrameCoordinates::aligned(offset);
        if !continuing {
            if time != ContinuingTime::Untimed { return Err(malformed()); }
            let birth = Birth::from_canonical_bytes(bytes).map_err(|_| malformed())?;
            if let Birth::Created { database, writer_epoch, .. } = birth
                && (database == DatabaseId::default() || writer_epoch.0 == 0)
            {
                return Err(malformed());
            }
            return Ok(Self::Genesis { segment, birth, coordinates, digest });
        }
        if idle {
            let ContinuingTime::Committed(time) = time else { return Err(malformed()); };
            if coordinates.require_aligned().is_err() || time >= Timestamp(i64::MAX - 1) {
                return Err(malformed());
            }
            let (floor, idle_rounds, tail) = idle::decode(bytes, segment)?;
            return Ok(Self::Continuing(ContinuingHeader { segment, idle_rounds, time: ContinuingTime::Idle(time),
                coordinates, digest, commitment: HeaderCommitment::idle(floor, tail) }));
        }
        let commitment = match bytes.split_first() {
            None => None,
            Some((&HEADER_RESTORE, digest)) if time == ContinuingTime::Untimed =>
                Some(HeaderCommitment::Restore(digest.try_into().map_err(|_| malformed())?)),
            Some((&HEADER_DECISION, digest)) if matches!(time, ContinuingTime::Committed(_)) =>
                Some(HeaderCommitment::Decision(digest.try_into().map_err(|_| malformed())?)),
            Some((&CONTROL_MARK, _)) | Some((&CONTROL_XACT, _)) => return Self::opaque(encoded, variant, segment, digest),
            _ => return Err(malformed()),
        };
        Ok(Self::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(), time, coordinates, digest, commitment }))
    }

    fn opaque(bytes: &[u8], variant: u8, segment: SegmentId, digest: [u8; 32]) -> Result<Self> {
        if bytes.len() > CONTINUING_FRAME_HEADER_MAX_BYTES {
            return Err(malformed());
        }
        Ok(Self::Extension { tag: variant, digest, bytes: ExtensionBytes { segment, encoded: bytes.to_vec() } })
    }

    pub fn decode_genesis(bytes: &[u8]) -> Result<Self> {
        let header = Self::decode(bytes)?;
        header.is_genesis().then_some(header).ok_or_else(malformed)
    }

    pub fn decode_continuing(bytes: &[u8]) -> Result<Self> {
        let header = Self::decode(bytes)?;
        (!header.is_genesis()).then_some(header).ok_or_else(malformed)
    }

    /// What the frame at `at` binds besides its database.
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        self.coordinates()?.address(at)
    }

    /// What the writer's seal signs of this frame. A header whose bytes do not read back as itself has none, because two
    /// headers would then share one signature.
    pub fn commitment(&self, record_leaf: &[u8; 32]) -> Result<[u8; 32]> {
        let encoded = self.encode()?;
        if Self::decode(&encoded)? != *self {
            return Err(malformed());
        }
        Ok(plain_commitment::of(PLAIN_HEADER, PLAIN_COMMIT, &encoded, record_leaf))
    }
}

/// An opening that can be held after the record's salt and plaintext are erased.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameOpening {
    pub header: FrameHeader,
    pub record_leaf: [u8; 32],
}

impl FrameOpening {
    pub const MIN_CONTINUING_BYTES: usize = 32 + FrameHeader::MIN_CONTINUING_BYTES;
    pub const MIN_GENESIS_BYTES: usize = 32 + FrameHeader::MIN_GENESIS_BYTES;

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = self.record_leaf.to_vec();
        bytes.extend(self.header.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with(bytes, FrameHeader::decode)
    }

    pub fn decode_with(bytes: &[u8], decode: impl FnOnce(&[u8]) -> Result<FrameHeader>) -> Result<Self> {
        let (record_leaf, header) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        Ok(Self { header: decode(header)?, record_leaf: *record_leaf })
    }

    pub fn decode_genesis(bytes: &[u8]) -> Result<Self> {
        let (record_leaf, header) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        Ok(Self { header: FrameHeader::decode_genesis(header)?, record_leaf: *record_leaf })
    }

    pub fn decode_continuing(bytes: &[u8]) -> Result<Self> {
        let (record_leaf, header) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        Ok(Self { header: FrameHeader::decode_continuing(header)?, record_leaf: *record_leaf })
    }

    pub fn commitment(&self) -> Result<[u8; 32]> {
        self.header.commitment(&self.record_leaf)
    }

    /// Physical member at this path index, including birth placement and
    /// lineage. Callers must also bind the segment ID and verify the seal.
    pub fn batch_position(&self, genesis: &SegmentGenesis, seal: &BatchSeal, index: u64) -> Option<Lsn> {
        let birth = self.header.birth();
        if let Some(birth) = birth
            && !placement::origin(
                genesis.db.db.0, u128::from_be_bytes(birth.database().0),
                birth.created().map(|(_, epoch)| epoch.0),
                matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty),
            )
        {
            return None;
        }
        placement::position(
            genesis.base.0, genesis.last_allowed.0, seal.previous_last.0, seal.last.0, index, birth.is_some(),
        ).map(Lsn)
    }

    /// Checks the writer's seal and this opening at the supplied position in the named segment.
    pub fn matches_seal(
        &self, genesis: &SegmentGenesis, seal: &BatchSeal, at: Lsn, path: &PlainCommitmentPath,
        replication: logkeeper_contract::Replication,
    ) -> Result<bool> {
        let commitment = self.commitment()?;
        Ok(crate::writer_evidence::sealed_at(
            self.header.segment().0, genesis.id().0, self.batch_position(genesis, seal, path.index).map(|position| position.0), at.0,
            genesis.well_formed_with_replication(replication), &commitment,
            |commitment| seal.verifies_plain_commitment_with_replication(&genesis.header(), at, commitment, path, replication),
        ))
    }
}

pub fn record_leaf(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"logkeeper/plain-record/v1\0", &[salt, plaintext])
}

pub fn hiding_digest(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"rtdb/frame-digest/v1\0", &[salt, plaintext])
}

pub fn restore_open_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/restore-open-salt/v1\0", &[record_salt])
}

pub fn restore_digest(salt_r: &[u8; 32], fields: &RestoredControlFields) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/restore-open/v1\0", &[salt_r, &fields.encode_canonical()?]))
}

pub fn restore_digest_from_plaintext(salt_r: &[u8; 32], plaintext: &[u8]) -> Result<[u8; 32]> {
    let fields = RestoredControlFields::decode_canonical(plaintext)?;
    restore_digest(salt_r, &fields)
}

/// Derives the per-record audit row salt from a log record's erasure-puncturable salt.
/// Never placed in un-erased frame headers; disclosed only on opt-in audited reads.
pub fn audit_row_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/audit-row-salt/v1\0", &[record_salt])
}

/// Verifies that `(record_salt, record_plaintext)` opens both `opening.record_leaf` and `opening.header.digest()`.
pub fn verify_record_opening(opening: &FrameOpening, record_salt: &[u8; 32], record_plaintext: &[u8]) -> bool {
    record_leaf(record_salt, record_plaintext) == opening.record_leaf
        && hiding_digest(record_salt, record_plaintext) == opening.header.digest()
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk::<N>().ok_or_else(malformed)?;
    *bytes = rest;
    Ok(*value)
}

fn nonzero(value: u64) -> Result<u64> {
    if value == 0 { Err(malformed()) } else { Ok(value) }
}

fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_HEADER, "Invalid committed frame header")
}

pub fn extension_unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_EXTENSION_UNSUPPORTED, "The frame requires an installed extension")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lineage::{
        FilterDigest, ForkFilterOpening, ForkOrigin, ForkPoint, ForkedBirth, LossStart, fork_filter_digest, fork_filter_salt,
    };
    use rtdb_value::coord::{Cut, TimedCut, WriterEpoch};
    use uuid::Uuid;

    fn created() -> Birth {
        Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(2), class: crate::lineage::DatabaseClass::Data, terms: crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed) }
    }

    fn forked(position: u64, time: Timestamp, filter: Option<FilterDigest>) -> Birth {
        let point = ForkPoint { cut: TimedCut { basis: Cut::new([1; 16], position), system_time: time }, filter };
        Birth::Forked(ForkedBirth::new(DatabaseId([2; 16]), ForkOrigin::Branch { from: point }, crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed)).unwrap())
    }

    const FLAGS: usize = 2 + 16 + 32;

    fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), time, coordinates, digest: [1; 32], commitment: None })
    }

    fn genesis(birth: Birth, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth, coordinates, digest: [3; 32] }
    }

    #[test]
    fn the_plain_commitment_uses_rtdbs_header_domain() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default());
        let encoded = header.encode().unwrap();
        let record_leaf = [7; 32];
        let header_leaf = hash(b"rtdb/plain-header/v1\0", &[&encoded]);
        assert_eq!(header.commitment(&record_leaf).unwrap(), hash(b"rtdb/plain-commit/v1\0", &[&header_leaf, &record_leaf]));
    }

    #[test]
    fn a_database_that_never_split_maps_each_log_position_to_the_same_version() {
        let stream = FrameCoordinates::default();
        assert_eq!(stream.offset, 0);
        for at in [0, 1, 7, u64::MAX] {
            assert_eq!(stream.version(Lsn(at)).unwrap(), Version(at));
            assert_eq!(stream.lsn(Version(at)), Some(Lsn(at)));
            stream.check_aligned(Lsn(at), Version(at)).unwrap();
        }
    }

    #[test]
    fn an_aligned_stream_offsets_every_version_and_holds_none_below_its_offset() {
        let stream = FrameCoordinates::aligned(10);
        assert_eq!(stream.version(Lsn(1)).unwrap(), Version(11));
        assert_eq!(stream.lsn(Version(11)), Some(Lsn(1)));
        assert_eq!(stream.lsn(Version(9)), None);
        assert_eq!(stream.own_lsn(Version(9)).unwrap_err().code.name, "rtdb/version-unmapped");
        assert_eq!(stream.version(Lsn(u64::MAX)).unwrap_err().code.name, "rtdb/version-unmapped");
        stream.check_aligned(Lsn(4), Version(14)).unwrap();
        assert_eq!(stream.check_aligned(Lsn(4), Version(4)).unwrap_err().code.name, "rtdb/stream-misaligned");
        assert_eq!(stream.check_aligned(Lsn(14), Version(4)).unwrap_err().code.name, "rtdb/stream-misaligned");
    }

    #[test]
    fn one_stream_requires_aligned_home_coordinates() {
        let aligned = FrameCoordinates::aligned(10);
        assert_eq!(aligned.require_aligned().unwrap(), aligned);
        assert_eq!(aligned.version(Lsn(3)).unwrap(), Version(13));
        let shard = FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: 1 };
        for refused in [FrameCoordinates { stream: shard, ..aligned }, FrameCoordinates { ordinal: 1, ..aligned },
            FrameCoordinates::aligned(-1)]
        {
            assert_eq!(refused.require_aligned().unwrap_err().code, crate::errors::SHARD_FRAME_UNSUPPORTED, "{refused:?}");
        }
    }

    #[test]
    fn a_predecessor_cut_fixes_a_representable_alignment() {
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(7)).unwrap(), FrameCoordinates::default());
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(17)).unwrap(), FrameCoordinates::aligned(10));
        for (at, version) in [(7, 6), (0, (i64::MAX as u64) + 1)] {
            assert_eq!(FrameCoordinates::aligned_at(Lsn(at), Version(version)).unwrap_err().code.name, "rtdb/version-unmapped");
        }
    }

    #[test]
    fn a_negative_offset_can_name_an_original_at_the_full_signed_magnitude() {
        let coordinates = FrameCoordinates::aligned(i64::MIN);
        let at = Lsn(1_u64 << 63);
        assert_eq!(coordinates.version(at).unwrap(), Version(0));
        assert_eq!(coordinates.own_lsn(Version(0)).unwrap(), at);
        assert_eq!(coordinates.lsn(Version(at.0)), None);
    }

    #[test]
    fn a_publication_checks_the_physical_cut_before_its_version() {
        let line = FrameCoordinates::aligned(4);
        assert!(line.earlier_cut(Lsn(25), Lsn(24), Version(28)).unwrap());
        assert!(!line.earlier_cut(Lsn(25), Lsn(24), Version(24)).unwrap());
        assert!(!line.earlier_cut(Lsn(u64::MAX), Lsn(u64::MAX), Version(0)).unwrap());
        assert_eq!(line.earlier_cut(Lsn(u64::MAX), Lsn(u64::MAX - 1), Version(0)).unwrap_err().code,
            crate::errors::VERSION_UNMAPPED);
    }

    #[test]
    fn public_header_contains_only_time_and_a_hiding_digest_for_a_data_frame() {
        let plaintext = b"subject=patient-123;value=yes";
        let first = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(-17)),
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&[1; 32], plaintext),
            commitment: None,
        };
        let second = ContinuingHeader { digest: hiding_digest(&[2; 32], plaintext), ..first.clone() };
        let bytes = FrameHeader::Continuing(first.clone()).encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 8);
        assert!(!bytes.windows(b"patient-123".len()).any(|part| part == b"patient-123"));
        assert_ne!(first.digest, second.digest);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), FrameHeader::Continuing(first));
    }

    #[test]
    fn fork_header_binds_child_filter_digest_and_parent_cut() {
        let coordinates = FrameCoordinates::default();
        let birth = forked(19, Timestamp(-7), Some(FilterDigest([5; 32])));
        let header = genesis(birth, coordinates);
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap().commitment(&leaf).unwrap(), commit);
        for edited in [
            forked(20, Timestamp(-7), Some(FilterDigest([5; 32]))),
            forked(19, Timestamp(-7), Some(FilterDigest([6; 32]))),
        ] {
            assert_ne!(genesis(edited, coordinates).commitment(&leaf).unwrap(), commit);
        }
    }

    #[test]
    fn created_header_binds_database_and_writer_epoch() {
        let header = genesis(created(), FrameCoordinates::default());
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        let edited = Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(3), class: crate::lineage::DatabaseClass::Data, terms: crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed) };
        assert_ne!(genesis(edited, FrameCoordinates::default()).commitment(&leaf).unwrap(), commit);
        for invalid in [
            Birth::Created { database: DatabaseId::default(), writer_epoch: WriterEpoch(2), class: crate::lineage::DatabaseClass::Data, terms: crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed) },
            Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(0), class: crate::lineage::DatabaseClass::Data, terms: crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed) },
        ] {
            let bad = genesis(invalid, FrameCoordinates::default());
            assert_eq!(bad.encode().unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
    }

    #[test]
    fn loss_birth_round_trips_without_an_invented_start_point() {
        let child = DatabaseId([2; 16]);
        let origin = ForkOrigin::SucceedsLoss { lost: DatabaseId([1; 16]), start: LossStart::Empty };
        let birth = Birth::Forked(ForkedBirth::new(child, origin, crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed)).unwrap());
        let header = genesis(birth, FrameCoordinates::default());
        let mut bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        bytes.extend([0x78, 0x01]);
        assert!(FrameHeader::decode(&bytes).is_err());
    }

    #[test]
    fn pre_cutover_headers_are_refused() {
        for version in [3, 4, 5] {
            let mut legacy = vec![version];
            legacy.extend(21_i64.to_be_bytes());
            legacy.extend([3; 32]);
            legacy.push(1);
            assert_eq!(FrameHeader::decode(&legacy).unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
        let mut v6 = vec![6, CONTINUING];
        v6.extend(21_i64.to_be_bytes());
        v6.extend([3; 32]);
        v6.push(1);
        assert_eq!(FrameHeader::decode(&v6).unwrap_err().code.name, "rtdb.adapter/frame-header");
        let mut v7 = vec![7, CONTINUING];
        v7.extend([3; 32]);
        v7.push(0);
        assert_eq!(FrameHeader::decode(&v7).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn a_genesis_header_refuses_an_entry_time() {
        let header = genesis(
            created(),
            FrameCoordinates::default(),
        );
        let mut bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + created().canonical_bytes().len());
        for invalid in [&bytes[..FLAGS + 1], &bytes[..FLAGS]] {
            assert_eq!(FrameHeader::decode(invalid).unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
        bytes[FLAGS] = 1;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn an_untimed_continuing_frame_omits_the_timestamp() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default());
        let bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1);
        let FrameHeader::Continuing(next) = FrameHeader::decode(&bytes).unwrap() else { panic!("continuing frame") };
        assert_eq!(next.system_time(), None);

        let header = continuing(ContinuingTime::Committed(Timestamp(0)), FrameCoordinates::default());
        let bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 8);
        let FrameHeader::Continuing(next) = FrameHeader::decode(&bytes).unwrap() else { panic!("continuing frame") };
        assert_eq!(next.system_time(), Some(Timestamp(0)));
        assert!(FrameHeader::decode(&bytes[..FLAGS + 1]).is_err());
    }

    #[test]
    fn a_continuing_frame_cannot_carry_a_birth() {
        let created = genesis(created(), FrameCoordinates::default()).encode().unwrap();
        let mut bytes = continuing(ContinuingTime::Untimed, FrameCoordinates::default()).encode().unwrap();
        bytes.extend_from_slice(&created[FLAGS + 1..]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn a_version_one_birth_header_with_a_clear_filter_is_refused() {
        let mut bytes = vec![1];
        bytes.extend(21_i64.to_be_bytes());
        bytes.extend([3; 32]);
        bytes.push(0);
        bytes.extend(Uuid::from_u128(2).as_bytes());
        bytes.extend(Uuid::from_u128(1).as_bytes());
        bytes.extend(19_u64.to_be_bytes());
        bytes.push(0);
        bytes.extend(ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap().split_bytes().unwrap());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn v10_aligned_offsets_keep_the_existing_signed_bytes() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(7));
        let mut bytes = vec![HEADER_VERSION, CONTINUING];
        bytes.extend(0_u128.to_be_bytes());
        bytes.extend([1; 32]);
        bytes.push(1 | OFFSET);
        bytes.extend(3_i64.to_be_bytes());
        bytes.extend(7_u64.to_be_bytes());
        assert_eq!(header.encode().unwrap(), bytes);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        let mut zero_offset = bytes;
        zero_offset[FLAGS + 1 + 8..].fill(0);
        assert!(FrameHeader::decode(&zero_offset).is_err());
    }

    fn verified_test_opening(mut header: FrameHeader, at: Lsn) -> crate::frame_facts::VerifiedOpening {
        use logkeeper_contract::{
            CellId, DbId, DbRef, DomainId, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PlainBatch,
            PoolId, PoolName, Predecessor, Signer, Zone, chain_base, plain_root,
        };

        let signer = Signer::from_seed(&[1; 32]);
        let genesis = SegmentGenesis {
            writer_binding: logkeeper_contract::IdentitySignature::new(Vec::new(), logkeeper_contract::ED25519, Vec::new()).unwrap(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new(DomainId::new("domain").unwrap(), PoolName::new("pool").unwrap()), db: DbId(1) },
            feed_key: FeedKey::for_database(DbId(1)),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(n)) }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        };
        let FrameHeader::Continuing(next) = &mut header else { unreachable!() };
        next.segment = genesis.id();
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(at.0 - 1), chain, chain, root, at);
        let path = PlainBatch::new(seal, vec![commit]).unwrap().path(at).unwrap();
        crate::frame_facts::VerifiedOpening::verify(at, opening, &genesis, &seal, &path, logkeeper_contract::Replication::Standard).unwrap()
    }

    #[test]
    fn canonical_restore_reuses_the_marker_and_has_one_closed_tail() {
        for cap_time_micros in [None, Some(-5)] {
            for previous_marker in [None, Some(Version(7))] {
                let fields = RestoredControlFields {
                    marker_position: Lsn(90),
                    marker_version: Version(11),
                    cap_position: Version(4),
                    cap_time_micros,
                    previous_marker,
                    restore_time_micros: Some(-1),
                };
                let bytes = fields.encode_canonical().unwrap();
                let mut words = if cap_time_micros.is_some() {
                    vec![11u64, 4, (-5i64) as u64]
                } else {
                    vec![4u64, 11]
                };
                words.extend([90, previous_marker.map_or(0, |p| p.0), u64::MAX]);
                assert_eq!(bytes, words.into_iter().flat_map(u64::to_be_bytes).collect::<Vec<_>>());
                assert_eq!(RestoredControlFields::decode_canonical(&bytes).unwrap(), fields);
                for n in 0..bytes.len() {
                    assert!(RestoredControlFields::decode_canonical(&bytes[..n]).is_err());
                }
                let mut extended = bytes;
                extended.extend_from_slice(&5_u64.to_be_bytes());
                assert!(RestoredControlFields::decode_canonical(&extended).is_err());
            }
        }
    }

    #[test]
    fn restored_record_opening_binds_header_digest_hides_record_salt_and_rejects_extra_bytes() {
        let record_salt = [0xaa; 32];
        let salt_r = restore_open_salt(&record_salt);
        let salt_f = fork_filter_salt(&record_salt);
        assert_ne!(salt_r, record_salt);
        assert_ne!(salt_f, record_salt);
        assert_ne!(salt_r, salt_f);

        let fields = RestoredControlFields {
            marker_position: Lsn(9),
            marker_version: rtdb_value::coord::Version(9),
            cap_position: rtdb_value::coord::Version(4),
            cap_time_micros: Some(400),
            previous_marker: Some(rtdb_value::coord::Version(5)),
            restore_time_micros: Some(900),
        };
        let opening = RestoredRecordOpening { fields, salt: salt_r };
        let digest = opening.digest().unwrap();
        let continuing = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&record_salt, b"full-record-entry"),
            commitment: Some(HeaderCommitment::Restore(digest)),
        };
        let header = FrameHeader::Continuing(continuing.clone());
        use crate::frame_facts::{AlignedFacts, FrameFacts};
        let verified = verified_test_opening(header.clone(), fields.marker_position);
        let commitment = AlignedFacts.restore_commitment(&verified).unwrap().unwrap();
        assert!(opening.verifies_commitment(&commitment).unwrap());
        assert!(!opening.verifies_digest([0; 32]).unwrap());
        let invalid = RestoredRecordOpening {
            fields: RestoredControlFields { cap_position: fields.marker_version, ..fields },
            salt: salt_r,
        };
        assert!(!invalid.verifies_digest(digest).unwrap());
        for time in [None, Some(400), Some(i64::MAX)] {
            assert!(RestoredControlFields { restore_time_micros: time, ..fields }.encode_canonical().is_err());
        }
        assert!(RestoredControlFields { cap_time_micros: Some(i64::MIN), ..fields }.encode_canonical().is_err());
        let untimed = RestoredControlFields { cap_time_micros: None, ..fields };
        assert!(RestoredControlFields { restore_time_micros: Some(i64::MIN), ..untimed }.encode_canonical().is_err());
        for time in [i64::MIN + 1, i64::MAX - 1] {
            let at = RestoredControlFields { restore_time_micros: Some(time), ..untimed };
            assert!(at.valid());
            assert_eq!(at.link().mark().cap_time_micros(), None);
        }
        let different_commit = RestoredRecordOpening {
            fields: RestoredControlFields { restore_time_micros: Some(901), ..fields },
            salt: salt_r,
        };
        assert!(!different_commit.verifies_digest(digest).unwrap());

        let encoded = opening.encode().unwrap();
        assert_eq!(RestoredRecordOpening::decode(&encoded).unwrap(), opening);
        let mut old = encoded.clone();
        old[0] = 3;
        assert!(RestoredRecordOpening::decode(&old).is_err());
        assert!(!encoded.windows(32).any(|window| window == record_salt));
        assert_ne!(opening.salt, record_salt);

        let mut extra_plaintext = opening.plaintext().unwrap();
        extra_plaintext.push(0);
        assert!(RestoredControlFields::decode_canonical(&extra_plaintext).is_err());
        assert!(restore_digest_from_plaintext(&salt_r, &extra_plaintext).is_err());
        assert!(RestoredRecordOpening::from_plaintext(salt_r, &extra_plaintext).is_err());
        let mut extra_encoded = encoded.clone();
        extra_encoded.push(0);
        assert!(RestoredRecordOpening::decode(&extra_encoded).is_err());

        let raw_salt_opening = RestoredRecordOpening { fields, salt: record_salt };
        assert!(!raw_salt_opening.verifies_commitment(&commitment).unwrap());
        let swapped_domain = RestoredRecordOpening { fields, salt: salt_f };
        assert!(!swapped_domain.verifies_commitment(&commitment).unwrap());

        let mut tampered_prev = opening;
        tampered_prev.fields.previous_marker = Some(Version(3));
        assert!(!tampered_prev.verifies_commitment(&commitment).unwrap());

        let mut cleared_prev = opening;
        cleared_prev.fields.previous_marker = None;
        assert!(!cleared_prev.verifies_commitment(&commitment).unwrap());

        let mut tampered_cap = opening;
        tampered_cap.fields.cap_position = Version(3);
        assert!(!tampered_cap.verifies_commitment(&commitment).unwrap());

        let mut tampered_marker = opening;
        tampered_marker.fields.marker_position = Lsn(10);
        assert!(!tampered_marker.verifies_commitment(&commitment).unwrap());

        let bad_kind = FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Committed(Timestamp(950)), ..continuing.clone() });
        assert!(bad_kind.encode().is_err());

        let ordinary = FrameHeader::Continuing(ContinuingHeader {
            time: ContinuingTime::Committed(Timestamp(950)), commitment: None, ..continuing
        });
        let verified = verified_test_opening(ordinary, fields.marker_position);
        assert!(AlignedFacts.restore_commitment(&verified).unwrap().is_none());

        let mut restore_as_genesis = header.encode().unwrap();
        restore_as_genesis[1] = GENESIS;
        assert!(FrameHeader::decode(&restore_as_genesis).is_err());

        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let v1_digest = hash(b"rtdb/fork-filter/v1\0", &[&record_salt, &filter.split_bytes().unwrap()]);
        let v2_digest = fork_filter_digest(&salt_f, &filter).unwrap();
        assert_ne!(v1_digest, v2_digest);
        assert!(ForkFilterOpening { filter: filter.clone(), salt: salt_f }.verifies(FilterDigest(v2_digest)).unwrap());
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: record_salt }.verifies(FilterDigest(v2_digest)).unwrap());
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: salt_r }.verifies(FilterDigest(v2_digest)).unwrap());
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: record_salt }.verifies(FilterDigest(v1_digest)).unwrap());
        assert!(!ForkFilterOpening { filter, salt: salt_f }.verifies(FilterDigest(v1_digest)).unwrap());
    }

    #[test]
    fn frame_opening_decodes_each_header_variant_at_its_own_minimum_and_refuses_the_other() {
        let genesis_opening = FrameOpening {
            header: genesis(
                Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(1), class: crate::lineage::DatabaseClass::Data, terms: crate::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(crate::lineage::Audience::Closed) },
                FrameCoordinates::default(),
            ),
            record_leaf: [4; 32],
        };
        let continuing_opening = FrameOpening {
            header: continuing(ContinuingTime::Untimed, FrameCoordinates::default()),
            record_leaf: [5; 32],
        };
        let genesis_bytes = genesis_opening.encode().unwrap();
        let continuing_bytes = continuing_opening.encode().unwrap();
        assert_eq!(genesis_bytes.len(), FrameOpening::MIN_GENESIS_BYTES);
        assert_eq!(continuing_bytes.len(), FrameOpening::MIN_CONTINUING_BYTES);
        assert_eq!(FrameOpening::decode_genesis(&genesis_bytes).unwrap(), genesis_opening);
        assert_eq!(FrameOpening::decode_continuing(&continuing_bytes).unwrap(), continuing_opening);
        assert_eq!(FrameOpening::decode_genesis(&continuing_bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
        assert_eq!(FrameOpening::decode_continuing(&genesis_bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn aligned_frame_coordinates_refuse_retired_stream_bits_and_controls() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default()).encode().unwrap();
        let coordinate_tag = 2 + 16 + 32;
        for bit in [CONTROL, SHARD, ORDINAL] {
            let mut placed = header.clone();
            placed[coordinate_tag] |= bit;
            let read = FrameHeader::decode(&placed).unwrap();
            assert!(read.requires_extension());
            assert_eq!(read.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
        for tag in [CONTROL_MARK, CONTROL_XACT] {
            let mut placed = header.clone();
            placed.push(tag);
            let read = FrameHeader::decode(&placed).unwrap();
            assert!(read.requires_extension());
            assert_eq!(read.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
        assert_eq!(FrameHeader::decode(&header).unwrap().coordinates().unwrap(), FrameCoordinates::default());
    }

    #[test]
    fn placed_is_bit_0x80_and_only_the_continuing_variant_carries_it() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(2));
        let mut bytes = header.encode().unwrap();
        bytes[1] |= PLACED;
        let placed = FrameHeader::decode(&bytes).unwrap();
        assert!(matches!(&placed, FrameHeader::Extension { tag: 0x81, digest, .. } if *digest == [1; 32]));
        assert_eq!(placed.encode().unwrap(), bytes);
        assert_eq!(placed.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(placed.system_time().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_ne!(placed.commitment(&[4; 32]).unwrap(), header.commitment(&[4; 32]).unwrap());
        let mut genesis_bytes = genesis(created(), FrameCoordinates::default()).encode().unwrap();
        genesis_bytes[1] |= PLACED;
        assert_eq!(FrameHeader::decode(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
        assert_eq!(FrameHeader::decode_genesis(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
        assert_eq!(FrameHeader::decode_continuing(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
    }
}
