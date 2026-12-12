//! Public metadata authenticated by the log writer's batch seal.

use sha2::{Digest as _, Sha256};
use logkeeper_contract::{BatchSeal, IdentityVerifier, Lsn, PlainCommitmentPath, PositionState, QUORUM, SegmentGenesis, SegmentHeader, SegmentId, Stamps};
use crate::lineage::Birth;
use crate::merkle::{MAX_LEAVES, TreeRoot};
use crate::fork_filter::ForkFilter;
use rtdb_value::{error::{Anomaly, Result}, coord::{DatabaseId, Version}, timestamp::Timestamp};

/// Public facts supplied by the appender before committing to the opaque record payload. `placed` is R79 §3.1's `PLACED`,
/// fixed at append; `control` is the commitment of a Mark's or a coordinator's `Xact`'s frame, derived from its record.
/// `tenancy` is the resulting edition committed by an unplaced Home frame.
pub enum HeaderInput<'a> {
    Genesis { birth: Birth, filter: Option<&'a ForkFilter>, tenancy: Option<TenancyCommitment> },
    Idle { time: Timestamp, rounds: Vec<IdleRound>, tenancy: Option<TenancyCommitment> },
    Continuing { time: ContinuingTime, placed: bool, control: Option<ControlCommitment>, tenancy: Option<TenancyCommitment> },
    Restored { fields: RestoredControlFields, placed: bool, tenancy: Option<TenancyCommitment> },
}

/// The control fields of a `Record::Restored` frame opened through `FrameHeader.restore_digest`.
/// `restore_time_micros` is the shared restore-cap cut time already public in `Heads`, never a wall clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredControlFields {
    pub marker_position: Lsn,
    pub marker_version: Version,
    pub cap_position: Version,
    pub cap_time_micros: Option<i64>,
    pub previous_marker: Option<Version>,
    pub restore_time_micros: Option<i64>,
}

const CANONICAL_RESTORE_VERSION: u8 = 2;

impl RestoredControlFields {
    pub fn valid(&self) -> bool {
        self.marker_position > Lsn(0)
            && self.cap_position < self.marker_version
            && (self.cap_position > Version(0) || (self.cap_time_micros.is_none() && self.restore_time_micros.is_none()))
            && self.previous_marker.is_none_or(|prev| prev > Version(0) && prev < self.marker_version)
            && self.restore_time_micros == self.cap_time_micros
    }

    /// Closed canonical encoding of `{marker_position, marker_version, cap, previous_marker, restore_time}`: no other fields,
    /// no padding, no tenant-derived bytes.
    pub fn encode_canonical(&self) -> Result<Vec<u8>> {
        if !self.valid() {
            return Err(malformed());
        }
        let mut bytes = Vec::with_capacity(1 + 8 + 8 + 8 + 9 + 9 + 9);
        bytes.push(CANONICAL_RESTORE_VERSION);
        bytes.extend_from_slice(&self.marker_position.0.to_be_bytes());
        bytes.extend_from_slice(&self.marker_version.0.to_be_bytes());
        bytes.extend_from_slice(&self.cap_position.0.to_be_bytes());
        match self.cap_time_micros {
            None => bytes.push(0),
            Some(time) => {
                bytes.push(1);
                bytes.extend_from_slice(&time.to_be_bytes());
            }
        }
        match self.previous_marker {
            None => bytes.push(0),
            Some(prev) => {
                bytes.push(1);
                bytes.extend_from_slice(&prev.0.to_be_bytes());
            }
        }
        match self.restore_time_micros {
            None => bytes.push(0),
            Some(time) => {
                bytes.push(1);
                bytes.extend_from_slice(&time.to_be_bytes());
            }
        }
        Ok(bytes)
    }

    /// Decodes the closed canonical encoding of the restore's control fields,
    /// refusing any trailing or extra bytes.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self> {
        let mut cursor = bytes.strip_prefix(&[CANONICAL_RESTORE_VERSION]).ok_or_else(malformed)?;
        let marker_position = Lsn(u64::from_be_bytes(take(&mut cursor)?));
        let marker_version = Version(u64::from_be_bytes(take(&mut cursor)?));
        let cap_position = Version(u64::from_be_bytes(take(&mut cursor)?));
        let cap_time_micros = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(i64::from_be_bytes(take(&mut cursor)?)),
            _ => return Err(malformed()),
        };
        let previous_marker = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(Version(u64::from_be_bytes(take(&mut cursor)?))),
            _ => return Err(malformed()),
        };
        let restore_time_micros = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(i64::from_be_bytes(take(&mut cursor)?)),
            _ => return Err(malformed()),
        };
        if !cursor.is_empty() {
            return Err(malformed());
        }
        let fields = Self {
            marker_position,
            marker_version,
            cap_position,
            cap_time_micros,
            previous_marker,
            restore_time_micros,
        };
        if !fields.valid() {
            return Err(malformed());
        }
        Ok(fields)
    }
}

const RESTORED_OPENING_VERSION: u8 = 2;

/// Keyless opening of a `Record::Restored` control record's fields `{marker, cap, previous_marker, restore_time}`
/// against `FrameHeader.restore_digest`. Carries the domain-separated derived sub-salt `salt_r`, never the
/// record's salt, so `record_leaf` and `FrameHeader.digest` keep hiding the full record.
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

    pub fn verifies(&self, header: &FrameHeader) -> Result<bool> {
        if !self.fields.valid() || !matches!(header, FrameHeader::Continuing(next) if next.time == ContinuingTime::Untimed) {
            return Ok(false);
        }
        let coordinates = header.coordinates();
        if coordinates.stream != FrameStream::Home
            || coordinates.version(self.fields.marker_position)? != self.fields.marker_version
        {
            return Ok(false);
        }
        match header.restore_digest() {
            Some(digest) => self.verifies_digest(digest),
            None => Ok(false),
        }
    }

    pub fn verify_plaintext(salt: &[u8; 32], plaintext: &[u8], header: &FrameHeader) -> Result<Self> {
        let opening = Self::from_plaintext(*salt, plaintext)?;
        if !opening.verifies(header)? {
            return Err(malformed());
        }
        Ok(opening)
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
    Pending(Timestamp),
    /// A timed transaction's `Settle` or `Refuse`, naming the transaction by its version (SHARD-v1 A32).
    Terminal(Version),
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
        let offset = version.0.checked_sub(at.0).and_then(|offset| i64::try_from(offset).ok());
        offset.map(Self::aligned).ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "The predecessor cut is outside the aligned frame offset range"))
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
        at.0.checked_add_signed(self.offset).map(Version).ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A log position's version is outside the version range"))
    }

    /// The log position of a version at this frame's offset.
    pub fn lsn(&self, version: Version) -> Option<Lsn> {
        let magnitude = self.offset.unsigned_abs();
        let at = if self.offset.is_negative() {
            version.0.checked_add(magnitude)
        } else {
            version.0.checked_sub(magnitude)
        };
        at.map(Lsn)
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
    /// A fork child's birth frame at `at`. The child is born at N = 1 with its versions at its log positions
    /// (SHARD-v1 §8), so its first frame is home's at version `at`.
    pub fn birth(at: Lsn) -> Self {
        FrameCoordinates::default().address(at).expect("A zero offset fits every log position")
    }
}

const HEADER_VERSION: u8 = 9;

/// The most bytes a continuing frame header encodes to ([`FrameHeader::encode`]): the header version, the variant and the
/// hiding digest (1 + 1 + 32), the tag byte (1), a time (8), an offset (8), a shard stream's shard, epoch and home
/// epoch (4 + 8 + 8), an ordinal (4), a tenancy commitment (48), and a restore or control commitment (1 + 32;
/// the latter two never coexist, and a control
/// commitment's kind rides in its tag byte, R79 §3.1), each counted whether or not the others can occur with it.
const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + 8 + (4 + 8 + 8) + 4 + TENANCY_BYTES + (1 + 32);
/// Genesis uses the same fixed prefix and coordinates, with a canonical birth in place of time and restore or control commitment.
const GENESIS_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + (4 + 8 + 8) + 4 + TENANCY_BYTES + Birth::MAX_CANONICAL_BYTES;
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
/// R79 §3.1: `HEADER_CONTROL`, variant 3 of the commitment that follows the coordinates. Its low nibble is 3, and its high
/// nibble names the control kind, so a control commitment is as long as a restore commitment.
const HEADER_CONTROL: u8 = 3;
const CONTROL_MARK: u8 = 0x10 | HEADER_CONTROL;
const CONTROL_XACT: u8 = 0x20 | HEADER_CONTROL;
/// R79 §3.1 and custody tenancy §R6.2: bit 0x80 of the variant byte.
/// It marks versioned Home frames from the first `Place`, every Control frame, and every frame of a non-home owner's own database.
/// Every genesis has it clear.
const PLACED: u8 = 0x80;
const TIME: u8 = 0x03;
/// Custody tenancy §R6.2: an unplaced Home frame commits its nonempty tenancy tree.
const TENANCY: u8 = 0x04;
const TENANCY_BYTES: usize = 32 + 8 + 8;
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
        tenancy: Option<TenancyCommitment>,
    },
    Continuing(ContinuingHeader),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuingHeader {
    pub segment: SegmentId,
    pub idle_rounds: Vec<IdleRound>,
    pub time: ContinuingTime,
    pub coordinates: FrameCoordinates,
    pub digest: [u8; 32],
    /// R79 §3.1 `PLACED`: the frame lies in a placed database's history (see [`PLACED`]). Fixed at append.
    pub placed: bool,
    pub tenancy: Option<TenancyCommitment>,
    /// The public commitment the frame's control record opens, if it is one: a `Restored` marker's or a home Mark's or a
    /// coordinator's `Xact`'s. A header holds at most one, by construction.
    pub commitment: Option<HeaderCommitment>,
}

/// A group of signed positions that contributed to an idle Beacon's lower bound.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleRound {
    pub through: Lsn,
    pub segment: SegmentHeader,
    pub stamps: Stamps,
}

impl IdleRound {
    fn check(&self, genesis: &SegmentHeader, at: Lsn, fresh: bool, verifier: &dyn IdentityVerifier) -> bool {
        let nonce = self.stamps.nonce.as_ref();
        if !self.segment.db.same_database(&genesis.db) || self.segment.domain != genesis.domain || !self.segment.well_formed()
            || self.stamps.keepers() < QUORUM || self.stamps.keepers() != self.stamps.stamps.len()
            || !self.stamps.check(&self.segment, nonce, verifier)
        {
            return false;
        }
        if fresh {
            self.through == at && self.segment == *genesis && nonce.is_some_and(|nonce| *nonce != [0; 32])
                && self.stamps.stamps.iter().all(|stamp| stamp.accepted < at)
        } else {
            self.through < at && nonce.is_none_or(|nonce| *nonce == [0; 32])
                && self.stamps.stamps.iter().all(|stamp|
                    self.through <= stamp.accepted && stamp.accepted < at && stamp.nonce == [0; 32] && stamp.state == PositionState::Open)
                && self.stamps.stamps.windows(2).all(|pair| pair[0].accepted != pair[1].accepted || pair[0].chain == pair[1].chain)
        }
    }

    fn put(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend(self.through.0.to_be_bytes());
        put_sized(out, &self.segment.bytes())?;
        let mut stamps = Vec::new();
        self.stamps.put(&mut stamps);
        put_sized(out, &stamps)
    }

    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        let through = Lsn(u64::from_be_bytes(take(bytes)?));
        let segment = SegmentHeader::decode(take_sized(bytes)?).ok_or_else(malformed)?;
        let stamps = Stamps::decode(take_sized(bytes)?).ok_or_else(malformed)?;
        Ok(Self { through, segment, stamps })
    }
}

fn put_sized(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    out.extend(u32::try_from(bytes.len()).map_err(|_| malformed())?.to_be_bytes());
    out.extend(bytes);
    Ok(())
}

fn take_sized<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = u32::from_be_bytes(take(bytes)?) as usize;
    let (value, rest) = bytes.split_at_checked(len).ok_or_else(malformed)?;
    *bytes = rest;
    Ok(value)
}

/// The family-major tree and the fence incarnation in force at this Home frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenancyCommitment {
    pub tree: TreeRoot,
    pub incarnation_marker: Version,
}

impl TenancyCommitment {
    fn valid(self, genesis: bool, placed: bool, stream: FrameStream) -> bool {
        !placed && stream == FrameStream::Home && (1..=MAX_LEAVES).contains(&self.tree.size)
            && (!genesis || self.incarnation_marker == Version(0))
    }
}

/// The public commitment a control frame's header carries (R79 §3.1): never both a restore and a control commitment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderCommitment {
    /// `HEADER_RESTORE`: a `Restored` marker's control fields, opened through [`RestoredRecordOpening`]. Untimed only.
    Restore([u8; 32]),
    /// `HEADER_CONTROL`: a home Mark's fold digest, or a coordinator's `Xact` digest over `{v, coordinator, participants}`.
    Control(ControlCommitment),
}

mod control;
pub use control::{ControlCommitment, ControlKind, mark_fold_digest, xact_control_digest};

impl ContinuingHeader {
    /// The restore commitment, where the frame is a `Restored` marker's.
    pub fn restore_digest(&self) -> Option<[u8; 32]> {
        match self.commitment {
            Some(HeaderCommitment::Restore(digest)) => Some(digest),
            Some(HeaderCommitment::Control(_)) | None => None,
        }
    }

    pub fn system_time(&self) -> Option<Timestamp> {
        match self.time {
            ContinuingTime::Committed(time) => Some(time),
            ContinuingTime::Untimed | ContinuingTime::Idle(_) | ContinuingTime::Pending(_) | ContinuingTime::Terminal(_) => None,
        }
    }
}

impl FrameHeader {
    /// Shortest encoded `FrameHeader::Continuing` (version, variant, hiding digest, zero flags).
    pub const MIN_CONTINUING_BYTES: usize = 1 + 1 + 16 + 32 + 1;
    /// Shortest encoded `FrameHeader::Genesis` (fixed continuing prefix plus minimal canonical `Birth`).
    pub const MIN_GENESIS_BYTES: usize = Self::MIN_CONTINUING_BYTES + Birth::MIN_CANONICAL_BYTES;

    pub fn birth(&self) -> Option<Birth> {
        match self {
            Self::Genesis { birth, .. } => Some(*birth),
            Self::Continuing(_) => None,
        }
    }

    /// `F′`, where this is the signed birth, at the genesis base `base`, of the successor `D′` of a lost home of shards (SHARD-v2
    /// R60 RV2, A6): a `SucceedsLoss` birth from the lost checkpoint whose coordinates place its frame at a version above its log
    /// position, the first version of `D′`'s own line. `D′`'s birth head records the interval `(C, F′)` as the first mark of its
    /// restore chain, which no `Restored` frame holds, so a restore of `D′` names `F′` as its predecessor and a chain reader
    /// authenticates that link by this birth. `None` for every other birth, whose line continues at its log positions.
    pub fn succession_first(&self, base: Lsn) -> Option<Version> {
        let Self::Genesis { birth: Birth::Forked(fork), coordinates, .. } = self else { return None };
        if !matches!(fork.origin(), crate::lineage::ForkOrigin::SucceedsLoss { start: crate::lineage::LossStart::At(_), .. }) {
            return None;
        }
        coordinates.version(base).ok().filter(|first| first.0 > base.0)
    }

    pub fn coordinates(&self) -> FrameCoordinates {
        match self {
            Self::Genesis { coordinates, .. } => *coordinates,
            Self::Continuing(header) => header.coordinates,
        }
    }

    pub fn digest(&self) -> [u8; 32] {
        match self {
            Self::Genesis { digest, .. } => *digest,
            Self::Continuing(header) => header.digest,
        }
    }

    pub fn restore_digest(&self) -> Option<[u8; 32]> {
        match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.restore_digest(),
        }
    }

    /// R79 §3.1: the control commitment of a Mark or `Xact` frame.
    pub fn control(&self) -> Option<ControlCommitment> {
        match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.control(),
        }
    }

    /// R79 §3.1: whether the frame carries `PLACED`. A genesis never does.
    pub fn placed(&self) -> bool {
        match self {
            Self::Genesis { .. } => false,
            Self::Continuing(header) => header.placed,
        }
    }

    /// The tenancy commitment carried by an unplaced Home frame.
    pub fn tenancy(&self) -> Option<TenancyCommitment> {
        match self {
            Self::Genesis { tenancy, .. } => *tenancy,
            Self::Continuing(header) => header.tenancy,
        }
    }

    /// The committed time opened by a continuing frame's header.
    pub fn system_time(&self) -> Option<Timestamp> {
        match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.system_time(),
        }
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
        }
    }

    pub fn idle_rounds(&self) -> &[IdleRound] {
        match self {
            Self::Continuing(next) => &next.idle_rounds,
            Self::Genesis { .. } => &[],
        }
    }

    pub fn checked_idle_witness(&self, genesis: &SegmentHeader, at: Lsn, verifier: &dyn IdentityVerifier) -> Option<Timestamp> {
        let lo = self.idle_witness()?;
        let (fresh, appends) = self.idle_rounds().split_last()?;
        (self.segment() == genesis.id()
            && fresh.check(genesis, at, true, verifier)
            && appends.windows(2).all(|pair| pair[0].through < pair[1].through)
            && appends.iter().all(|round| round.check(genesis, at, false, verifier))
            && self.idle_rounds().iter().filter_map(|round| round.stamps.earliest()).max() == Some(lo.0))
            .then_some(lo)
    }

    /// The version, header variant and hiding digest precede the time and coordinate flags.
    /// Present times and coordinates follow the flags, then tenancy and any birth or control commitment.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![HEADER_VERSION];
        let time = match self {
            Self::Genesis { .. } => {
                bytes.push(GENESIS);
                ContinuingTime::Untimed
            }
            Self::Continuing(header) => {
                let variant = match header.time {
                    ContinuingTime::Idle(time)
                        if !header.placed && header.coordinates.require_aligned().is_ok()
                            && header.commitment.is_none() && !header.idle_rounds.is_empty() && time < Timestamp(i64::MAX - 1) =>
                        CONTINUING | IDLE_BEACON,
                    ContinuingTime::Idle(_) => return Err(malformed()),
                    _ if !header.idle_rounds.is_empty() => return Err(malformed()),
                    _ if header.placed => CONTINUING | PLACED,
                    _ => CONTINUING,
                };
                bytes.push(variant);
                header.time
            }
        };
        bytes.extend(self.segment().0.to_be_bytes());
        bytes.extend(self.digest());
        let FrameCoordinates { stream, offset, ordinal } = self.coordinates();
        let mut tag = match time {
            ContinuingTime::Untimed => 0,
            ContinuingTime::Committed(_) | ContinuingTime::Idle(_) => 1,
            ContinuingTime::Pending(_) => 2,
            ContinuingTime::Terminal(_) => 3,
        };
        if offset != 0 { tag |= OFFSET; }
        if offset < 0 { tag |= NEGATIVE; }
        match stream {
            FrameStream::Home => {}
            FrameStream::Shard { shard, .. } => {
                if shard.get() == FrameStream::CONTROL_ORDINAL { return Err(malformed()); }
                tag |= SHARD;
            }
            FrameStream::Control => {
                if !matches!(self, Self::Continuing(next) if next.valid_control_stream()) {
                    return Err(malformed());
                }
                tag |= CONTROL;
            }
        }
        if ordinal != 0 { tag |= ORDINAL; }
        let tenancy = self.tenancy();
        if let Some(tenancy) = tenancy {
            if !tenancy.valid(matches!(self, Self::Genesis { .. }), self.placed(), stream) {
                return Err(malformed());
            }
            tag |= TENANCY;
        }
        bytes.push(tag);
        match time {
            ContinuingTime::Untimed => {}
            ContinuingTime::Committed(time) | ContinuingTime::Idle(time) | ContinuingTime::Pending(time) => bytes.extend(time.0.to_be_bytes()),
            ContinuingTime::Terminal(original) => bytes.extend(original.0.to_be_bytes()),
        }
        if offset != 0 { bytes.extend(offset.unsigned_abs().to_be_bytes()); }
        if let FrameStream::Shard { shard, epoch, home_epoch } = stream {
            bytes.extend(shard.get().to_be_bytes());
            bytes.extend(epoch.to_be_bytes());
            bytes.extend(home_epoch.to_be_bytes());
        }
        if ordinal != 0 { bytes.extend(ordinal.to_be_bytes()); }
        if let Some(tenancy) = tenancy {
            tenancy.tree.encode_into(&mut bytes);
            bytes.extend(tenancy.incarnation_marker.0.to_be_bytes());
        }
        if matches!(time, ContinuingTime::Idle(_)) {
            let rounds = self.idle_rounds();
            bytes.extend(u32::try_from(rounds.len()).map_err(|_| malformed())?.to_be_bytes());
            for round in rounds {
                round.put(&mut bytes)?;
            }
            return Ok(bytes);
        }
        let commitment = match self {
            Self::Genesis { .. } => None,
            Self::Continuing(header) => header.commitment,
        };
        match commitment {
            None => {}
            Some(HeaderCommitment::Restore(digest)) => {
                if time != ContinuingTime::Untimed {
                    return Err(malformed());
                }
                bytes.push(HEADER_RESTORE);
                bytes.extend(digest);
                return Ok(bytes);
            }
            Some(HeaderCommitment::Control(ControlCommitment { kind, digest })) => {
                bytes.push(match kind { ControlKind::Mark => CONTROL_MARK, ControlKind::Xact => CONTROL_XACT });
                bytes.extend(digest);
                return Ok(bytes);
            }
        }
        if let Some(birth) = self.birth() {
            if let Birth::Created { database, writer_epoch } = birth
                && (database == DatabaseId::default() || writer_epoch.0 == 0)
            {
                return Err(malformed());
            }
            bytes.extend(birth.canonical_bytes());
        }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes.strip_prefix(&[HEADER_VERSION]).ok_or_else(malformed)?;
        let (continuing, placed, idle) = match take::<1>(&mut bytes)? {
            [GENESIS] => (false, false, false),
            [CONTINUING] => (true, false, false),
            [variant] if variant == CONTINUING | PLACED => (true, true, false),
            [variant] if variant == CONTINUING | IDLE_BEACON => (true, false, true),
            _ => return Err(malformed()),
        };
        let segment = SegmentId(u128::from_be_bytes(take(&mut bytes)?));
        let digest = take(&mut bytes)?;
        let [tag] = take(&mut bytes)?;
        if tag & !(TIME | TENANCY | CONTROL | OFFSET | SHARD | ORDINAL | NEGATIVE) != 0
            || tag & (CONTROL | SHARD) == (CONTROL | SHARD)
        {
            return Err(malformed());
        }
        let time = match tag & TIME {
            0 => ContinuingTime::Untimed,
            1 => ContinuingTime::Committed(Timestamp(i64::from_be_bytes(take(&mut bytes)?))),
            2 => ContinuingTime::Pending(Timestamp(i64::from_be_bytes(take(&mut bytes)?))),
            3 => ContinuingTime::Terminal(Version(u64::from_be_bytes(take(&mut bytes)?))),
            _ => return Err(malformed()),
        };
        // A present coordinate differs from its elided value, so a header has one encoding.
        let offset = match (tag & OFFSET != 0, tag & NEGATIVE != 0) {
            (false, false) => 0,
            (false, true) => return Err(malformed()),
            (true, negative) => signed(nonzero(u64::from_be_bytes(take(&mut bytes)?))?, negative)?,
        };
        let stream = if tag & CONTROL != 0 {
            FrameStream::Control
        } else if tag & SHARD != 0 {
            let shard = std::num::NonZeroU32::new(u32::from_be_bytes(take(&mut bytes)?))
                .filter(|shard| shard.get() != FrameStream::CONTROL_ORDINAL)
                .ok_or_else(malformed)?;
            let epoch = u64::from_be_bytes(take(&mut bytes)?);
            FrameStream::Shard { shard, epoch, home_epoch: u64::from_be_bytes(take(&mut bytes)?) }
        } else {
            FrameStream::Home
        };
        let ordinal = if tag & ORDINAL != 0 {
            match u32::from_be_bytes(take(&mut bytes)?) { 0 => return Err(malformed()), ordinal => ordinal }
        } else {
            0
        };
        let coordinates = FrameCoordinates { stream, offset, ordinal };
        let tenancy = if tag & TENANCY != 0 {
            let tree = TreeRoot::take(&mut bytes).ok_or_else(malformed)?;
            let incarnation_marker = Version(u64::from_be_bytes(take(&mut bytes)?));
            let tenancy = TenancyCommitment { tree, incarnation_marker };
            if !tenancy.valid(!continuing, placed, stream) {
                return Err(malformed());
            }
            Some(tenancy)
        } else {
            None
        };
        if !continuing {
            if time != ContinuingTime::Untimed || stream == FrameStream::Control { return Err(malformed()); }
            let birth = Birth::from_canonical_bytes(bytes).map_err(|_| malformed())?;
            if let Birth::Created { database, writer_epoch } = birth
                && (database == DatabaseId::default() || writer_epoch.0 == 0)
            {
                return Err(malformed());
            }
            return Ok(Self::Genesis { segment, birth, coordinates, digest, tenancy });
        }
        if idle {
            let ContinuingTime::Committed(time) = time else { return Err(malformed()); };
            let count = u32::from_be_bytes(take(&mut bytes)?) as usize;
            if coordinates.require_aligned().is_err() || time >= Timestamp(i64::MAX - 1) || count == 0 || count > bytes.len() / 16 {
                return Err(malformed());
            }
            let idle_rounds = (0..count).map(|_| IdleRound::decode(&mut bytes)).collect::<Result<Vec<_>>>()?;
            if !bytes.is_empty() { return Err(malformed()); }
            return Ok(Self::Continuing(ContinuingHeader { segment, idle_rounds, time: ContinuingTime::Idle(time),
                coordinates, digest, placed, tenancy, commitment: None }));
        }
        let commitment = match bytes.split_first() {
            None => None,
            Some((&HEADER_RESTORE, digest)) if time == ContinuingTime::Untimed =>
                Some(HeaderCommitment::Restore(digest.try_into().map_err(|_| malformed())?)),
            Some((&CONTROL_MARK, digest)) =>
                Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: digest.try_into().map_err(|_| malformed())? })),
            Some((&CONTROL_XACT, digest)) =>
                Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Xact, digest: digest.try_into().map_err(|_| malformed())? })),
            _ => return Err(malformed()),
        };
        let next = ContinuingHeader { segment, idle_rounds: Vec::new(), time, coordinates, digest, placed, tenancy, commitment };
        if stream == FrameStream::Control && !next.valid_control_stream() { return Err(malformed()); }
        Ok(Self::Continuing(next))
    }

    pub fn decode_genesis(bytes: &[u8]) -> Result<Self> {
        let header = Self::decode(bytes)?;
        matches!(header, Self::Genesis { .. }).then_some(header).ok_or_else(malformed)
    }

    pub fn decode_continuing(bytes: &[u8]) -> Result<Self> {
        let header = Self::decode(bytes)?;
        matches!(header, Self::Continuing(_)).then_some(header).ok_or_else(malformed)
    }

    /// What the frame at `at` binds besides its database.
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        self.coordinates().address(at)
    }

    pub fn commitment(&self, record_leaf: &[u8; 32]) -> Result<[u8; 32]> {
        let header_leaf = hash(b"rtdb/plain-header/v1\0", &[&self.encode()?]);
        Ok(hash(b"rtdb/plain-commit/v1\0", &[&header_leaf, record_leaf]))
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

    /// Checks the writer's seal and this opening at the supplied position in the named segment.
    pub fn matches_seal(&self, genesis: &SegmentGenesis, seal: &BatchSeal, at: Lsn, path: &PlainCommitmentPath) -> Result<bool> {
        let commitment = self.commitment()?;
        Ok(self.header.segment() == genesis.id() && genesis.well_formed() && seal.verifies_plain_commitment(&genesis.header(), at, &commitment, path))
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

/// The offset whose magnitude is `magnitude`, negative where `negative`. A magnitude no `i64` of that sign holds is
/// refused, so a header has one encoding.
fn signed(magnitude: u64, negative: bool) -> Result<i64> {
    if negative {
        0_i64.checked_sub_unsigned(magnitude).ok_or_else(malformed)
    } else {
        i64::try_from(magnitude).map_err(|_| malformed())
    }
}

fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_HEADER, "Invalid committed frame header")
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
        Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(2) }
    }

    fn forked(position: u64, time: Timestamp, filter: Option<FilterDigest>) -> Birth {
        let point = ForkPoint { cut: TimedCut { basis: Cut::new([1; 16], position), system_time: time }, filter };
        Birth::Forked(ForkedBirth::new(DatabaseId([2; 16]), ForkOrigin::Branch { from: point }).unwrap())
    }

    const FLAGS: usize = 2 + 16 + 32;

    fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), tenancy: None, time, coordinates, digest: [1; 32], placed: false, commitment: None })
    }

    fn genesis(birth: Birth, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), tenancy: None, birth, coordinates, digest: [3; 32] }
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
    fn only_a_loss_successor_birth_placed_above_its_log_position_names_its_first_version() {
        let point = ForkPoint { cut: TimedCut { basis: Cut::new([1; 16], 30), system_time: Timestamp(300) }, filter: None };
        let successor = |start| Birth::Forked(ForkedBirth::new(DatabaseId([2; 16]), ForkOrigin::SucceedsLoss {
            lost: DatabaseId([1; 16]), start,
        }).unwrap());
        let base = Lsn(10);
        let placed = FrameCoordinates::aligned_at(base, Version(51)).unwrap();
        assert_eq!(genesis(successor(LossStart::At(point)), placed).succession_first(base), Some(Version(51)), "D′'s F′");
        assert_eq!(genesis(successor(LossStart::At(point)), FrameCoordinates::default()).succession_first(base), None,
            "a successor whose line continues at its log positions has no F′");
        assert_eq!(genesis(successor(LossStart::Empty), placed).succession_first(base), None, "an empty successor starts no line above");
        assert_eq!(genesis(forked(30, Timestamp(300), None), placed).succession_first(base), None, "a fork child is no successor");
        assert_eq!(genesis(created(), placed).succession_first(base), None);
        assert_eq!(continuing(ContinuingTime::Untimed, placed).succession_first(base), None);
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
    fn public_header_contains_only_time_and_a_hiding_digest_for_a_data_frame() {
        let plaintext = b"subject=patient-123;value=yes";
        let first = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Committed(Timestamp(-17)),
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&[1; 32], plaintext),
            placed: false,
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
        let edited = Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(3) };
        assert_ne!(genesis(edited, FrameCoordinates::default()).commitment(&leaf).unwrap(), commit);
        for invalid in [
            Birth::Created { database: DatabaseId::default(), writer_epoch: WriterEpoch(2) },
            Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(0) },
        ] {
            let bad = genesis(invalid, FrameCoordinates::default());
            assert_eq!(bad.encode().unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
    }

    #[test]
    fn loss_birth_round_trips_without_an_invented_start_point() {
        let child = DatabaseId([2; 16]);
        let origin = ForkOrigin::SucceedsLoss { lost: DatabaseId([1; 16]), start: LossStart::Empty };
        let birth = Birth::Forked(ForkedBirth::new(child, origin).unwrap());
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

    fn shard(ordinal: u32) -> FrameStream {
        FrameStream::Shard { shard: std::num::NonZeroU32::new(ordinal).unwrap(), epoch: 5, home_epoch: 9 }
    }

    #[test]
    fn a_home_frame_at_its_own_position_elides_every_coordinate_and_a_terminal_names_its_original_by_version() {
        let header = continuing(ContinuingTime::Terminal(Version(41)), FrameCoordinates::aligned(0));
        let bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 8);
        assert_eq!(bytes[FLAGS], 3, "the time flags carry no coordinate");
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        assert_eq!(header.address(Lsn(42)).unwrap(), FrameAddress { stream: 0, version: Version(42), ordinal: 0 });
    }

    #[test]
    fn control_has_its_own_tag_and_a_reserved_address() {
        let coordinates = FrameCoordinates { stream: FrameStream::Control, offset: -2, ordinal: 3 };
        let header = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed, coordinates, digest: [1; 32], placed: true, commitment: None,
        });
        let bytes = header.encode().unwrap();
        assert_eq!(bytes[FLAGS], CONTROL | OFFSET | NEGATIVE | ORDINAL);
        assert_eq!(bytes.len(), FLAGS + 1 + 8 + 4);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        assert_eq!(header.address(Lsn(10)).unwrap(), FrameAddress { stream: u32::MAX, version: Version(8), ordinal: 3 });
        assert!(coordinates.require_aligned().is_err());

        let mut both_streams = bytes;
        both_streams[FLAGS] |= SHARD;
        assert!(FrameHeader::decode(&both_streams).is_err());
        let mut reserved_shard = continuing(ContinuingTime::Untimed, FrameCoordinates {
            stream: shard(1), ..FrameCoordinates::default()
        }).encode().unwrap();
        reserved_shard[FLAGS + 1..FLAGS + 5].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(FrameHeader::decode(&reserved_shard).is_err());
        assert!(FrameCoordinates { stream: shard(u32::MAX), ..coordinates }.address(Lsn(10)).is_err());
    }

    #[test]
    fn a_frame_round_trips_with_each_coordinate_present_or_elided() {
        let fork = forked(19, Timestamp::MIN, None);
        let created = created();
        for offset in [0, 7, -7, i64::MIN] {
            for stream in [FrameStream::Home, shard(3)] {
                for ordinal in [0, 1] {
                    for (time, birth, restore_digest) in [
                        (ContinuingTime::Committed(Timestamp(3)), None, None),
                        (ContinuingTime::Pending(Timestamp(-3)), None, None),
                        (ContinuingTime::Terminal(Version(12)), None, None),
                        (ContinuingTime::Untimed, Some(fork.clone()), None),
                        (ContinuingTime::Untimed, Some(created.clone()), None),
                        (ContinuingTime::Untimed, None, Some([7; 32])),
                    ] {
                        let coordinates = FrameCoordinates { stream, offset, ordinal };
                        let at_coordinates = |coordinates| match &birth {
                            Some(birth) => genesis(birth.clone(), coordinates),
                            None => FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                                tenancy: None,
                                time, coordinates, digest: [1; 32], placed: false, commitment: restore_digest.map(HeaderCommitment::Restore),
                            }),
                        };
                        let header = at_coordinates(coordinates);
                        let bytes = header.encode().unwrap();
                        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header, "{coordinates:?} {time:?}");
                        let elided = at_coordinates(FrameCoordinates::default()).encode().unwrap();
                        let carried = (offset != 0) as usize * 8 + (stream != FrameStream::Home) as usize * 20 + (ordinal != 0) as usize * 4;
                        assert_eq!(bytes.len(), elided.len() + carried, "{coordinates:?}");
                        let at = Lsn(10_u64.saturating_add(offset.unsigned_abs()));
                        assert_eq!(header.address(at).unwrap(),
                            FrameAddress { stream: stream.ordinal(), version: Version(at.0.checked_add_signed(offset).unwrap()), ordinal });
                    }
                }
            }
        }
    }

    #[test]
    fn a_coordinate_flagged_at_its_elided_value_or_a_truncated_tenancy_is_refused() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::default());
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= OFFSET;
        bytes.extend(0_u64.to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= ORDINAL;
        bytes.extend(0_u32.to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= SHARD;
        bytes.extend(0_u32.to_be_bytes());
        bytes.extend([0; 16]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= NEGATIVE;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header", "a sign with no offset");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= OFFSET;
        bytes.extend((1_u64 << 63).to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header", "a positive offset past i64");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] = (bytes[FLAGS] & !TIME) | TENANCY;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header", "a truncated tenancy commitment");
    }

    #[test]
    fn tenancy_header_opens_before_restore_and_birth_on_version_nine() {
        let coordinates = FrameCoordinates { offset: 5, ordinal: 2, ..FrameCoordinates::default() };
        let tree = TreeRoot::of(&[[5; 32]]);
        let mut header = continuing(ContinuingTime::Untimed, coordinates);
        let FrameHeader::Continuing(next) = &mut header else { unreachable!() };
        next.tenancy = Some(TenancyCommitment { tree, incarnation_marker: Version(8) });
        next.commitment = Some(HeaderCommitment::Restore([6; 32]));
        let bytes = header.encode().unwrap();
        let start = FLAGS + 1 + 8 + 4;
        assert_eq!(bytes[0], 9);
        assert_eq!(bytes[FLAGS], OFFSET | ORDINAL | TENANCY);
        assert_eq!(&bytes[start..start + 32], &tree.root);
        assert_eq!(&bytes[start + 32..start + 40], &1_u64.to_be_bytes());
        assert_eq!(&bytes[start + 40..start + 48], &8_u64.to_be_bytes());
        assert_eq!(bytes[start + 48], HEADER_RESTORE);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        let mut placed = bytes.clone();
        placed[1] |= PLACED;
        assert!(FrameHeader::decode(&placed).is_err());
        let mut empty = bytes;
        empty[start..start + 32].copy_from_slice(&TreeRoot::empty().root);
        empty[start + 32..start + 40].fill(0);
        assert!(FrameHeader::decode(&empty).is_err());

        let birth = Birth::Created {
            database: DatabaseId([1; 16]), writer_epoch: WriterEpoch(1),
        };
        let commitment = TenancyCommitment { tree, incarnation_marker: Version(0) };
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth, coordinates, digest: [3; 32], tenancy: Some(commitment) };
        let bytes = header.encode().unwrap();
        assert_eq!(&bytes[start + 48..], birth.canonical_bytes());
        assert_eq!(FrameHeader::decode_genesis(&bytes).unwrap(), header);
    }

    #[test]
    fn offsets_encode_their_unsigned_magnitude_and_negative_offsets_flag_their_sign() {
        let header = |offset| continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(offset));
        let mut aligned = vec![HEADER_VERSION, CONTINUING];
        aligned.extend([1; 32]);
        aligned.push(1 | OFFSET);
        aligned.extend(3_i64.to_be_bytes());
        aligned.extend(7_u64.to_be_bytes());
        assert_eq!(header(7).encode().unwrap(), aligned, "N = 1: the unsigned offset");
        let mut negative = aligned.clone();
        negative[FLAGS] |= NEGATIVE;
        assert_eq!(header(-7).encode().unwrap(), negative);
        assert_eq!(FrameHeader::decode(&negative).unwrap(), header(-7));
        assert_eq!(header(-7).address(Lsn(12)).unwrap().version, Version(5));
        assert_eq!(header(-7).address(Lsn(6)).unwrap_err().code.name, "rtdb.adapter/frame-header");
        assert_eq!(header(i64::MIN).encode().unwrap()[FLAGS + 1 + 8..], (1_u64 << 63).to_be_bytes());
    }

    #[test]
    fn the_commitment_binds_each_coordinate() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::default());
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        for coordinates in [FrameCoordinates::aligned(1), FrameCoordinates::aligned(-1), FrameCoordinates { ordinal: 1, ..FrameCoordinates::default() },
            FrameCoordinates { stream: shard(1), ..FrameCoordinates::default() }]
        {
            assert_ne!(continuing(ContinuingTime::Committed(Timestamp(3)), coordinates).commitment(&leaf).unwrap(), commit, "{coordinates:?}");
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
            restore_time_micros: Some(400),
        };
        let opening = RestoredRecordOpening { fields, salt: salt_r };
        let digest = opening.digest().unwrap();
        let continuing = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&record_salt, b"full-record-entry"),
            placed: false,
            commitment: Some(HeaderCommitment::Restore(digest)),
        };
        let header = FrameHeader::Continuing(continuing.clone());
        assert!(opening.verifies(&header).unwrap());
        assert!(opening.verifies_digest(digest).unwrap());
        assert!(!opening.verifies_digest([0; 32]).unwrap());
        let invalid = RestoredRecordOpening {
            fields: RestoredControlFields { cap_position: fields.marker_version, ..fields },
            salt: salt_r,
        };
        assert!(!invalid.verifies_digest(digest).unwrap());

        let encoded = opening.encode().unwrap();
        assert_eq!(RestoredRecordOpening::decode(&encoded).unwrap(), opening);
        assert!(!encoded.windows(32).any(|window| window == record_salt));
        assert_ne!(opening.salt, record_salt);

        let mut extra_plaintext = opening.plaintext().unwrap();
        extra_plaintext.push(0);
        assert!(RestoredControlFields::decode_canonical(&extra_plaintext).is_err());
        assert!(restore_digest_from_plaintext(&salt_r, &extra_plaintext).is_err());
        assert!(RestoredRecordOpening::from_plaintext(salt_r, &extra_plaintext).is_err());
        assert!(RestoredRecordOpening::verify_plaintext(&salt_r, &extra_plaintext, &header).is_err());
        let mut extra_encoded = encoded.clone();
        extra_encoded.push(0);
        assert!(RestoredRecordOpening::decode(&extra_encoded).is_err());

        let raw_salt_opening = RestoredRecordOpening { fields, salt: record_salt };
        assert!(!raw_salt_opening.verifies(&header).unwrap());
        let swapped_domain = RestoredRecordOpening { fields, salt: salt_f };
        assert!(!swapped_domain.verifies(&header).unwrap());

        let mut tampered_prev = opening;
        tampered_prev.fields.previous_marker = Some(Version(3));
        assert!(!tampered_prev.verifies(&header).unwrap());

        let mut cleared_prev = opening;
        cleared_prev.fields.previous_marker = None;
        assert!(!cleared_prev.verifies(&header).unwrap());

        let mut tampered_cap = opening;
        tampered_cap.fields.cap_position = Version(3);
        assert!(!tampered_cap.verifies(&header).unwrap());

        let mut tampered_marker = opening;
        tampered_marker.fields.marker_position = Lsn(10);
        assert!(!tampered_marker.verifies(&header).unwrap());

        let bad_kind = FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Committed(Timestamp(950)), ..continuing });
        assert!(bad_kind.encode().is_err());
        assert!(!opening.verifies(&bad_kind).unwrap());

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
                Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(1) },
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
    fn placed_is_bit_0x80_of_the_variant_byte_and_never_rides_on_a_genesis() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(2));
        let FrameHeader::Continuing(inner) = &header else { unreachable!() };
        let placed = FrameHeader::Continuing(ContinuingHeader { placed: true, ..inner.clone() });
        let bytes = placed.encode().unwrap();
        assert_eq!(bytes[1], CONTINUING | PLACED);
        assert_eq!(bytes[2..], header.encode().unwrap()[2..], "nothing else changes");
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), placed);
        assert!(placed.placed() && !header.placed());
        assert_ne!(placed.commitment(&[4; 32]).unwrap(), header.commitment(&[4; 32]).unwrap(), "the seal binds the bit");
        let mut genesis_bytes = genesis(created(), FrameCoordinates::default()).encode().unwrap();
        genesis_bytes[1] |= PLACED;
        assert_eq!(FrameHeader::decode(&genesis_bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn a_control_commitment_round_trips_at_the_length_of_a_restore_commitment_and_never_beside_one() {
        let at = |commitment| FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed, coordinates: FrameCoordinates::aligned(1), digest: [1; 32], placed: true, commitment,
        });
        let mark = at(Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: mark_fold_digest(b"fold") })));
        let xact = at(Some(HeaderCommitment::Control(ControlCommitment {
            kind: ControlKind::Xact, digest: xact_control_digest(Version(9), 1, &[2, 1, 0]),
        })));
        let restore = at(Some(HeaderCommitment::Restore([7; 32])));
        for header in [&mark, &xact] {
            let bytes = header.encode().unwrap();
            assert_eq!(bytes.len(), restore.encode().unwrap().len());
            assert!(bytes.len() <= CONTINUING_FRAME_HEADER_MAX_BYTES);
            assert_eq!(FrameHeader::decode(&bytes).unwrap(), *header);
        }
        assert_eq!(mark.control().unwrap().kind, ControlKind::Mark);
        assert_eq!(xact.control().unwrap().kind, ControlKind::Xact);
        assert!(mark.restore_digest().is_none() && restore.control().is_none());
        assert_eq!(xact_control_digest(Version(9), 1, &[2, 1, 0]), xact_control_digest(Version(9), 1, &[0, 1, 2]), "participants are a set");
        assert_ne!(xact_control_digest(Version(9), 1, &[0, 1]), xact_control_digest(Version(10), 1, &[0, 1]));
        let mut bytes = mark.encode().unwrap();
        let tail = bytes.len() - 33;
        bytes[tail] = 0x43;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header", "an unknown control kind");
        let mut bytes = mark.encode().unwrap();
        bytes.extend([2]);
        bytes.extend([7; 32]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header", "a second commitment");
        let timed_restore = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Committed(Timestamp(1)), coordinates: FrameCoordinates::default(), digest: [1; 32], placed: false,
            commitment: Some(HeaderCommitment::Restore([7; 32])),
        });
        assert!(timed_restore.encode().is_err(), "a restore commitment stays untimed");
    }
}
