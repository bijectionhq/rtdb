//! Public metadata authenticated by the log writer's batch seal.

use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use logkeeper_contract::Lsn;
use rtdb_history::lineage::FilterDigest;
use rtdb_value::{error::{Anomaly, Result}, lineage::ForkFilter, coord::Version, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreatedBirth {
    pub database: Uuid,
    pub history: Uuid,
    pub writer_epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkBirthCut {
    pub child: Uuid,
    pub parent: Uuid,
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkBirth {
    pub cut: ForkBirthCut,
    pub filter_digest: Option<FilterDigest>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameBirth {
    Created(CreatedBirth),
    Forked(ForkBirth),
}

impl FrameBirth {
    pub fn database(&self) -> Uuid {
        match self {
            Self::Created(created) => created.database,
            Self::Forked(fork) => fork.cut.child,
        }
    }

    pub fn created(&self) -> Option<CreatedBirth> {
        match self {
            Self::Created(created) => Some(*created),
            Self::Forked(_) => None,
        }
    }

    pub fn forked(&self) -> Option<&ForkBirth> {
        match self {
            Self::Created(_) => None,
            Self::Forked(fork) => Some(fork),
        }
    }

    pub fn filter_digest(&self) -> Option<[u8; 32]> {
        self.forked().and_then(|fork| fork.filter_digest).map(|digest| digest.0)
    }
}

pub struct ForkBirthRecord<'a> {
    pub cut: ForkBirthCut,
    pub filter: Option<&'a ForkFilter>,
}

pub enum BirthRecord<'a> {
    Created(CreatedBirth),
    Forked(ForkBirthRecord<'a>),
}

/// Public facts supplied by the appender before committing to the opaque record payload.
pub enum HeaderInput<'a> {
    Genesis(BirthRecord<'a>),
    Continuing(ContinuingTime),
    Restored(RestoredControlFields),
}

impl<'a> HeaderInput<'a> {
    pub fn filter(&self) -> Option<&'a ForkFilter> {
        match self {
            Self::Genesis(BirthRecord::Forked(fork)) => fork.filter,
            Self::Genesis(BirthRecord::Created(_)) | Self::Continuing(_) | Self::Restored(_) => None,
        }
    }
}

pub struct ForkFilterOpening {
    pub filter: ForkFilter,
    pub salt: [u8; 32],
}

impl ForkFilterOpening {
    pub fn verifies(&self, birth: &ForkBirth) -> Result<bool> {
        Ok(birth.filter_digest == Some(FilterDigest(fork_filter_digest(&self.salt, &self.filter)?)))
    }
}

/// The four control fields of a `Record::Restored` frame opened through `FrameHeader.restore_digest`.
/// `restore_time_micros` is the shared restore-cap cut time already public in `Heads`, never a wall clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredControlFields {
    pub marker_position: u64,
    pub cap_position: u64,
    pub cap_time_micros: Option<i64>,
    pub previous_marker: Option<u64>,
    pub restore_time_micros: Option<i64>,
}

const CANONICAL_RESTORE_VERSION: u8 = 1;

impl RestoredControlFields {
    pub fn valid(&self) -> bool {
        self.marker_position > 0
            && self.cap_position < self.marker_position
            && (self.cap_position > 0 || (self.cap_time_micros.is_none() && self.restore_time_micros.is_none()))
            && self.previous_marker.is_none_or(|prev| prev > 0 && prev < self.marker_position)
            && self.restore_time_micros == self.cap_time_micros
    }

    /// Closed canonical encoding of `{marker, cap, previous_marker, restore_time}`: no other fields,
    /// no padding, no tenant-derived bytes.
    pub fn encode_canonical(&self) -> Result<Vec<u8>> {
        if !self.valid() {
            return Err(malformed());
        }
        let mut bytes = Vec::with_capacity(1 + 8 + 8 + 9 + 9 + 9);
        bytes.push(CANONICAL_RESTORE_VERSION);
        bytes.extend_from_slice(&self.marker_position.to_be_bytes());
        bytes.extend_from_slice(&self.cap_position.to_be_bytes());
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
                bytes.extend_from_slice(&prev.to_be_bytes());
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

    /// Decodes the closed canonical encoding of `{marker, cap, previous_marker, restore_time}`,
    /// refusing any trailing or extra bytes.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self> {
        let mut cursor = bytes.strip_prefix(&[CANONICAL_RESTORE_VERSION]).ok_or_else(malformed)?;
        let marker_position = u64::from_be_bytes(take(&mut cursor)?);
        let cap_position = u64::from_be_bytes(take(&mut cursor)?);
        let cap_time_micros = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(i64::from_be_bytes(take(&mut cursor)?)),
            _ => return Err(malformed()),
        };
        let previous_marker = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(u64::from_be_bytes(take(&mut cursor)?)),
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

    pub fn verifies(&self, header: &FrameHeader) -> Result<bool> {
        if !self.fields.valid() || !matches!(header, FrameHeader::Continuing(next) if next.time == ContinuingTime::Untimed) {
            return Ok(false);
        }
        Ok(header.restore_digest() == Some(self.digest()?))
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
}

impl FrameStream {
    /// The stream's ordinal: 0 for home.
    pub fn ordinal(self) -> u32 {
        match self {
            Self::Home => 0,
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

/// A one-stream reader refuses frames that require multiplexed placement.
pub const SHARD_FRAME_UNSUPPORTED: &str = "rtdb/shard-frame-unsupported";

impl FrameCoordinates {
    /// Home's frame in a stream whose versions are the log positions plus `offset`: in that aligned stream every frame
    /// has a version of its own, so its ordinal is 0.
    pub fn aligned(offset: i64) -> Self {
        Self { stream: FrameStream::Home, offset, ordinal: 0 }
    }

    /// Home's alignment at an authenticated predecessor cut.
    pub fn aligned_at(at: Lsn, version: Version) -> Result<Self> {
        let offset = version.0.checked_sub(at.0).and_then(|offset| i64::try_from(offset).ok());
        offset.map(Self::aligned).ok_or_else(|| Anomaly::fault(
            "rtdb/version-unmapped", "The predecessor cut is outside the aligned frame offset range",
        ))
    }

    /// The coordinates that a one-stream replay can use as its own alignment.
    pub fn require_aligned(self) -> Result<Self> {
        if self.offset >= 0 && self == Self::aligned(self.offset) {
            return Ok(self);
        }
        Err(Anomaly::unsupported(SHARD_FRAME_UNSUPPORTED, format!(
            "A frame of stream {} at ordinal {} and offset {} is not supported at N = 1",
            self.stream.ordinal(), self.ordinal, self.offset,
        )))
    }

    /// The version of the frame at its log position.
    pub fn version(&self, at: Lsn) -> Result<Version> {
        at.0.checked_add_signed(self.offset).map(Version).ok_or_else(|| Anomaly::fault(
            "rtdb/version-unmapped", "A log position's version is outside the version range",
        ))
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
        self.lsn(version).ok_or_else(|| Anomaly::fault("rtdb/version-unmapped", "A version names no record of this stream"))
    }

    pub fn check_aligned(&self, at: Lsn, version: Version) -> Result<()> {
        if self.version(at).is_ok_and(|at_version| at_version == version) {
            return Ok(());
        }
        Err(Anomaly::fault("rtdb/stream-misaligned", format!(
            "The record at log position {} holds version {}, not the one at the stream's offset {}",
            at.0, version.0, self.offset,
        )))
    }

    /// What the frame at its log position binds besides its database.
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        let version = self.version(at).map_err(|_| malformed())?;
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

const HEADER_VERSION: u8 = 7;
const GENESIS: u8 = 0;
const CONTINUING: u8 = 1;
const BIRTH_CREATED: u8 = 0;
const BIRTH_FORKED: u8 = 1;
const HEADER_RESTORE: u8 = 2;
const TIME: u8 = 0x0f;
const OFFSET: u8 = 0x10;
const SHARD: u8 = 0x20;
const ORDINAL: u8 = 0x40;
/// With [`OFFSET`]: the offset is negative and its bytes are its magnitude.
const NEGATIVE: u8 = 0x80;

/// Public facts authenticated by the writer's seal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameHeader {
    Genesis {
        birth: FrameBirth,
        coordinates: FrameCoordinates,
        digest: [u8; 32],
    },
    Continuing(ContinuingHeader),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuingHeader {
    pub time: ContinuingTime,
    pub coordinates: FrameCoordinates,
    pub digest: [u8; 32],
    pub restore_digest: Option<[u8; 32]>,
}

impl ContinuingHeader {
    pub fn system_time(&self) -> Option<Timestamp> {
        match self.time {
            ContinuingTime::Committed(time) => Some(time),
            ContinuingTime::Untimed | ContinuingTime::Pending(_) | ContinuingTime::Terminal(_) => None,
        }
    }
}

impl FrameHeader {
    pub fn birth(&self) -> Option<&FrameBirth> {
        match self {
            Self::Genesis { birth, .. } => Some(birth),
            Self::Continuing(_) => None,
        }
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
            Self::Continuing(header) => header.restore_digest,
        }
    }

    /// The version, header variant and hiding digest precede the time and coordinate flags.
    /// Present times and coordinates follow the flags, then any birth or restore commitment.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![HEADER_VERSION];
        let time = match self {
            Self::Genesis { .. } => {
                bytes.push(GENESIS);
                ContinuingTime::Untimed
            }
            Self::Continuing(header) => {
                bytes.push(CONTINUING);
                header.time
            }
        };
        bytes.extend(self.digest());
        let FrameCoordinates { stream, offset, ordinal } = self.coordinates();
        let mut tag = match time {
            ContinuingTime::Untimed => 0,
            ContinuingTime::Committed(_) => 1,
            ContinuingTime::Pending(_) => 2,
            ContinuingTime::Terminal(_) => 3,
        };
        if offset != 0 { tag |= OFFSET; }
        if offset < 0 { tag |= NEGATIVE; }
        if stream != FrameStream::Home { tag |= SHARD; }
        if ordinal != 0 { tag |= ORDINAL; }
        bytes.push(tag);
        match time {
            ContinuingTime::Untimed => {}
            ContinuingTime::Committed(time) | ContinuingTime::Pending(time) => bytes.extend(time.0.to_be_bytes()),
            ContinuingTime::Terminal(original) => bytes.extend(original.0.to_be_bytes()),
        }
        if offset != 0 { bytes.extend(offset.unsigned_abs().to_be_bytes()); }
        if let FrameStream::Shard { shard, epoch, home_epoch } = stream {
            bytes.extend(shard.get().to_be_bytes());
            bytes.extend(epoch.to_be_bytes());
            bytes.extend(home_epoch.to_be_bytes());
        }
        if ordinal != 0 { bytes.extend(ordinal.to_be_bytes()); }
        if let Some(digest) = self.restore_digest() {
            if time != ContinuingTime::Untimed {
                return Err(malformed());
            }
            bytes.push(HEADER_RESTORE);
            bytes.extend(digest);
            return Ok(bytes);
        }
        let Some(birth) = self.birth() else { return Ok(bytes); };
        match birth {
            FrameBirth::Created(created) => {
                if created.database.is_nil() || created.history.is_nil() || created.writer_epoch == 0 {
                    return Err(malformed());
                }
                bytes.push(BIRTH_CREATED);
                bytes.extend(created.database.as_bytes());
                bytes.extend(created.history.as_bytes());
                bytes.extend(created.writer_epoch.to_be_bytes());
            }
            FrameBirth::Forked(birth) => {
                bytes.push(BIRTH_FORKED);
                bytes.extend(birth.cut.child.as_bytes());
                bytes.extend(birth.cut.parent.as_bytes());
                bytes.extend(birth.cut.position.to_be_bytes());
                match birth.cut.time_micros {
                    None => bytes.push(0),
                    Some(time) => {
                        bytes.push(1);
                        bytes.extend(time.to_be_bytes());
                    }
                }
                if let Some(digest) = birth.filter_digest { bytes.extend(digest.0); }
            }
        }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes.strip_prefix(&[HEADER_VERSION]).ok_or_else(malformed)?;
        let continuing = match take::<1>(&mut bytes)? {
            [GENESIS] => false,
            [CONTINUING] => true,
            _ => return Err(malformed()),
        };
        let digest = take(&mut bytes)?;
        let [tag] = take(&mut bytes)?;
        if tag & !(TIME | OFFSET | SHARD | ORDINAL | NEGATIVE) != 0 { return Err(malformed()); }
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
        let stream = if tag & SHARD != 0 {
            let shard = std::num::NonZeroU32::new(u32::from_be_bytes(take(&mut bytes)?)).ok_or_else(malformed)?;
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
        let (birth, restore_digest) = if bytes.is_empty() {
            (None, None)
        } else {
            let (&tag_kind, bytes) = bytes.split_first().ok_or_else(malformed)?;
            match tag_kind {
                BIRTH_CREATED => {
                    let (database, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
                    let (history, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
                    let (writer_epoch, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
                    let database = Uuid::from_bytes(*database);
                    let history = Uuid::from_bytes(*history);
                    let writer_epoch = u64::from_be_bytes(*writer_epoch);
                    if !rest.is_empty() || database.is_nil() || history.is_nil() || writer_epoch == 0 {
                        return Err(malformed());
                    }
                    (Some(FrameBirth::Created(CreatedBirth { database, history, writer_epoch })), None)
                }
                BIRTH_FORKED => {
                    let (child, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
                    let (parent, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
                    let (position, bytes) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
                    let (time_micros, digest) = match bytes.split_first() {
                        Some((0, digest)) => (None, digest),
                        Some((1, bytes)) => {
                            let (time, digest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
                            (Some(i64::from_be_bytes(*time)), digest)
                        }
                        _ => return Err(malformed()),
                    };
                    (Some(FrameBirth::Forked(ForkBirth {
                        cut: ForkBirthCut {
                            child: Uuid::from_bytes(*child), parent: Uuid::from_bytes(*parent),
                            position: u64::from_be_bytes(*position), time_micros,
                        },
                        filter_digest: if digest.is_empty() { None } else { Some(FilterDigest(digest.try_into().map_err(|_| malformed())?)) },
                    })), None)
                }
                HEADER_RESTORE => {
                    if time != ContinuingTime::Untimed {
                        return Err(malformed());
                    }
                    let (digest, rest) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
                    if !rest.is_empty() {
                        return Err(malformed());
                    }
                    (None, Some(*digest))
                }
                _ => return Err(malformed()),
            }
        };
        match (continuing, birth, restore_digest) {
            (false, Some(birth), None) if time == ContinuingTime::Untimed =>
                Ok(Self::Genesis { birth, coordinates, digest }),
            (true, None, restore_digest) =>
                Ok(Self::Continuing(ContinuingHeader { time, coordinates, digest, restore_digest })),
            _ => Err(malformed()),
        }
    }

    /// What the frame at `at` binds besides its database.
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        self.coordinates().address(at)
    }

    pub fn commitment(&self, record_leaf: &[u8; 32]) -> Result<[u8; 32]> {
        let header_leaf = hash(b"logkeeper/plain-header/v1\0", &[&self.encode()?]);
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
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = self.record_leaf.to_vec();
        bytes.extend(self.header.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (record_leaf, header) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        Ok(Self { header: FrameHeader::decode(header)?, record_leaf: *record_leaf })
    }

    pub fn commitment(&self) -> Result<[u8; 32]> {
        self.header.commitment(&self.record_leaf)
    }
}

pub fn record_leaf(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"logkeeper/plain-record/v1\0", &[salt, plaintext])
}

pub fn hiding_digest(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"rtdb/frame-digest/v1\0", &[salt, plaintext])
}

pub fn fork_filter_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/fork-filter-salt/v1\0", &[record_salt])
}

pub fn fork_filter_digest(salt_f: &[u8; 32], filter: &ForkFilter) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/fork-filter/v2\0", &[salt_f, &filter.split_bytes()?]))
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
    Anomaly::fault("rtdb.adapter/frame-header", "Invalid committed frame header")
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLAGS: usize = 2 + 32;

    fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader { time, coordinates, digest: [1; 32], restore_digest: None })
    }

    fn genesis(birth: FrameBirth, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Genesis { birth, coordinates, digest: [3; 32] }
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
        assert_eq!(stream.own_lsn(Version(9)).unwrap_err().code, "rtdb/version-unmapped");
        assert_eq!(stream.version(Lsn(u64::MAX)).unwrap_err().code, "rtdb/version-unmapped");
        stream.check_aligned(Lsn(4), Version(14)).unwrap();
        assert_eq!(stream.check_aligned(Lsn(4), Version(4)).unwrap_err().code, "rtdb/stream-misaligned");
        assert_eq!(stream.check_aligned(Lsn(14), Version(4)).unwrap_err().code, "rtdb/stream-misaligned");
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
            assert_eq!(refused.require_aligned().unwrap_err().code, SHARD_FRAME_UNSUPPORTED, "{refused:?}");
        }
    }

    #[test]
    fn a_predecessor_cut_fixes_a_representable_alignment() {
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(7)).unwrap(), FrameCoordinates::default());
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(17)).unwrap(), FrameCoordinates::aligned(10));
        for (at, version) in [(7, 6), (0, (i64::MAX as u64) + 1)] {
            assert_eq!(FrameCoordinates::aligned_at(Lsn(at), Version(version)).unwrap_err().code, "rtdb/version-unmapped");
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
        let first = ContinuingHeader {
            time: ContinuingTime::Committed(Timestamp(-17)),
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&[1; 32], plaintext),
            restore_digest: None,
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
        let birth = FrameBirth::Forked(ForkBirth {
            cut: ForkBirthCut { child: Uuid::from_u128(2), parent: Uuid::from_u128(1), position: 19, time_micros: Some(-7) },
            filter_digest: Some(FilterDigest([5; 32])),
        });
        let header = genesis(birth, FrameCoordinates::default());
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap().commitment(&leaf).unwrap(), commit);
        let mut edited = header.clone();
        let FrameHeader::Genesis { birth: FrameBirth::Forked(fork), .. } = &mut edited else { panic!("fork birth") };
        fork.cut.position += 1;
        assert_ne!(edited.commitment(&leaf).unwrap(), commit);
        let mut edited = header.clone();
        let FrameHeader::Genesis { birth: FrameBirth::Forked(fork), .. } = &mut edited else { panic!("fork birth") };
        fork.filter_digest = Some(FilterDigest([6; 32]));
        assert_ne!(edited.commitment(&leaf).unwrap(), commit);
    }

    #[test]
    fn created_header_binds_database_history_and_writer_epoch() {
        let birth = FrameBirth::Created(CreatedBirth {
            database: Uuid::from_u128(2), history: Uuid::from_u128(3), writer_epoch: 2,
        });
        let header = genesis(birth, FrameCoordinates::default());
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        assert_eq!(FrameHeader::decode(&bytes).unwrap().commitment(&leaf).unwrap(), commit);
        let mut edited = header.clone();
        let FrameHeader::Genesis { birth: FrameBirth::Created(created), .. } = &mut edited else { panic!("created birth") };
        created.history = Uuid::from_u128(9);
        assert_ne!(edited.commitment(&leaf).unwrap(), commit);
        for invalid in [
            CreatedBirth { database: Uuid::nil(), history: Uuid::from_u128(3), writer_epoch: 2 },
            CreatedBirth { database: Uuid::from_u128(2), history: Uuid::nil(), writer_epoch: 2 },
            CreatedBirth { database: Uuid::from_u128(2), history: Uuid::from_u128(3), writer_epoch: 0 },
        ] {
            let bad = genesis(FrameBirth::Created(invalid), FrameCoordinates::default());
            assert_eq!(bad.encode().unwrap_err().code, "rtdb.adapter/frame-header");
        }
    }

    #[test]
    fn pre_cutover_headers_are_refused() {
        for version in [3, 4, 5] {
            let mut legacy = vec![version];
            legacy.extend(21_i64.to_be_bytes());
            legacy.extend([3; 32]);
            legacy.push(1);
            assert_eq!(FrameHeader::decode(&legacy).unwrap_err().code, "rtdb.adapter/frame-header");
        }
        let mut v6 = vec![6, CONTINUING];
        v6.extend(21_i64.to_be_bytes());
        v6.extend([3; 32]);
        v6.push(1);
        assert_eq!(FrameHeader::decode(&v6).unwrap_err().code, "rtdb.adapter/frame-header");
    }

    #[test]
    fn a_genesis_header_refuses_an_entry_time() {
        let header = genesis(
            FrameBirth::Created(CreatedBirth {
                database: Uuid::from_u128(2),
                history: Uuid::from_u128(3),
                writer_epoch: 2,
            }),
            FrameCoordinates::default(),
        );
        let mut bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 1 + 16 + 16 + 8);
        for invalid in [&bytes[..FLAGS + 1], &bytes[..FLAGS]] {
            assert_eq!(FrameHeader::decode(invalid).unwrap_err().code, "rtdb.adapter/frame-header");
        }
        bytes[FLAGS] = 1;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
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
        let created = genesis(FrameBirth::Created(CreatedBirth {
            database: Uuid::from_u128(2),
            history: Uuid::from_u128(3),
            writer_epoch: 2,
        }), FrameCoordinates::default()).encode().unwrap();
        let mut bytes = continuing(ContinuingTime::Untimed, FrameCoordinates::default()).encode().unwrap();
        bytes.extend_from_slice(&created[FLAGS + 1..]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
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
        bytes.extend(ForkFilter::prefix(b"orders/").split_bytes().unwrap());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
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
    fn a_frame_round_trips_with_each_coordinate_present_or_elided() {
        let fork = FrameBirth::Forked(ForkBirth {
            cut: ForkBirthCut { child: Uuid::from_u128(2), parent: Uuid::from_u128(1), position: 19, time_micros: None },
            filter_digest: None,
        });
        let created = FrameBirth::Created(CreatedBirth {
            database: Uuid::from_u128(2), history: Uuid::from_u128(3), writer_epoch: 2,
        });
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
                            None => FrameHeader::Continuing(ContinuingHeader {
                                time, coordinates, digest: [1; 32], restore_digest,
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
    fn a_coordinate_flagged_at_its_elided_value_or_an_unknown_flag_is_refused() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::default());
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= OFFSET;
        bytes.extend(0_u64.to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= ORDINAL;
        bytes.extend(0_u32.to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= SHARD;
        bytes.extend(0_u32.to_be_bytes());
        bytes.extend([0; 16]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= NEGATIVE;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header", "a sign with no offset");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] |= OFFSET;
        bytes.extend((1_u64 << 63).to_be_bytes());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header", "a positive offset past i64");
        let mut bytes = header.encode().unwrap();
        bytes[FLAGS] = (bytes[FLAGS] & !TIME) | 4;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header", "an unknown kind");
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
        assert_eq!(header(-7).address(Lsn(6)).unwrap_err().code, "rtdb.adapter/frame-header");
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
            marker_position: 9,
            cap_position: 4,
            cap_time_micros: Some(400),
            previous_marker: Some(5),
            restore_time_micros: Some(400),
        };
        let opening = RestoredRecordOpening { fields, salt: salt_r };
        let digest = opening.digest().unwrap();
        let continuing = ContinuingHeader {
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&record_salt, b"full-record-entry"),
            restore_digest: Some(digest),
        };
        let header = FrameHeader::Continuing(continuing.clone());
        assert!(opening.verifies(&header).unwrap());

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
        tampered_prev.fields.previous_marker = Some(3);
        assert!(!tampered_prev.verifies(&header).unwrap());

        let mut cleared_prev = opening;
        cleared_prev.fields.previous_marker = None;
        assert!(!cleared_prev.verifies(&header).unwrap());

        let mut tampered_cap = opening;
        tampered_cap.fields.cap_position = 3;
        assert!(!tampered_cap.verifies(&header).unwrap());

        let mut tampered_marker = opening;
        tampered_marker.fields.marker_position = 10;
        assert!(!tampered_marker.verifies(&header).unwrap());

        let bad_kind = FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Committed(Timestamp(950)), ..continuing });
        assert!(bad_kind.encode().is_err());
        assert!(!opening.verifies(&bad_kind).unwrap());

        let mut restore_as_genesis = header.encode().unwrap();
        restore_as_genesis[1] = GENESIS;
        assert!(FrameHeader::decode(&restore_as_genesis).is_err());

        let filter = ForkFilter::prefix(b"orders/");
        let v1_digest = hash(b"rtdb/fork-filter/v1\0", &[&record_salt, &filter.split_bytes().unwrap()]);
        let v2_digest = fork_filter_digest(&salt_f, &filter).unwrap();
        assert_ne!(v1_digest, v2_digest);
        let birth_v2 = ForkBirth {
            cut: ForkBirthCut { child: Uuid::from_u128(2), parent: Uuid::from_u128(1), position: 4, time_micros: None },
            filter_digest: Some(FilterDigest(v2_digest)),
        };
        assert!(ForkFilterOpening { filter: filter.clone(), salt: salt_f }.verifies(&birth_v2).unwrap());
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: record_salt }.verifies(&birth_v2).unwrap());
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: salt_r }.verifies(&birth_v2).unwrap());
        let birth_v1 = ForkBirth { filter_digest: Some(FilterDigest(v1_digest)), ..birth_v2 };
        assert!(!ForkFilterOpening { filter: filter.clone(), salt: record_salt }.verifies(&birth_v1).unwrap());
        assert!(!ForkFilterOpening { filter, salt: salt_f }.verifies(&birth_v1).unwrap());
    }
}
