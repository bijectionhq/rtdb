//! Root objects and the root a `Cold` head names (SPEC r4 §3.1, §6.1, §9 Q16 and Q17).
//!
//! Every root a writer cuts is also an object `db/<db>/roots/<through>`, with `through` zero-padded to a fixed width so
//! that the newest root of an awake database is the last name one listing returns.
//! A root carries the position its image is exact at and the last masking position at or below it, from which the next
//! segment's genesis takes its `masking_base`, and the database's fork depth, which no other record keeps once a fork
//! child has a root of its own.
//! Every root names its `RootBasis` (IDEAL §0.2): a flush root the `Committed` checkpoint its writer took at its
//! `through`, an empty database's birth root `Empty`, or a fork child's `Fork` over its parent's checkpoint and cap.
//! A checkpoint names its root by digest, so the
//! basis is kept beside the root bytes in the root object rather than inside them ([`RootObject`]), and the history's
//! chain digest at the root's `through` is the basis's.
//! A birth root, an empty database's or a fork child's `ForkRoot`, is its root object at key position zero, written
//! before its head exists: a failover's genesis walk names a root by digest alone, so the bytes of every root a head
//! ever held have to be found by listing.
//! A fork child's log starts a fresh chain at its cap, the position of the parent publication it inherits, so the
//! child's positions are its parent's up to the cap and its own after it.

use rtdb_unit_store::unit_store::UnitStore;
pub mod fetch;
pub mod publication;
pub mod recovery;
pub mod retained;
pub use fetch::{ParentLogs, ParentRoots, RootFetchOutcome, STORE_BOUND, SyncFetchFallback, fetch_from_store, fetched_cold_head};

use rtdb_store::ObjectRead;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_value::schema::Schema;
use crate::history::edep_cover::{EdepCoverSection, EdepCoverStamp};
use rtdb_format::census::CensusRegister;
use rtdb_history::history_pin::MAX_HISTORY_WINDOW;
use rtdb_unit_store::passthrough::Passthrough;
use rtdb_blob::key::ObjectKey;
use logkeeper_contract::{
    Checkpoint, Digest32, DurablePoint, EMPTY_CHAIN, Head, Lsn, Next, RootBasis, SegmentId, chain_fold_leaves, root_digest,
};
use rtdb_log::{Witnessed, fork_child};
use {rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_value::hash::Digest, crate::catalog::publish::RootPublish};
use uuid::Uuid;

/// The format of a `Cold` head's root bytes (L8). Format 1 carried no fork depth and no fork cut; format 2 no birth
/// history window; format 4 a log chain digest, which the head's `RootBasis` now carries instead; format 5 a fork root
/// with neither the parent root's digest nor the last masking position at the cut; format 6 a fork root whose log
/// continued from the root it inherits; format 7 a fork root naming the parent root and position its log continued
/// after, which its `RootBasis::Fork` now names alone. Format 8 had only shared fork roots, and format 9 omitted the
/// selection from filtered fork roots; format 17 omitted the independent fork birth timestamp.
/// Format 18 carried the retired application history label on empty roots.
const FORMAT: u8 = 19;

/// The format of a root object: the root bytes and the basis beside them ([`RootObject`]).
const OBJECT_FORMAT: u8 = 1;

const EMPTY: u8 = 0;
const ROOT: u8 = 1;
const FORK: u8 = 2;
const COVERED_BIRTH: u8 = 3;

/// A root: the catalog its `publish` names, exact at `through`, with `last_masking` the newest masking position at or
/// below `through`, of a database `depth` forks deep.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef {
    pub root_publish: RootPublish,
    pub through: Lsn,
    pub last_masking: Lsn,
    pub depth: u32,
}

/// The parent's held cut a fork child opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCut {
    Head,
    AsOf(Timestamp),
    Exact { position: u64, time: Timestamp, cap: Option<Timestamp> },
    /// A loss successor of `lost`: it stays parked until `lost`'s checked `End` names it as its lost successor.
    /// `lost` is the parent when the successor forks the lost database's checkpoint, and the lost fork child when it
    /// inherits that child's fork root.
    DeclaredLoss { lost: Uuid },
}

/// A fork child's root: `parent`'s publication at `at` with top-page digest `root`, which the child inherits, read as of
/// its `cut`. The child's `RootBasis::Fork` names the checkpoint of the parent root object holding that publication and
/// caps it at `at`, the one copy of the cap; the child's log starts a fresh chain there.
/// `depth` counts the inherited chain before any projection into a child-owned catalog.
/// `window` is the history window the creator chose for the child.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkRoot {
    pub parent: Uuid,
    pub at: u64,
    pub root: Digest,
    pub cut: ForkCut,
    pub depth: u32,
    pub window: Duration,
    pub birth_time: Timestamp,
    pub filtered: Option<FilteredFork>,
    pub shared: Option<CappedFork>,
    pub edep_cover: Option<EdepCoverStamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CappedFork {
    pub owner: Uuid,
    pub digest: Digest,
    pub time: Timestamp,
}

/// The projected catalog and the exact cut it reads. The parent's checkpoint bytes supply RootFetch even after its
/// catalog has been collected. A declared-loss successor keeps the same projected catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilteredFork {
    pub owner: Uuid,
    pub digest: Digest,
    pub position: u64,
    pub time: Timestamp,
    pub filter_digest: Digest,
    pub sealed_filter: Bytes,
    pub parent_root: Bytes,
}

impl ForkRoot {
    pub fn filtered_child(&self, parent: Uuid, child: Uuid) -> Option<&FilteredFork> {
        self.filtered.as_ref().filter(|birth| self.parent == parent && birth.owner == child)
    }
}


impl ForkRoot {
    /// The parent system time the child reads its inherited root as of, within the cap its basis names.
    pub fn as_of(&self) -> Option<Timestamp> {
        match self.cut {
            ForkCut::AsOf(cap) => Some(cap),
            ForkCut::Exact { cap, .. } => cap,
            ForkCut::Head => None,
            ForkCut::DeclaredLoss { .. } => self.shared.as_ref().map(|image| image.time),
        }
    }

    pub fn catalog_owner(&self) -> Uuid {
        self.filtered.as_ref().map(|image| image.owner)
            .or_else(|| self.shared.as_ref().map(|image| image.owner)).unwrap_or(self.parent)
    }

    fn check_catalog(&self) -> Result<()> {
        let time = match self.cut {
            ForkCut::Exact { time, .. } => Some(time),
            _ => self.as_of(),
        };
        match (&self.filtered, &self.shared, time) {
            (None, Some(image), Some(time)) if image.time == time && image.owner != self.parent => Ok(()),
            (Some(_), None, _) | (None, None, None) => Ok(()),
            _ => Err(malformed("a capped shared fork must name its recorded catalog at the cap")),
        }
    }

    pub fn catalog_root(&self) -> rtdb_value::object::ObjectRef {
        rtdb_value::object::ObjectRef {
            name: crate::catalog::root_name(crate::catalog::database_id(self.catalog_owner()), rtdb_value::coord::Lsn(self.at)),
            digest: self.filtered.as_ref().map(|image| image.digest)
                .or_else(|| self.shared.as_ref().map(|image| image.digest)).unwrap_or(self.root),
        }
    }

    pub fn checkpoint_image(&self, parent: &Checkpoint) -> Result<Option<ColdImage>> {
        let Some(image) = &self.filtered else { return Ok(None); };
        let root = ColdRoot::decode(&image.parent_root)?;
        if !parent.names(&image.parent_root)
            || !matches!(&root, ColdRoot::Root(root) if root.root_publish.through.0 == self.at && root.root_publish.root == self.root)
        {
            return Err(malformed("a filtered fork's checkpoint names another parent root"));
        }
        ColdImage::of(&root, RootBasis::Checkpoint(Box::new(parent.clone()))).map(Some)
    }
}

/// What a `Cold` head's root bytes decode to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColdRoot {
    /// A database created empty, keeping superseded versions for `window` from its first cut.
    /// A loss successor names the never-flushed predecessor and stays parked until its checked `End` names the successor.
    Empty { window: Duration, lost: Option<Uuid>, census: CensusRegister, edep_cover: Option<EdepCoverStamp> },
    Root(RootRef),
    Fork(ForkRoot),
}

/// Decodes a `Cold` head's root bytes through [`ColdRoot::decode`] and returns its committed system time,
/// propagating decode errors instead of swallowing them.
pub fn cold_root_time(bytes: &[u8]) -> Result<Option<i64>> {
    let time = match ColdRoot::decode(bytes)? {
        ColdRoot::Root(root) => Some(root.root_publish.t_through),
        ColdRoot::Fork(root) => root.as_of(),
        ColdRoot::Empty { .. } => None,
    };
    Ok(time.filter(|time| *time != Timestamp::MIN).map(|time| time.0))
}

/// A root object as the store holds it: the root bytes a head names, digested by its checkpoint, and the basis that
/// makes them checkable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootObject {
    pub root: Bytes,
    pub basis: RootBasis,
}

impl RootObject {
    pub fn encode(&self) -> Result<Bytes> {
        let length = u32::try_from(self.root.len()).map_err(|_| malformed("a root exceeds the object range"))?;
        let mut bytes = BytesMut::with_capacity(5 + self.root.len());
        bytes.put_u8(OBJECT_FORMAT);
        bytes.put_u32(length);
        bytes.put_slice(&self.root);
        let mut basis = Vec::new();
        self.basis.put(&mut basis);
        bytes.put_slice(&basis);
        Ok(bytes.freeze())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes;
        match take_u8(&mut rest)? {
            OBJECT_FORMAT => {}
            format => return Err(Anomaly::from_code(crate::errors::ROOT_FORMAT, format!("Root object format {format} is not known to this node"))),
        }
        if rest.remaining() < 4 {
            return Err(malformed("a root object is truncated"));
        }
        let length = rest.get_u32() as usize;
        if rest.remaining() < length {
            return Err(malformed("a root object is truncated"));
        }
        let root = Bytes::copy_from_slice(&rest[..length]);
        let basis = RootBasis::decode(&rest[length..]).ok_or_else(|| malformed("a root object's basis does not decode"))?;
        Ok(Self { root, basis })
    }

    /// The root this object holds, decoded, with its basis.
    pub fn image(&self) -> Result<ColdImage> {
        ColdImage::of(&ColdRoot::decode(&self.root)?, self.basis.clone())
    }
}

/// The history's chain digest at the `through` of a root on `basis`.
pub fn basis_chain(basis: &RootBasis) -> Digest32 {
    match basis {
        RootBasis::Empty | RootBasis::Lost { durable: DurablePoint::Empty, .. } => EMPTY_CHAIN,
        RootBasis::Checkpoint(checkpoint) | RootBasis::Lost { durable: DurablePoint::Checkpoint { checkpoint, .. }, .. } => checkpoint.chain,
        RootBasis::Fork { parent, cap } | RootBasis::Lost { durable: DurablePoint::Fork { parent, cap }, .. } => fork_child(parent, *cap).chain,
        RootBasis::Reroot { prev, leaves } => chain_fold_leaves(prev.chain, leaves),
    }
}

/// The value of a `Cold` head, and what `seal(Cold { root, through, last_masking })` installs: the root bytes, the
/// basis they are exact over, and the position and last masking position there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdImage {
    pub root: Bytes,
    pub basis: RootBasis,
    pub through: Lsn,
    pub last_masking: Lsn,
}

impl ColdImage {
    /// The `Cold { empty }` head a database is created with, keeping superseded versions for `window` from its first
    /// cut. Refuses `rtdb.multi/history-window` for a zero window or one past [`MAX_HISTORY_WINDOW`] before anything
    /// is written.
    pub fn empty(window: Duration) -> Result<Self> {
        Self::empty_birth(window, CensusRegister::ungrouped())
    }

    pub fn empty_birth(window: Duration, census: CensusRegister) -> Result<Self> {
        Self::of(&ColdRoot::Empty { window: birth_window(window)?, lost: None, census, edep_cover: None }, RootBasis::Empty)
    }

    /// Includes the admitted client stamp in the authenticated birth image before it is registered.
    pub fn with_birth_edep_cover(self, cover: Option<EdepCoverStamp>) -> Result<Self> {
        let Some(cover) = cover else { return Ok(self) };
        let mut root = self.decode()?;
        root.set_birth_edep_cover(cover)?;
        Self::of(&root, self.basis)
    }

    /// `root` on `basis`: a database's own root is exact at its `through`, a birth root where its basis says.
    pub fn of(root: &ColdRoot, basis: RootBasis) -> Result<Self> {
        if matches!(basis, RootBasis::Reroot { .. }) { return Err(unwritten_root()); }
        let (through, last_masking) = match (root, &basis) {
            (ColdRoot::Root(root), _) => (root.through, root.last_masking),
            (ColdRoot::Empty { .. }, RootBasis::Empty) => (Lsn(0), Lsn(0)),
            (ColdRoot::Fork(_), RootBasis::Fork { parent, cap }) => {
                let logkeeper_contract::Cut { through, last_masking, .. } = fork_child(parent, *cap);
                (through, last_masking)
            }
            _ => return Err(malformed("a birth root is not on its birth basis")),
        };
        if let (ColdRoot::Root(root), RootBasis::Checkpoint(checkpoint)) = (root, &basis)
            && checkpoint.through != root.through
        {
            return Err(malformed("a root's checkpoint is not at its through"));
        }
        Ok(Self { root: root.encode()?, basis, through, last_masking })
    }

    /// The image a `Cold` head records.
    pub fn of_head(root: Bytes, basis: RootBasis, through: Lsn, last_masking: Lsn) -> Self {
        Self { root, basis, through, last_masking }
    }

    /// The root a `Cold` head names. The register keeps the larger of a seal's `last_masking` and what recovery found,
    /// so the head's may pass the root's but never fall below it.
    pub fn decode(&self) -> Result<ColdRoot> {
        if matches!(self.basis, RootBasis::Reroot { .. }) { return Err(unwritten_root()); }
        let root = ColdRoot::decode(&self.root)?;
        if let ColdRoot::Root(own) = &root {
            if own.through != self.through {
                return Err(malformed("the head's through is not its root's"));
            }
            if self.last_masking < own.last_masking {
                return Err(malformed("the head's last masking is below its root's"));
            }
        }
        Ok(root)
    }

    /// The history's chain digest at `through`.
    pub fn chain(&self) -> Digest32 {
        basis_chain(&self.basis)
    }

    /// This image as a root object.
    pub fn object(&self) -> RootObject {
        RootObject { root: self.root.clone(), basis: self.basis.clone() }
    }

    /// The image of the `Cold` head a seal installed, which carries the basis the log gave it; `None` for any other head.
    pub fn of_cold_head(head: &Head) -> Option<Self> {
        match head {
            Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, last_masking, .. }, root, basis }) => {
                Some(Self::of_head(root.clone(), basis.clone(), *through, *last_masking))
            }
            _ => None,
        }
    }

    /// The image of a terminally sealed `End` head that retains its closing root; `None` for any other head.
    pub fn of_end_head(head: &Head) -> Option<Self> {
        match head {
            Head::End { end, root: Some(root), basis, last_masking, .. } => {
                Some(Self::of_head(root.clone(), basis.clone(), *end, *last_masking))
            }
            _ => None,
        }
    }

    /// How many forks deep the database this root belongs to is.
    pub fn depth(&self) -> Result<u32> {
        Ok(self.decode()?.depth())
    }

    /// The history window a database born on this root keeps from its first cut; `None` for a root of the database's
    /// own, whose window is in its fold.
    pub fn birth_window(&self) -> Result<Option<Duration>> {
        Ok(self.decode()?.birth_window())
    }
}

impl ColdRoot {
    /// The position the root's object is named for: zero for a birth root, which its creator writes before it knows
    /// anything else of the database.
    fn object_position(&self) -> Lsn {
        match self {
            Self::Empty { .. } | Self::Fork(_) => Lsn(0),
            Self::Root(root) => root.through,
        }
    }

    pub fn depth(&self) -> u32 {
        match self {
            Self::Empty { .. } | Self::Fork(ForkRoot { filtered: Some(_), .. }) => 0,
            Self::Root(root) => root.depth,
            Self::Fork(fork) => fork.depth,
        }
    }

    /// The database whose declared loss this root's database succeeds: it serves only once that database's checked
    /// `End` names it as its lost successor.
    pub fn lost(&self) -> Option<Uuid> {
        match self {
            Self::Empty { lost, .. } => *lost,
            Self::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost }, .. }) => Some(*lost),
            Self::Fork(_) | Self::Root(_) => None,
        }
    }

    /// The window a database born on this root keeps from its first cut.
    pub fn birth_window(&self) -> Option<Duration> {
        match self {
            Self::Empty { window, .. } => Some(*window),
            Self::Fork(fork) => Some(fork.window),
            Self::Root(_) => None,
        }
    }

    fn set_birth_edep_cover(&mut self, cover: EdepCoverStamp) -> Result<()> {
        match self {
            Self::Empty { edep_cover, .. } => *edep_cover = Some(cover),
            Self::Fork(fork) => fork.edep_cover = Some(cover),
            Self::Root(_) => return Err(malformed("Only a birth root carries a client cover")),
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Bytes> {
        let bytes = self.encode_bare()?;
        let cover = match self {
            Self::Empty { edep_cover, .. } => edep_cover.as_ref(),
            Self::Fork(fork) => fork.edep_cover.as_ref(),
            Self::Root(_) => None,
        };
        let Some(cover) = cover else { return Ok(bytes) };
        let sealed = EdepCoverSection(cover.clone()).encode()?;
        let size = u32::try_from(sealed.len()).map_err(|_| malformed("A birth cover exceeds the encoded range"))?;
        let mut encoded = BytesMut::new();
        encoded.put_u8(FORMAT);
        encoded.put_u8(COVERED_BIRTH);
        encoded.put_u32(size);
        encoded.put_slice(&sealed);
        encoded.put_slice(&bytes);
        Ok(encoded.freeze())
    }

    fn encode_bare(&self) -> Result<Bytes> {
        let mut bytes = BytesMut::new();
        bytes.put_u8(FORMAT);
        match self {
            Self::Empty { window, lost, census, .. } => {
                bytes.put_u8(EMPTY);
                bytes.put_u64(window_micros(*window)?);
                match lost {
                    None => bytes.put_u8(0),
                    Some(lost) => {
                        bytes.put_u8(1);
                        bytes.put_slice(lost.as_bytes());
                    }
                }
                let mut declaration = Vec::new();
                ciborium::into_writer(census, &mut declaration)
                    .map_err(|_| malformed("an empty birth root's census register could not be encoded"))?;
                bytes.put_slice(&declaration);
            }
            Self::Root(root) => {
                bytes.put_u8(ROOT);
                bytes.put_slice(&root.encode()?);
            }
            Self::Fork(fork) => {
                fork.check_catalog()?;
                bytes.put_u8(FORK);
                bytes.put_slice(fork.parent.as_bytes());
                bytes.put_u64(fork.at);
                bytes.put_slice(&fork.root);
                bytes.put_u32(fork.depth);
                bytes.put_u64(window_micros(fork.window)?);
                bytes.put_i64(fork.birth_time.0);
                match fork.cut {
                    ForkCut::Head => bytes.put_u8(0),
                    ForkCut::AsOf(cap) => {
                        bytes.put_u8(1);
                        bytes.put_i64(cap.0);
                    }
                    ForkCut::Exact { position, time, cap } => {
                        bytes.put_u8(3);
                        bytes.put_u64(position);
                        bytes.put_i64(time.0);
                        bytes.put_u8(u8::from(cap.is_some()));
                        if let Some(cap) = cap { bytes.put_i64(cap.0); }
                    }
                    ForkCut::DeclaredLoss { lost } => {
                        bytes.put_u8(2);
                        bytes.put_slice(lost.as_bytes());
                    }
                }
                match (&fork.filtered, &fork.shared) {
                    (None, None) => bytes.put_u8(0),
                    (None, Some(image)) => {
                        bytes.put_u8(2);
                        bytes.put_slice(image.owner.as_bytes());
                        bytes.put_slice(&image.digest);
                        bytes.put_i64(image.time.0);
                    }
                    (Some(image), _) => {
                        bytes.put_u8(1);
                        bytes.put_slice(image.owner.as_bytes());
                        bytes.put_slice(&image.digest);
                        bytes.put_u64(image.position);
                        bytes.put_i64(image.time.0);
                        bytes.put_slice(&image.filter_digest);
                        let size = u32::try_from(image.sealed_filter.len()).map_err(|_| malformed("a sealed fork filter is too large"))?;
                        bytes.put_u32(size);
                        bytes.put_slice(&image.sealed_filter);
                        bytes.put_slice(&image.parent_root);
                    }
                }
            }
        }
        Ok(bytes.freeze())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes;
        require_format(&mut bytes)?;
        let tag = take_u8(&mut bytes)?;
        match tag {
            COVERED_BIRTH if bytes.remaining() >= 4 => {
                let size = bytes.get_u32() as usize;
                let (cover, bare) = bytes.split_at_checked(size).ok_or_else(|| malformed("A birth cover is truncated"))?;
                if !matches!(bare, [FORMAT, EMPTY | FORK, ..]) {
                    return Err(malformed("A covered root requires one bare birth root"));
                }
                let mut root = Self::decode(bare)?;
                root.set_birth_edep_cover(EdepCoverSection::try_decode(cover)?.0)?;
                Ok(root)
            }
            EMPTY if bytes.remaining() >= 9 => {
                let window = decoded_window(bytes.get_u64())?;
                let lost = match (take_u8(&mut bytes)?, bytes.remaining()) {
                    (0, _) => None,
                    (1, remaining) if remaining > 16 => Some(take_uuid(&mut bytes)),
                    _ => return Err(malformed("an empty birth root's loss predecessor is malformed")),
                };
                let mut declaration = bytes;
                let census = ciborium::from_reader(&mut declaration)
                    .map_err(|_| malformed("an empty birth root's census register is malformed"))?;
                if !declaration.is_empty() {
                    return Err(malformed("bytes follow an empty birth root's census register"));
                }
                Ok(Self::Empty { window, lost, census, edep_cover: None })
            }
            ROOT => RootRef::decode_body(bytes).map(Self::Root),
            FORK => {
                if bytes.remaining() < 16 + 8 + 32 + 4 + 8 + 8 + 1 {
                    return Err(malformed("a fork root is truncated"));
                }
                let mut parent = [0; 16];
                bytes.copy_to_slice(&mut parent);
                let at = bytes.get_u64();
                let mut root = [0; 32];
                bytes.copy_to_slice(&mut root);
                let depth = bytes.get_u32();
                let window = decoded_window(bytes.get_u64())?;
                let birth_time = Timestamp(bytes.get_i64());
                let cut = match take_u8(&mut bytes)? {
                    0 => ForkCut::Head,
                    1 if bytes.remaining() >= 9 => ForkCut::AsOf(Timestamp(bytes.get_i64())),
                    2 if bytes.remaining() >= 17 => ForkCut::DeclaredLoss { lost: take_uuid(&mut bytes) },
                    3 if bytes.remaining() >= 18 => {
                        let position = bytes.get_u64();
                        let time = Timestamp(bytes.get_i64());
                        let cap = match take_u8(&mut bytes)? {
                            0 => None,
                            1 if bytes.remaining() >= 9 => Some(Timestamp(bytes.get_i64())),
                            _ => return Err(malformed("a fork root's exact cut cap is malformed")),
                        };
                        ForkCut::Exact { position, time, cap }
                    }
                    _ => return Err(malformed("a fork root's cut is malformed")),
                };
                let (filtered, shared) = match (take_u8(&mut bytes)?, bytes.remaining()) {
                    (0, 0) => (None, None),
                    (2, 56) => {
                        let owner = take_uuid(&mut bytes);
                        let mut digest = [0; 32];
                        bytes.copy_to_slice(&mut digest);
                        (None, Some(CappedFork { owner, digest, time: Timestamp(bytes.get_i64()) }))
                    }
                    (1, length) if length > 16 + 32 + 8 + 8 + 32 + 4 => {
                        let owner = take_uuid(&mut bytes);
                        let mut digest = [0; 32];
                        bytes.copy_to_slice(&mut digest);
                        let position = bytes.get_u64();
                        let time = Timestamp(bytes.get_i64());
                        let mut filter_digest = [0; 32];
                        bytes.copy_to_slice(&mut filter_digest);
                        let size = bytes.get_u32() as usize;
                        if size == 0 || size >= bytes.len() {
                            return Err(malformed("a filtered fork's filter or parent root is truncated"));
                        }
                        let (sealed_filter, parent_root) = bytes.split_at(size);
                        (Some(FilteredFork {
                            owner, digest, position, time, filter_digest,
                            sealed_filter: Bytes::copy_from_slice(sealed_filter), parent_root: Bytes::copy_from_slice(parent_root),
                        }), None)
                    }
                    _ => return Err(malformed("a fork root's catalog image is malformed")),
                };
                let fork = ForkRoot { parent: Uuid::from_bytes(parent), at, root, cut, depth, window, birth_time, filtered, shared, edep_cover: None };
                fork.check_catalog()?;
                Ok(Self::Fork(fork))
            }
            _ => Err(malformed("unknown root kind")),
        }
    }
}

fn take_uuid(bytes: &mut &[u8]) -> Uuid {
    let mut id = [0; 16];
    bytes.copy_to_slice(&mut id);
    Uuid::from_bytes(id)
}

impl RootRef {
    /// The seal that parks the `Hot` head on this root at `chain`, the chain digest its fence recovered at `through`;
    /// the log gives the root its basis.
    pub fn park(&self, chain: Digest32) -> Result<Next> {
        let root = ColdRoot::Root(self.clone()).encode()?;
        Ok(Next::Park { root, through: self.through, chain, last_masking: self.last_masking })
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let root_publish = crate::sections::RootPublish(self.root_publish.clone()).encode()?;
        let mut bytes = Vec::with_capacity(53 + root_publish.len());
        bytes.extend_from_slice(&self.through.0.to_be_bytes());
        bytes.extend_from_slice(&self.last_masking.0.to_be_bytes());
        bytes.extend_from_slice(&self.depth.to_be_bytes());
        bytes.extend_from_slice(&root_publish);
        Ok(bytes)
    }

    fn decode_body(mut bytes: &[u8]) -> Result<Self> {
        if bytes.remaining() < 20 {
            return Err(malformed("a root is truncated"));
        }
        let through = Lsn(bytes.get_u64());
        let last_masking = Lsn(bytes.get_u64());
        let depth = bytes.get_u32();
        let root_publish = crate::sections::RootPublish::try_decode(bytes)
            .map_err(|_| malformed("a root names no publication"))?.0;
        if last_masking > through {
            return Err(malformed("a root's last masking position is past its through"));
        }
        Ok(Self { root_publish, through, last_masking, depth })
    }
}

fn roots_prefix(db: Uuid) -> String {
    format!("db/{db}/roots")
}

/// The prefix every root object of `db` is named under.
pub fn roots_prefix_key(db: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(roots_prefix(db))?)
}

/// The root object's name: `through` in twenty decimal digits, so names sort as positions do.
pub fn root_key(db: Uuid, through: Lsn) -> Result<ObjectKey> {
    Ok(root_object(db, through)?.key().clone())
}

pub fn root_object(db: Uuid, through: Lsn) -> Result<Passthrough> {
    Ok(Passthrough::root_object(db, &format!("{:020}", through.0))?)
}

/// What survives `db` whatever its keepers lose (IDEAL §0.2, Logkeeper's ruling 5), and the root bytes it names: its
/// newest checkpoint and that root object, or, never flushed, its birth basis and birth root. `None` before its birth
/// root is written.
pub async fn durable_point(store: &UnitStore, db: Uuid) -> Result<Option<(DurablePoint, Bytes)>> {
    if let Some(checkpoint) = newest_checkpoint(store, db).await? {
        let root = object_at(store, db, checkpoint.through).await?.root;
        return Ok(Some((DurablePoint::Checkpoint { stamps: logkeeper_contract::Stamps::empty(checkpoint.genesis().id()), checkpoint: Box::new(checkpoint) }, root)));
    }
    let Some(birth) = birth_object(store, db).await? else { return Ok(None); };
    let point = match birth.basis {
        RootBasis::Empty => DurablePoint::Empty,
        RootBasis::Fork { parent, cap } => DurablePoint::Fork { parent, cap },
        _ => return Err(malformed("a birth root object is not on a birth basis")),
    };
    Ok(Some((point, birth.root)))
}

/// The newest root object of `db`, found by one listing: a root it cut, or the birth root it was created with.
pub async fn newest_object(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    newest_object_through(store, db, None).await
}

async fn newest_object_through(store: &UnitStore, db: Uuid, through: Option<Lsn>) -> Result<Option<ColdImage>> {
    let upper = through.map(|through| root_key(db, through)).transpose()?;
    let listed = store.list(Some(&ObjectKey::new(roots_prefix(db))?)).await?;
    let Some(newest) = listed.into_iter().map(|object| object.key)
        .filter(|key| upper.as_ref().is_none_or(|upper| key.as_str() <= upper.as_str()))
        .max_by(|a, b| a.as_str().cmp(b.as_str())) else {
        return Ok(None);
    };
    let image = RootObject::decode(&store.read_object(&newest, ObjectRead::Whole).await?)?.image()?;
    if root_key(db, image.decode()?.object_position())? != newest {
        return Err(malformed("a root object is named for another position"));
    }
    Ok(Some(image))
}

/// The root object of `db` at `through`, with its basis.
pub async fn object_at(store: &UnitStore, db: Uuid, through: Lsn) -> Result<ColdImage> {
    RootObject::decode(&store.read_object(&root_key(db, through)?, ObjectRead::Whole).await?)?.image()
}

pub async fn birth_object(store: &UnitStore, db: Uuid) -> Result<Option<ColdImage>> {
    match store.read_object(&root_key(db, Lsn(0))?, ObjectRead::Whole).await {
        Ok(bytes) => RootObject::decode(&bytes)?.image().map(Some),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The newest root object of `db`, decoded: a root it cut, or the birth root it was created with.
pub async fn newest_cold(store: &UnitStore, db: Uuid) -> Result<Option<ColdRoot>> {
    newest_object(store, db).await?.map(|image| image.decode()).transpose()
}

/// The newest root `db` cut itself, found by one listing; `None` before its first.
pub async fn newest_root(store: &UnitStore, db: Uuid) -> Result<Option<RootRef>> {
    Ok(match newest_cold(store, db).await? {
        Some(ColdRoot::Root(root)) => Some(root),
        Some(ColdRoot::Empty { .. } | ColdRoot::Fork(_)) | None => None,
    })
}

/// The newest checkpoint `db`'s root objects carry in `segment`, the coverage a drop of an older segment or the handover
/// checkpoint a seal from `segment` names; `None` when no root was flushed in it.
pub async fn newest_checkpoint_in(store: &UnitStore, db: Uuid, segment: SegmentId) -> Result<Option<Checkpoint>> {
    let mut objects = root_images(store, db).await?;
    objects.reverse();
    Ok(objects.into_iter().find_map(|(_, image)| match image.basis {
        RootBasis::Checkpoint(checkpoint) if checkpoint.genesis().id() == segment => Some(*checkpoint),
        _ => None,
    }))
}

/// The newest checkpoint any of `db`'s root objects carries: a drop's coverage.
pub async fn newest_checkpoint(store: &UnitStore, db: Uuid) -> Result<Option<Checkpoint>> {
    let mut objects = root_images(store, db).await?;
    objects.reverse();
    Ok(objects.into_iter().find_map(|(_, image)| image.basis.checkpoint().cloned()))
}

/// The frontier of the root `db`'s newest checkpoint carries (SHARD-v2 R60 P1 §4 P2′): every version at or below it is in a root
/// a replay of `db` from durable state alone starts at or above, so no record at or below it is folded again. `None` where no
/// root object carries a checkpoint, or the newest one is no flushed root.
pub async fn newest_checkpointed_frontier(store: &UnitStore, db: Uuid) -> Result<Option<rtdb_value::coord::Version>> {
    for (_, image) in root_images(store, db).await?.into_iter().rev() {
        if image.basis.checkpoint().is_some() {
            return Ok(match image.decode()? {
                ColdRoot::Root(root) => Some(root.root_publish.frontier),
                ColdRoot::Fork(_) | ColdRoot::Empty { .. } => None,
            });
        }
    }
    Ok(None)
}

pub async fn oldest_root_position(store: &UnitStore, db: Uuid) -> Result<Option<u64>> {
    let Some(oldest) = store.list_page(&roots_prefix_key(db)?, None, 1).await?.pop() else { return Ok(None) };
    let bytes = match store.read_object(&oldest.key, ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(rtdb_blob::error::Error::MissingObject(_)) => return Ok(Some(0)),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(match RootObject::decode(&bytes)?.image()?.decode()? {
        ColdRoot::Root(root) => root.root_publish.through.0,
        ColdRoot::Fork(fork) => fork.at,
        ColdRoot::Empty { .. } => 0,
    }))
}

/// Every root object of `db`, oldest first, with its basis.
pub async fn root_images(store: &UnitStore, db: Uuid) -> Result<Vec<(ObjectKey, ColdImage)>> {
    let mut keys: Vec<ObjectKey> = store.list(Some(&ObjectKey::new(roots_prefix(db))?)).await?.into_iter()
        .map(|object| object.key).collect();
    keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let mut objects = Vec::with_capacity(keys.len());
    for key in keys {
        let image = RootObject::decode(&store.read_object(&key, ObjectRead::Whole).await?)?.image()?;
        objects.push((key, image));
    }
    Ok(objects)
}

/// Every root object of `db`, oldest first, decoded.
pub async fn root_objects(store: &UnitStore, db: Uuid) -> Result<Vec<(ObjectKey, ColdRoot)>> {
    root_images(store, db).await?.into_iter().map(|(key, image)| Ok((key, image.decode()?))).collect()
}

fn require_format(bytes: &mut &[u8]) -> Result<()> {
    match take_u8(bytes)? {
        FORMAT => Ok(()),
        format => Err(Anomaly::from_code(crate::errors::ROOT_FORMAT, format!("Root format {format} is not known to this node"))),
    }
}

fn take_u8(bytes: &mut &[u8]) -> Result<u8> {
    if bytes.is_empty() {
        return Err(malformed("a root is truncated"));
    }
    Ok(bytes.get_u8())
}

/// A window a database may be born with: more than zero and at most [`MAX_HISTORY_WINDOW`]. Only the absolute bound is
/// storage's; a tier's cap is the control plane's.
pub fn birth_window(window: Duration) -> Result<Duration> {
    if window.is_zero() || window > MAX_HISTORY_WINDOW {
        return Err(Anomaly::from_code(crate::errors::HISTORY_WINDOW,
            "A database is born with a history window of more than zero and at most 35 days"));
    }
    Ok(window)
}

fn window_micros(window: Duration) -> Result<u64> {
    u64::try_from(birth_window(window)?.as_micros()).map_err(|_| malformed("a birth window exceeds the microsecond range"))
}

fn decoded_window(micros: u64) -> Result<Duration> {
    birth_window(Duration::from_micros(micros)).map_err(|_| malformed("a birth window is out of bounds"))
}

fn unwritten_root() -> Anomaly {
    Anomaly::from_code(crate::errors::REROOT_ROOT, "A database root must cover committed frames")
}

pub fn malformed(detail: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_MALFORMED, format!("Malformed root: {detail}"))
}

/// Keeper evidence from the birth publisher.
/// A composed loss also carries its authenticated selection with the exact catalog the publisher wrote.
pub enum BirthEvidence {
    Witnessed(Witnessed),
    ComposedLoss {
        witnessed: Witnessed,
        root: rtdb_value::object::ObjectRef,
        version: Version,
    },
}

/// Writes a database's birth root, a fork child's `ForkRoot` on its `Fork` basis or an empty database's root on
/// `Empty`, as its root object at key position zero, before its `Cold` head is created: the head will name the root by
/// digest alone once the database wakes, and a failover that walks back to it finds the bytes, and the window they
/// carry, here.
/// Its birth record goes first: it outlives this object, and is what places it in a fork family.
/// Like every root object it carries no upload tag; collection retires it once the child has a root at or below its
/// read floor, and the child's disposal sweeps it otherwise.
/// Until the child cuts a root of its own, collection walks the parent's root it names, so the pages it reads through
/// stay whether or not the parent's fork edge remains.
/// The child is recorded in both lineage manifests first, so a pass over the parent's lineage finds it from the moment
/// its birth root can name anything.
/// A repeat with the same bytes is a completed retry.
pub async fn put_birth_root(
    store: &UnitStore, child: Uuid, cold: &ColdImage,
    evidence: Option<BirthEvidence>,
) -> Result<()> {
    let root @ (ColdRoot::Fork(_) | ColdRoot::Empty { .. }) = cold.decode()? else {
        return Err(Anomaly::from_code(crate::errors::BIRTH_ROOT, "Only a birth root, a fork child's or an empty database's, is written before its head"));
    };
    if let ColdRoot::Fork(fork) = &root
        && !birth_object(store, child).await?.is_some_and(|birth| birth.object() == cold.object())
    {
        require_fork_source(store, fork).await?;
    }
    let (t_birth_hi, composed_loss) = match evidence {
        Some(BirthEvidence::Witnessed(witnessed)) => (Some(witnessed.upper()), None),
        Some(BirthEvidence::ComposedLoss { witnessed, root, version }) => (Some(witnessed.upper()), Some((root, version))),
        None => (None, None),
    };
    let source = match (root.lost(), &root) {
        (Some(lost), _) => Some(loss_source_through(store, lost, &root, cold, composed_loss).await?),
        (None, ColdRoot::Fork(fork)) => Some(fork_selected_version(store, cold, fork).await?),
        (None, _) => None,
    };
    record_birth(store, child, &root).await?;
    if let ColdRoot::Fork(fork) = &root && fork.shared.is_some() && fork.catalog_owner() == child {
        rtdb_unit_store::crypt::lineage::reference_birth_root(store, fork.parent, child, fork.at, fork.root).await?;
    }
    match (source, root.lost(), &root) {
        (Some(version), Some(lost), _) => {
            rtdb_unit_store::crypt::lineage::record_loss(store, lost, child, version.0, t_birth_hi).await?;
        }
        (Some(version), None, ColdRoot::Fork(fork)) => {
            let as_of = match (&fork.filtered, fork.cut) {
                (Some(image), _) => Some(image.time),
                (None, ForkCut::Exact { time, .. }) => Some(time),
                (None, _) => fork.as_of(),
            };
            let birth = rtdb_unit_store::crypt::lineage::Birth::Fork { at: version.0, as_of: as_of.map(|time| time.0) };
            rtdb_unit_store::crypt::lineage::record_child(store, fork.parent, child, birth, t_birth_hi).await?;
        }
        _ => {}
    }
    if let ColdRoot::Fork(fork) = &root && fork.catalog_owner() != child {
        rtdb_unit_store::crypt::lineage::reference_birth_root(
            store, fork.catalog_owner(), child, fork.at, fork.catalog_root().digest,
        ).await?;
    }
    root_object(child, Lsn(0))?.write(store, cold.object().encode()?).await?;
    // §2.10-H.19 G7: the child is registered before its first slot read, and births are never refused by a fence
    // instance. An eraser's post-create scan finds it, or its first slot read follows the create and gates it by its
    // ancestry; its inherited versions lie at or below its parent's settled cut.
    Ok(())
}

/// A new edge or birth reference may keep an admitted source alive; it cannot admit an uploaded root.
async fn require_fork_source(store: &UnitStore, fork: &ForkRoot) -> Result<()> {
    if let ForkCut::DeclaredLoss { lost } = fork.cut
        && fork.parent != lost
    {
        let birth = retained::RegisteredForkBirth::current(store, lost).await?.ok_or_else(retained::unregistered)?;
        let mut inherited = birth.fork().clone();
        inherited.cut = fork.cut;
        inherited.birth_time = fork.birth_time;
        inherited.edep_cover = fork.edep_cover.clone();
        if &inherited != fork {
            return Err(retained::unregistered());
        }
    } else {
        retained::RegisteredRetainedRoot::require(store, fork.parent, Lsn(fork.at), fork.root).await?;
    }
    Ok(())
}

async fn source_root_version(store: &UnitStore, cold: &ColdImage, fork: &ForkRoot) -> Result<Version> {
    let RootBasis::Fork { parent, .. } = &cold.basis else { return Err(retained::unregistered()); };
    let source = object_at(store, fork.parent, parent.through).await?;
    let ColdRoot::Root(root) = source.decode()? else { return Err(retained::unregistered()); };
    if Uuid::from_u128(parent.db.db.0) != fork.parent
        || !parent.names(&source.root)
        || (root.root_publish.through.0, root.root_publish.root) != (fork.at, fork.root)
    {
        return Err(retained::unregistered());
    }
    Ok(root.root_publish.frontier)
}

async fn fork_selected_version(store: &UnitStore, cold: &ColdImage, fork: &ForkRoot) -> Result<Version> {
    if let Some(image) = &fork.filtered {
        return Ok(Version(image.position));
    }
    match fork.cut {
        ForkCut::Head => source_root_version(store, cold, fork).await,
        ForkCut::Exact { position, .. } => Ok(Version(position)),
        ForkCut::AsOf(_) | ForkCut::DeclaredLoss { .. } => Err(malformed("a fork birth needs an authenticated selected version")),
    }
}

/// The prefix a loss successor shares with the lost version line.
/// A never-flushed fork inherits the lost child's original cut, which can be below the referenced checkpoint.
async fn loss_source_through(
    store: &UnitStore, lost: Uuid, root: &ColdRoot, cold: &ColdImage,
    composed: Option<(rtdb_value::object::ObjectRef, Version)>,
) -> Result<Version> {
    match (root, composed) {
        (ColdRoot::Empty { .. }, None) => Ok(Version(0)),
        (ColdRoot::Fork(fork), Some((root, version)))
            if fork.parent == lost && fork.shared.is_some() && fork.catalog_root() == root => Ok(version),
        (ColdRoot::Fork(fork), None) if fork.parent == lost && fork.shared.is_none() =>
            source_root_version(store, cold, fork).await,
        (ColdRoot::Fork(fork), None) if fork.parent != lost => inherited_loss_version(store, lost).await,
        _ => Err(malformed("a loss birth needs the selected version of its exact source root")),
    }
}

async fn inherited_loss_version(store: &UnitStore, lost: Uuid) -> Result<Version> {
    rtdb_unit_store::crypt::lineage::lineage(store, lost).await?
        .born_of.map(|parent| Version(parent.source_through))
        .ok_or_else(|| malformed("an unflushed loss inherits a fork whose birth cut is missing"))
}

/// Writes the root a declared-loss successor of `lost`, which no checkpoint covers, is born on, before the cell adopts
/// or creates its head, and returns it with the basis that head takes: `lost`'s own birth basis.
/// A fork child's successor inherits `lost`'s fork root, cut `DeclaredLoss` naming `lost`, on the same
/// `Fork { parent, cap }`, with the fork edge in that parent's manifest; one created empty is created empty again,
/// naming `lost` too.
/// Either is recorded in `lost`'s manifest as born of its declared loss, and joins `lost`'s fork family.
pub async fn put_unflushed_loss_successor(
    store: &UnitStore, lost: Uuid, successor: Uuid, witnessed: Witnessed, edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
) -> Result<(ColdImage, RootBasis)> {
    let birth = object_at(store, lost, Lsn(0)).await?;
    let cold = match (birth.decode()?, &birth.basis) {
        (ColdRoot::Empty { window, census, .. }, RootBasis::Empty) =>
            ColdImage::of(&ColdRoot::Empty { window, lost: Some(lost), census, edep_cover: None }, RootBasis::Empty)?,
        (ColdRoot::Fork(mut fork), RootBasis::Fork { .. }) => {
            retained::RegisteredForkBirth::require(store, lost, &fork).await?;
            if fork.filtered.is_none() {
                rtdb_unit_store::crypt::lineage::open_edge(store, fork.parent, successor, 0, Some((fork.at, fork.root))).await?;
                rtdb_unit_store::crypt::lineage::root_edge(store, fork.parent, successor, fork.at, fork.root).await?;
            }
            fork.birth_time = witnessed.upper();
            fork.edep_cover = None;
            ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost }, ..fork }), birth.basis.clone())?
        }
        _ => return Err(malformed("a birth root object is not on its birth basis")),
    };
    let cold = cold.with_birth_edep_cover(edep_cover)?;
    put_birth_root(store, successor, &cold, Some(BirthEvidence::Witnessed(witnessed))).await?;
    let basis = cold.basis.clone();
    Ok((cold, basis))
}

/// Records `database`'s place in its fork family from the root it is born on, before that root or its head is
/// written: a fork child's parent, or `database` itself for one created empty. A repeat is a completed retry.
async fn record_birth(store: &UnitStore, database: Uuid, root: &ColdRoot) -> Result<()> {
    let parent = match root {
        ColdRoot::Empty { lost: None, .. } => database,
        ColdRoot::Empty { lost: Some(lost), .. } => *lost,
        ColdRoot::Fork(fork) => fork.parent,
        ColdRoot::Root(_) => {
            return Err(Anomaly::from_code(crate::errors::BIRTH_ROOT, "A database is born only on an empty root or a fork root"));
        }
    };
    rtdb_unit_store::crypt::lineage_secrets::write_birth(store, database, parent).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn an_unflushed_loss_carries_the_exact_birth_cut_below_the_checkpoint() {
        use rtdb_unit_store::crypt::lineage::{self, Birth};

        let store = rtdb_unit_store::memory::units();
        let [parent, lost] = [1, 2].map(Uuid::from_u128);
        lineage::record_child(&store, parent, lost, Birth::Fork { at: 5, as_of: Some(11) }, None).await.unwrap();
        assert_eq!(inherited_loss_version(&store, lost).await.unwrap(), Version(5));
    }

    fn root_publish(through: u64) -> RootPublish {
        RootPublish {
            frontier: Version(through), through: rtdb_value::coord::Lsn(through), root: [3; 32], codec: 1, chain: [4; 32], fold: [5; 32],
            t_through: Timestamp(17),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        }
    }

    #[test]
    fn cold_roots_round_trip_through_their_head_bytes() {
        let root = ColdRoot::Root(RootRef { root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 3 });
        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, root: [1; 32], cut: ForkCut::Head,
            depth: 4, window: DAY, birth_time: Timestamp(42), filtered: None, shared: None,
            edep_cover: None,
        };
        let as_of = ColdRoot::Fork(ForkRoot {
            cut: ForkCut::AsOf(Timestamp(5)),
            shared: Some(CappedFork { owner: Uuid::from_u128(3), digest: [3; 32], time: Timestamp(5) }),
            ..fork.clone()
        });
        let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: Uuid::from_u128(9) }, ..fork.clone() });
        let empty_loss = ColdRoot::Empty { window: DAY, lost: Some(Uuid::from_u128(9)), census: rtdb_format::census::CensusRegister::ungrouped(), edep_cover: None };
        let filtered = ColdRoot::Fork(ForkRoot {
            filtered: Some(FilteredFork {
                owner: Uuid::from_u128(3), digest: [6; 32], position: 5, time: Timestamp(5),
                filter_digest: [5; 32], sealed_filter: Bytes::from_static(b"ciphertext"), parent_root: root.encode().unwrap(),
            }),
            ..fork.clone()
        });
        assert_eq!(filtered.depth(), 0);
        for cold in [ColdRoot::Empty { window: DAY, lost: None, census: rtdb_format::census::CensusRegister::ungrouped(), edep_cover: None }, empty_loss, root, ColdRoot::Fork(fork), as_of, loss, filtered] {
            assert_eq!(ColdRoot::decode(&cold.encode().unwrap()).unwrap(), cold);
        }
    }

    #[test]
    fn edep_birth_cover_is_optional_in_the_cold_root() {
        use crate::history::edep_cover::{EdepEntry, SurvivorPrefix};

        let plain = ColdImage::empty(DAY).unwrap();
        assert_eq!(plain.clone().with_birth_edep_cover(None).unwrap(), plain);
        let stamp = EdepCoverStamp::from_client(
            0, &[EdepEntry { prefix: SurvivorPrefix::ROOT, version: 5 }], None,
        ).unwrap();
        let birth = plain.with_birth_edep_cover(Some(stamp.clone())).unwrap();
        let decoded = birth.decode().unwrap();
        assert!(matches!(&decoded, ColdRoot::Empty { edep_cover: Some(cover), .. } if cover == &stamp));
        assert_eq!(decoded.encode().unwrap(), birth.root);
    }

    #[test]
    fn cold_root_time_decodes_root_time_and_propagates_decode_errors() {
        let root = ColdRoot::Root(RootRef { root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 3 });
        assert_eq!(cold_root_time(&root.encode().unwrap()).unwrap(), Some(17));
        let empty = ColdRoot::Empty { window: DAY, lost: None, census: rtdb_format::census::CensusRegister::ungrouped(), edep_cover: None };
        assert_eq!(cold_root_time(&empty.encode().unwrap()).unwrap(), None);
        assert!(cold_root_time(&[0, 1, 2]).is_err());
    }

    #[test]
    fn earlier_cold_root_formats_are_refused() {
        for format in [8, 9, 10, 12, 13] {
            assert_eq!(ColdRoot::decode(&[format, FORK]).unwrap_err().code.name, "rtdb/root-format");
        }
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_fork_birth_time() {
        assert_eq!(ColdRoot::decode(&[17, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_an_exact_fork_census() {
        assert_eq!(ColdRoot::decode(&[16, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_capped_shared_census() {
        assert_eq!(ColdRoot::decode(&[15, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_birth_census_register() {
        assert_eq!(ColdRoot::decode(&[14, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    const DAY: Duration = Duration::from_secs(86_400);

    #[test]
    fn a_birth_window_of_zero_or_past_the_bound_is_refused_before_any_bytes() {
        assert_eq!(ColdImage::empty(Duration::ZERO).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(MAX_HISTORY_WINDOW + Duration::from_micros(1)).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(DAY).unwrap().birth_window().unwrap(), Some(DAY));
    }

    #[test]
    fn a_head_parks_on_its_committed_chain() {
        let root = RootRef { root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0 };
        assert!(matches!(root.park([6; 32]).unwrap(), Next::Park { chain: [6, ..], through: Lsn(10), last_masking: Lsn(8), .. }));
    }

    #[test]
    fn a_cold_root_with_the_retired_history_label_is_refused() {
        assert_eq!(ColdRoot::decode(&[18, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_four_is_refused() {
        assert_eq!(ColdRoot::decode(&[4, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_three_is_refused() {
        assert_eq!(ColdRoot::decode(&[3, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_two_is_refused() {
        assert_eq!(ColdRoot::decode(&[2, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_one_is_refused() {
        assert_eq!(ColdRoot::decode(&[1, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
    }

    #[test]
    fn root_names_sort_as_their_positions() {
        let db = Uuid::from_u128(1);
        let (nine, ten) = (root_key(db, Lsn(9)).unwrap(), root_key(db, Lsn(10)).unwrap());
        assert!(nine.as_str() < ten.as_str());
    }

    #[tokio::test]
    async fn the_newest_root_is_the_last_one_listed() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        for through in [9, 10, 100] {
            let root = RootRef { root_publish: root_publish(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0 };
            let image = ColdImage::of(&ColdRoot::Root(root), RootBasis::Empty).unwrap();
            root_object(db, image.through).unwrap().write(store.as_ref(), image.object().encode().unwrap()).await.unwrap();
        }
        assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
    }
}
