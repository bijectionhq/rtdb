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

pub mod publication;
pub mod recovery;

use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, time::Duration};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_format::log_record::Record;
use rtdb_format::census::CensusRegister;
use crate::meta::MAX_HISTORY_WINDOW;
use rtdb_unit_store::sealing::Passthrough;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use logkeeper_contract::{
    Checkpoint, Digest32, DurablePoint, EMPTY_CHAIN, Head, Lsn, Next, RootBasis, SegmentId, chain_fold_leaves, root_digest,
};
use rtdb_log::fork_child;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_budget::kernel::{Digest, RootPublish}};
use uuid::Uuid;

/// The format of a `Cold` head's root bytes (L8). Format 1 carried no fork depth and no fork cut; format 2 no birth
/// history window; format 4 a log chain digest, which the head's `RootBasis` now carries instead; format 5 a fork root
/// with neither the parent root's digest nor the last masking position at the cut; format 6 a fork root whose log
/// continued from the root it inherits; format 7 a fork root naming the parent root and position its log continued
/// after, which its `RootBasis::Fork` now names alone. Format 8 had only shared fork roots, and format 9 omitted the
/// selection from filtered fork roots; format 17 omitted the independent fork birth timestamp.
const FORMAT: u8 = 18;

/// The format of a root object: the root bytes and the basis beside them ([`RootObject`]).
const OBJECT_FORMAT: u8 = 1;

const EMPTY: u8 = 0;
const ROOT: u8 = 1;
const FORK: u8 = 2;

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

    pub fn catalog_root(&self) -> rtdb_budget::kernel::ObjectRef {
        rtdb_budget::kernel::ObjectRef {
            name: crate::pages::root_name(crate::pages::database_id(self.catalog_owner()), rtdb_value::position::Lsn(self.at)),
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
    /// A database created empty, keeping superseded versions for `window` from its first cut; `history` carries a
    /// caller-reserved history id when present; with `lost`, the successor of that never-flushed database's declared
    /// loss, parked until `lost`'s checked `End` names it.
    Empty { window: Duration, history: Option<Uuid>, lost: Option<Uuid>, census: CensusRegister },
    Root(RootRef),
    Fork(ForkRoot),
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
            format => return Err(Anomaly::unsupported("rtdb/root-format", format!("Root object format {format} is not known to this node"))),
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
        RootBasis::Checkpoint(checkpoint) | RootBasis::Lost { durable: DurablePoint::Checkpoint(checkpoint), .. } => checkpoint.chain,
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
        Self::empty_birth(window, None, CensusRegister::ungrouped())
    }

    pub fn empty_with_history(window: Duration, history: Uuid) -> Result<Self> {
        Self::empty_birth(window, Some(history), CensusRegister::ungrouped())
    }

    pub fn empty_birth(window: Duration, history: Option<Uuid>, census: CensusRegister) -> Result<Self> {
        if history.is_some_and(|history| history.is_nil()) {
            return Err(malformed("an empty birth root names a nonzero history"));
        }
        Self::of(&ColdRoot::Empty { window: birth_window(window)?, history, lost: None, census }, RootBasis::Empty)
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

    pub fn encode(&self) -> Result<Bytes> {
        let mut bytes = BytesMut::new();
        bytes.put_u8(FORMAT);
        match self {
            Self::Empty { window, history, lost, census } => {
                bytes.put_u8(EMPTY);
                bytes.put_u64(window_micros(*window)?);
                match history {
                    None => bytes.put_u8(0),
                    Some(history) => {
                        if history.is_nil() { return Err(malformed("an empty birth root names a nonzero history")); }
                        bytes.put_u8(1);
                        bytes.put_slice(history.as_bytes());
                    }
                }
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
            EMPTY if bytes.remaining() >= 10 => {
                let window = decoded_window(bytes.get_u64())?;
                let history = match take_u8(&mut bytes)? {
                    0 => None,
                    1 if bytes.remaining() >= 17 => {
                        let id = take_uuid(&mut bytes);
                        if id.is_nil() { return Err(malformed("an empty birth root names a nonzero history")); }
                        Some(id)
                    }
                    _ => return Err(malformed("an empty birth root's history is malformed")),
                };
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
                Ok(Self::Empty { window, history, lost, census })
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
                        if position > at { return Err(malformed("a fork's exact cut is above its parent root")); }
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
                        if position > at {
                            return Err(malformed("a filtered fork's cut is above its parent root"));
                        }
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
                let fork = ForkRoot { parent: Uuid::from_bytes(parent), at, root, cut, depth, window, birth_time, filtered, shared };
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
        let root_publish = Record::RootPublish(self.root_publish.clone()).encode()?;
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
        let Record::RootPublish(root_publish) = Record::decode(bytes)? else {
            return Err(malformed("a root names no publication"));
        };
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
pub async fn durable_point(store: &dyn ObjectStore, db: Uuid) -> Result<Option<(DurablePoint, Bytes)>> {
    if let Some(checkpoint) = newest_checkpoint(store, db).await? {
        let root = object_at(store, db, checkpoint.through).await?.root;
        return Ok(Some((DurablePoint::Checkpoint(Box::new(checkpoint)), root)));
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
pub async fn newest_object(store: &dyn ObjectStore, db: Uuid) -> Result<Option<ColdImage>> {
    newest_object_through(store, db, None).await
}

async fn newest_object_through(store: &dyn ObjectStore, db: Uuid, through: Option<Lsn>) -> Result<Option<ColdImage>> {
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
pub async fn object_at(store: &dyn ObjectStore, db: Uuid, through: Lsn) -> Result<ColdImage> {
    RootObject::decode(&store.read_object(&root_key(db, through)?, ObjectRead::Whole).await?)?.image()
}

pub async fn birth_object(store: &dyn ObjectStore, db: Uuid) -> Result<Option<ColdImage>> {
    match store.read_object(&root_key(db, Lsn(0))?, ObjectRead::Whole).await {
        Ok(bytes) => RootObject::decode(&bytes)?.image().map(Some),
        Err(rtdb_store::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The newest root object of `db`, decoded: a root it cut, or the birth root it was created with.
pub async fn newest_cold(store: &dyn ObjectStore, db: Uuid) -> Result<Option<ColdRoot>> {
    newest_object(store, db).await?.map(|image| image.decode()).transpose()
}

/// The newest root `db` cut itself, found by one listing; `None` before its first.
pub async fn newest_root(store: &dyn ObjectStore, db: Uuid) -> Result<Option<RootRef>> {
    Ok(match newest_cold(store, db).await? {
        Some(ColdRoot::Root(root)) => Some(root),
        Some(ColdRoot::Empty { .. } | ColdRoot::Fork(_)) | None => None,
    })
}

/// The newest checkpoint `db`'s root objects carry in `segment`, the coverage a drop of an older segment or the handover
/// checkpoint a seal from `segment` names; `None` when no root was flushed in it.
pub async fn newest_checkpoint_in(store: &dyn ObjectStore, db: Uuid, segment: SegmentId) -> Result<Option<Checkpoint>> {
    let mut objects = root_images(store, db).await?;
    objects.reverse();
    Ok(objects.into_iter().find_map(|(_, image)| match image.basis {
        RootBasis::Checkpoint(checkpoint) if checkpoint.genesis().id() == segment => Some(*checkpoint),
        _ => None,
    }))
}

/// The newest checkpoint any of `db`'s root objects carries: a drop's coverage.
pub async fn newest_checkpoint(store: &dyn ObjectStore, db: Uuid) -> Result<Option<Checkpoint>> {
    let mut objects = root_images(store, db).await?;
    objects.reverse();
    Ok(objects.into_iter().find_map(|(_, image)| image.basis.checkpoint().cloned()))
}

pub async fn oldest_root_position(store: &dyn ObjectStore, db: Uuid) -> Result<Option<u64>> {
    let Some(oldest) = store.list_page(&roots_prefix_key(db)?, None, 1).await?.pop() else { return Ok(None) };
    let bytes = match store.read_object(&oldest.key, ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(rtdb_store::error::Error::MissingObject(_)) => return Ok(Some(0)),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(match RootObject::decode(&bytes)?.image()?.decode()? {
        ColdRoot::Root(root) => root.root_publish.through.0,
        ColdRoot::Fork(fork) => fork.at,
        ColdRoot::Empty { .. } => 0,
    }))
}

/// Every root object of `db`, oldest first, with its basis.
pub async fn root_images(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<(ObjectKey, ColdImage)>> {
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
pub async fn root_objects(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<(ObjectKey, ColdRoot)>> {
    root_images(store, db).await?.into_iter().map(|(key, image)| Ok((key, image.decode()?))).collect()
}

/// The root objects of one database, `objects` oldest first, that nothing still needs:
/// - none above the newest of `published`, the roots the registry records as published, since an object written for an
///   `RootPublish` that never landed may sit there;
/// - neither the newest published root's nor the one before it, which a failover and an epoch trim open from;
/// - no root `protected` names by its published position and top digest: a registered or pinned root, a fork edge's,
///   or one a fork child's `ForkRoot` is born on;
/// - none still `tagged` for its writer epoch, which leaves through that writer epoch's tags;
/// - at or below both the restore position and the effective read floor, except for the newest such root, which
///   supplies a restore basis at the boundary. Below the oldest root the registry records, a root
///   object counts as published once its tag is gone, which happens only once its root has landed.
///   A `ForkRoot` stands at or below every floor.
pub fn retired(
    objects: &[(ObjectKey, ColdRoot)], root_published: &BTreeSet<(u64, Digest)>, protected: &BTreeSet<(u64, Digest)>,
    tagged: &BTreeSet<ObjectKey>, floor: Timestamp, position: u64,
) -> Vec<ObjectKey> {
    let registered = |root: &ColdRoot| match root {
        ColdRoot::Root(root) => root_published.contains(&(root.root_publish.through.0, root.root_publish.root)),
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) => false,
    };
    let ranked: Vec<usize> = objects.iter().enumerate().filter(|(_, (_, root))| registered(root)).map(|(index, _)| index).collect();
    let Some(&newest) = ranked.last() else { return Vec::new() };
    let kept = match ranked.len() {
        1 => newest.saturating_sub(1),
        _ => ranked[ranked.len() - 2],
    };
    let oldest = ranked[0];
    let below_floor = |root: &ColdRoot| match root {
        ColdRoot::Root(root) => root.through.0 <= position && root.root_publish.t_through <= floor,
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) => true,
    };
    let floor_root = objects[..=newest].iter().enumerate().rev()
        .find(|(index, (key, root))| below_floor(root) && match root {
            ColdRoot::Root(_) => registered(root) || (*index < oldest && !tagged.contains(key)),
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) => true,
        })
        .map(|(index, _)| index);
    objects[..kept].iter().enumerate()
        .filter(|(index, (key, root))| Some(*index) != floor_root && below_floor(root) && !tagged.contains(key) && match root {
            ColdRoot::Root(root) => !protected.contains(&(root.root_publish.through.0, root.root_publish.root)),
            ColdRoot::Fork(_) | ColdRoot::Empty { .. } => true,
        })
        .map(|(_, (key, _))| key.clone())
        .collect()
}

fn require_format(bytes: &mut &[u8]) -> Result<()> {
    match take_u8(bytes)? {
        FORMAT => Ok(()),
        format => Err(Anomaly::unsupported("rtdb/root-format", format!("Root format {format} is not known to this node"))),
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
        return Err(Anomaly::incorrect("rtdb.multi/history-window",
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
    Anomaly::unsupported("rtdb/reroot-root", "A database root must cover committed frames")
}

pub fn malformed(detail: &str) -> Anomaly {
    Anomaly::fault("rtdb/root-malformed", format!("Malformed root: {detail}"))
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
pub async fn put_birth_root(store: &dyn ObjectStore, child: Uuid, cold: &ColdImage) -> Result<()> {
    let root @ (ColdRoot::Fork(_) | ColdRoot::Empty { .. }) = cold.decode()? else {
        return Err(Anomaly::incorrect("rtdb/birth-root", "Only a birth root, a fork child's or an empty database's, is written before its head"));
    };
    record_birth(store, child, &root).await?;
    if let ColdRoot::Fork(fork) = &root && fork.shared.is_some() && fork.catalog_owner() == child {
        rtdb_unit_store::crypt::lineage::reference_birth_root(store, fork.parent, child, fork.at, fork.root).await?;
    }
    match (root.lost(), &root) {
        (Some(lost), _) => rtdb_unit_store::crypt::lineage::record_child(store, lost, child, rtdb_unit_store::crypt::lineage::Birth::DeclaredLoss).await?,
        (None, ColdRoot::Fork(fork)) => {
            let (at, as_of) = fork.filtered.as_ref().map_or((fork.at, fork.as_of().map(|time| time.0)), |image| (image.position, Some(image.time.0)));
            let birth = rtdb_unit_store::crypt::lineage::Birth::Fork { at, as_of };
            rtdb_unit_store::crypt::lineage::record_child(store, fork.parent, child, birth).await?
        }
        (None, _) => {}
    }
    if let ColdRoot::Fork(fork) = &root && fork.catalog_owner() != child {
        rtdb_unit_store::crypt::lineage::reference_birth_root(
            store, fork.catalog_owner(), child, fork.at, fork.catalog_root().digest,
        ).await?;
    }
    root_object(child, Lsn(0))?.write(store, cold.object().encode()?).await?;
    Ok(())
}

/// Writes the root a declared-loss successor of `lost`, which no checkpoint covers, is born on, before the cell adopts
/// or creates its head, and returns it with the basis that head takes: `lost`'s own birth basis.
/// A fork child's successor inherits `lost`'s fork root, cut `DeclaredLoss` naming `lost`, on the same
/// `Fork { parent, cap }`, with the fork edge in that parent's manifest; one created empty is created empty again,
/// naming `lost` too.
/// Either is recorded in `lost`'s manifest as born of its declared loss, and joins `lost`'s fork family.
pub async fn put_unflushed_loss_successor(
    store: &dyn ObjectStore, lost: Uuid, successor: Uuid, birth_time: Timestamp,
) -> Result<(ColdImage, RootBasis)> {
    let birth = object_at(store, lost, Lsn(0)).await?;
    let cold = match (birth.decode()?, &birth.basis) {
        (ColdRoot::Empty { window, census, .. }, RootBasis::Empty) =>
            ColdImage::of(&ColdRoot::Empty { window, history: None, lost: Some(lost), census }, RootBasis::Empty)?,
        (ColdRoot::Fork(mut fork), RootBasis::Fork { .. }) => {
            if fork.filtered.is_none() {
                rtdb_unit_store::crypt::lineage::open_edge(store, fork.parent, successor, 0, Some((fork.at, fork.root))).await?;
                rtdb_unit_store::crypt::lineage::root_edge(store, fork.parent, successor, fork.at, fork.root).await?;
            }
            fork.birth_time = birth_time;
            ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost }, ..fork }), birth.basis.clone())?
        }
        _ => return Err(malformed("a birth root object is not on its birth basis")),
    };
    put_birth_root(store, successor, &cold).await?;
    let basis = cold.basis.clone();
    Ok((cold, basis))
}

/// Records `database`'s place in its fork family from the root it is born on, before that root or its head is
/// written: a fork child's parent, or `database` itself for one created empty. A repeat is a completed retry.
async fn record_birth(store: &dyn ObjectStore, database: Uuid, root: &ColdRoot) -> Result<()> {
    let parent = match root {
        ColdRoot::Empty { lost: None, .. } => database,
        ColdRoot::Empty { lost: Some(lost), .. } => *lost,
        ColdRoot::Fork(fork) => fork.parent,
        ColdRoot::Root(_) => {
            return Err(Anomaly::incorrect("rtdb/birth-record", "A database is born only on an empty root or a fork root"));
        }
    };
    rtdb_unit_store::crypt::lineage_secrets::write_birth(store, database, parent).await
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use std::sync::Arc;

    use rtdb_value::position::Version;

    use super::*;

    fn root_publish(through: u64) -> RootPublish {
        RootPublish {
            frontier: Version(through), through: rtdb_value::position::Lsn(through), root: [3; 32], codec: 1, chain: [4; 32], fold: [5; 32],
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
        };
        let as_of = ColdRoot::Fork(ForkRoot {
            cut: ForkCut::AsOf(Timestamp(5)),
            shared: Some(CappedFork { owner: Uuid::from_u128(3), digest: [3; 32], time: Timestamp(5) }),
            ..fork.clone()
        });
        let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: Uuid::from_u128(9) }, ..fork.clone() });
        let empty_history = ColdRoot::Empty { window: DAY, history: Some(Uuid::from_u128(4)), lost: None, census: rtdb_format::census::CensusRegister::ungrouped() };
        let empty_loss = ColdRoot::Empty { window: DAY, history: None, lost: Some(Uuid::from_u128(9)), census: rtdb_format::census::CensusRegister::ungrouped() };
        let filtered = ColdRoot::Fork(ForkRoot {
            filtered: Some(FilteredFork {
                owner: Uuid::from_u128(3), digest: [6; 32], position: 5, time: Timestamp(5),
                filter_digest: [5; 32], sealed_filter: Bytes::from_static(b"ciphertext"), parent_root: root.encode().unwrap(),
            }),
            ..fork.clone()
        });
        assert_eq!(filtered.depth(), 0);
        for cold in [ColdRoot::Empty { window: DAY, history: None, lost: None, census: rtdb_format::census::CensusRegister::ungrouped() }, empty_history, empty_loss, root, ColdRoot::Fork(fork), as_of, loss, filtered] {
            assert_eq!(ColdRoot::decode(&cold.encode().unwrap()).unwrap(), cold);
        }
    }

    #[test]
    fn earlier_cold_root_formats_are_refused() {
        for format in [8, 9, 10, 12, 13] {
            assert_eq!(ColdRoot::decode(&[format, FORK]).unwrap_err().code, "rtdb/root-format");
        }
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_fork_birth_time() {
        assert_eq!(ColdRoot::decode(&[17, FORK]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_an_exact_fork_census() {
        assert_eq!(ColdRoot::decode(&[16, FORK]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_capped_shared_census() {
        assert_eq!(ColdRoot::decode(&[15, FORK]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn cold_root_refuses_the_format_without_a_birth_census_register() {
        assert_eq!(ColdRoot::decode(&[14, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    const DAY: Duration = Duration::from_secs(86_400);

    #[test]
    fn a_birth_window_of_zero_or_past_the_bound_is_refused_before_any_bytes() {
        assert_eq!(ColdImage::empty(Duration::ZERO).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(MAX_HISTORY_WINDOW + Duration::from_micros(1)).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(DAY).unwrap().birth_window().unwrap(), Some(DAY));
    }

    #[test]
    fn a_head_parks_on_its_committed_chain() {
        let root = RootRef { root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0 };
        assert!(matches!(root.park([6; 32]).unwrap(), Next::Park { chain: [6, ..], through: Lsn(10), last_masking: Lsn(8), .. }));
    }

    #[test]
    fn a_root_in_format_four_is_refused() {
        assert_eq!(ColdRoot::decode(&[4, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_three_is_refused() {
        assert_eq!(ColdRoot::decode(&[3, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_two_is_refused() {
        assert_eq!(ColdRoot::decode(&[2, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_one_is_refused() {
        assert_eq!(ColdRoot::decode(&[1, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn root_names_sort_as_their_positions() {
        let db = Uuid::from_u128(1);
        let (nine, ten) = (root_key(db, Lsn(9)).unwrap(), root_key(db, Lsn(10)).unwrap());
        assert!(nine.as_str() < ten.as_str());
    }

    fn object(db: Uuid, through: u64, t_through: i64) -> (ObjectKey, ColdRoot) {
        let root = RootRef { root_publish: RootPublish { t_through: Timestamp(t_through), ..root_publish(through - 1) }, through: Lsn(through),
            last_masking: Lsn(0), depth: 0 };
        (root_key(db, Lsn(through)).unwrap(), ColdRoot::Root(root))
    }

    /// Every root among `objects`, as the registry records published roots.
    fn all_published(objects: &[(ObjectKey, ColdRoot)]) -> BTreeSet<(u64, Digest)> {
        objects.iter().filter_map(|(_, root)| match root {
            ColdRoot::Root(root) => Some((root.root_publish.through.0, root.root_publish.root)),
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) => None,
        }).collect()
    }

    #[test]
    fn superseded_roots_are_retired_while_protected_floor_and_newest_roots_survive() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=8).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let pinned = match &objects[1].1 { ColdRoot::Root(root) => (root.root_publish.through.0, root.root_publish.root), _ => unreachable!() };
        let retired = retired(&objects, &all_published(&objects), &BTreeSet::from([pinned]), &BTreeSet::new(), Timestamp(450), u64::MAX);
        // 20 is pinned, 40 is the newest root at or below the floor, 50 and later are above it, 70 and 80 the newest.
        assert_eq!(retired, vec![objects[0].0.clone(), objects[2].0.clone()]);
    }

    #[test]
    fn a_restore_to_the_floor_still_finds_its_root() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, if n == 4 { 300 } else { n as i64 * 100 })).collect();
        let floor = Timestamp(300);
        let retired = retired(&objects, &all_published(&objects), &Default::default(), &BTreeSet::new(), floor, 30);
        let kept: Vec<_> = objects.iter().filter(|(key, _)| !retired.contains(key)).collect();
        assert!(kept.iter().any(|(key, _)| key == &objects[2].0), "the root at the floor survives even when a later root has the same time");
        assert_eq!(retired, vec![objects[0].0.clone(), objects[1].0.clone()]);
    }

    #[test]
    fn a_birth_root_stays_until_a_root_of_the_childs_own_is_at_or_below_its_floor() {
        let child = Uuid::from_u128(3);
        let birth = ColdRoot::Fork(ForkRoot {
            parent: Uuid::from_u128(1), at: 7, root: [1; 32], cut: ForkCut::Head,
            depth: 1, window: DAY, birth_time: Timestamp(99), filtered: None, shared: None,
        });
        let mut objects = vec![(root_key(child, Lsn(0)).unwrap(), birth)];
        objects.extend((1..=3).map(|n| object(child, n * 10, n as i64 * 100)));
        let root_published = all_published(&objects);
        assert!(retired(&objects, &root_published, &Default::default(), &BTreeSet::new(), Timestamp(50), u64::MAX).is_empty(), "no root of its own is at or below the floor");
        assert_eq!(retired(&objects, &root_published, &Default::default(), &BTreeSet::new(), Timestamp(100), u64::MAX), vec![objects[0].0.clone()]);
    }

    #[test]
    fn a_loss_successors_birth_root_retires_like_any_birth_root() {
        let child = Uuid::from_u128(3);
        let birth = ColdRoot::Fork(ForkRoot {
            parent: Uuid::from_u128(1), at: 7, root: [1; 32], cut: ForkCut::DeclaredLoss { lost: Uuid::from_u128(1) },
            depth: 1, window: DAY, birth_time: Timestamp(99), filtered: None, shared: None,
        });
        let mut objects = vec![(root_key(child, Lsn(0)).unwrap(), birth)];
        objects.extend((1..=3).map(|n| object(child, n * 10, n as i64 * 100)));
        assert_eq!(retired(&objects, &all_published(&objects), &Default::default(), &BTreeSet::new(), Timestamp(1_000), u64::MAX),
            vec![objects[0].0.clone(), objects[1].0.clone()], "the lineage manifests carry the loss link, so the birth root goes with the superseded root");
    }

    #[test]
    fn two_unpublished_root_objects_above_the_newest_published_root_do_not_retire_it() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let root_published = all_published(&objects[..4]);
        let retired = retired(&objects, &root_published, &Default::default(), &BTreeSet::new(), Timestamp(1_000), u64::MAX);
        for kept in &objects[2..] {
            assert!(!retired.contains(&kept.0), "{} survives: the newest published root, the one before it, or an orphan above them", kept.0);
        }
        assert_eq!(retired, vec![objects[0].0.clone(), objects[1].0.clone()]);
    }

    #[test]
    fn no_root_object_is_retired_while_the_registry_records_none_as_published() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=4).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        assert!(retired(&objects, &BTreeSet::new(), &Default::default(), &BTreeSet::new(), Timestamp(1_000), u64::MAX).is_empty());
    }

    #[test]
    fn a_tagged_root_object_below_the_registrys_oldest_root_is_never_the_floor_root() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let root_published = all_published(&objects[3..]);
        let orphan = BTreeSet::from([objects[1].0.clone()]);
        assert!(retired(&objects, &root_published, &Default::default(), &orphan, Timestamp(250), u64::MAX).is_empty(),
            "the untagged root below the floor is the floor root, and the orphan is left to its writer epoch's tags");
        assert_eq!(retired(&objects, &root_published, &Default::default(), &BTreeSet::new(), Timestamp(250), u64::MAX), vec![objects[0].0.clone()],
            "an untagged root below the registry's oldest counts as published");
    }

    #[tokio::test]
    async fn the_newest_root_is_the_last_one_listed() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let db = Uuid::from_u128(1);
        for through in [9, 10, 100] {
            let root = RootRef { root_publish: root_publish(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0 };
            let image = ColdImage::of(&ColdRoot::Root(root), RootBasis::Empty).unwrap();
            root_object(db, image.through).unwrap().write(store.as_ref(), image.object().encode().unwrap()).await.unwrap();
        }
        assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
    }
}
