//! The fold a home Mark commits to (R79 §3.1): a canonical, tenant-free summary of home's log that a reader checks a cut
//! against without asking any node. The Mark record carries its digest, the Mark frame's `HEADER_CONTROL` commitment is
//! that digest ([`crate::frame_header::mark_fold_digest`]), and a follower recomputes the fold from home's log during
//! replay, refusing a Mark whose digest differs (`rtdb.shard/fold-mismatch`).
//!
//! Every tree is an RFC 6962 tree committed with its size ([`crate::merkle`]); each kind of leaf has its own domain and a
//! fixed-width big-endian encoding, so a leaf of one tree never opens in another. Every byte here is a version, a log
//! position, a shard number, a database id, a segment id or a digest: no tenant byte.
//!
//! **Trees.**
//! - `tenures`: one row per home tenure, `{home_epoch, first_version, lease_v_at_end | open}`, in tenure order (V9′).
//! - `trail`: one leaf per roster-changing home record ([`TrailKind`]), appended ([`Peaks`]); each leaf commits the
//!   placement tiling, the placed tables and the owner rows in force from its version.
//! - `owners`: the current owner rows, by shard, home's included.
//! - `segments`: the owner segment index, by `(shard, epoch, base_lsn)` (S1); append-only within an epoch, kept across
//!   epoch changes, pruned below the history floor.
//! - `tables`: the placed tables, by oid.
//! - `undone`: the retained undone version intervals `(cap_version, marker_version]`, by `cap_version`.

use rtdb_value::{cell::CellRange, coord::Lsn, place::{FamilyId, FamilyKey}};

use crate::frame_header::mark_fold_digest;
use crate::merkle::{Hash, Peaks, TreeRoot, leaf_hash};

const MARK_FOLD_VERSION: u8 = 1;

/// The most peaks a trail may have: one per bit of [`crate::merkle::MAX_LEAVES`].
const MAX_PEAKS: usize = 49;

/// Who the database's current incarnation began with (R79 §6): the home log position of its newest `Restored` marker,
/// 0 at birth, with the restore's cap and the marker's own version (both 0 at birth). Undone intervals are versions; the
/// incarnation id is the marker's log position, as RTDB writes it and Bijection verifies it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Incarnation {
    pub marker_lsn: u64,
    pub cap_version: u64,
    pub marker_version: u64,
}

impl Incarnation {
    /// The physical Home position of the restore marker that began this incarnation.
    pub fn marker_position(self) -> Lsn { Lsn(self.marker_lsn) }

    /// The incarnation a `Restored` marker begins, from the control fields its frame's header commits to
    /// ([`crate::frame_header::RestoredControlFields`], the value Bijection's lineage opens): the marker's home log
    /// position, its cap and its own version. The one map between the two, so the fold and the opened marker never drift.
    pub fn of_restored(fields: &crate::frame_header::RestoredControlFields) -> Self {
        Self { marker_lsn: fields.marker_position.0, cap_version: fields.cap_position.0, marker_version: fields.marker_version.0 }
    }
}

/// A declared owner loss home is restoring through (SHARD-v2 R60 L1): its bound `c0`, and the version of the declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Restoring {
    pub c0: u64,
    pub declared_at: u64,
}

/// The fold of home's log at a Mark (R79 §3.1 `MarkFold v1`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MarkFold {
    /// The Mark's `w`, the cut it certifies (R87 X.36.1): at or below its frame's header version, which keeps the frame's
    /// Control position.
    pub w: u64,
    pub lease_v: u64,
    pub lease_t: i64,
    /// The writer epoch of the home that wrote the Mark.
    pub home_epoch: u64,
    /// The version of the database's first `Place`.
    pub placed_from: u64,
    pub tenures: TreeRoot,
    pub trail: Peaks,
    pub owners: TreeRoot,
    pub segments: TreeRoot,
    pub tables: TreeRoot,
    pub incarnation: Incarnation,
    pub undone: TreeRoot,
    pub restoring: Option<Restoring>,
}

impl MarkFold {
    /// The closed canonical encoding: no padding, no optional field but `restoring`'s tag, every tree's size.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(1 + 5 * 8 + 6 * 40 + 8 + 1 + 32 * self.trail.peaks().len() + 24 + 17);
        bytes.push(MARK_FOLD_VERSION);
        bytes.extend(self.w.to_be_bytes());
        bytes.extend(self.lease_v.to_be_bytes());
        bytes.extend(self.lease_t.to_be_bytes());
        bytes.extend(self.home_epoch.to_be_bytes());
        bytes.extend(self.placed_from.to_be_bytes());
        self.tenures.encode_into(&mut bytes);
        bytes.extend(self.trail.size().to_be_bytes());
        bytes.push(self.trail.peaks().len() as u8);
        for peak in self.trail.peaks() {
            bytes.extend(peak);
        }
        self.owners.encode_into(&mut bytes);
        self.segments.encode_into(&mut bytes);
        self.tables.encode_into(&mut bytes);
        bytes.extend(self.incarnation.marker_lsn.to_be_bytes());
        bytes.extend(self.incarnation.cap_version.to_be_bytes());
        bytes.extend(self.incarnation.marker_version.to_be_bytes());
        self.undone.encode_into(&mut bytes);
        match self.restoring {
            None => bytes.push(0),
            Some(Restoring { c0, declared_at }) => {
                bytes.push(1);
                bytes.extend(c0.to_be_bytes());
                bytes.extend(declared_at.to_be_bytes());
            }
        }
        bytes
    }

    /// Decodes [`Self::encode`]'s bytes, refusing any other: a trail whose peaks do not match its size, a tree whose empty
    /// root is not the empty root, or a trailing byte.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes.strip_prefix(&[MARK_FOLD_VERSION])?;
        let w = u64::from_be_bytes(take(&mut cursor)?);
        let lease_v = u64::from_be_bytes(take(&mut cursor)?);
        let lease_t = i64::from_be_bytes(take(&mut cursor)?);
        let home_epoch = u64::from_be_bytes(take(&mut cursor)?);
        let placed_from = u64::from_be_bytes(take(&mut cursor)?);
        let tenures = TreeRoot::take(&mut cursor)?;
        let trail_size = u64::from_be_bytes(take(&mut cursor)?);
        let [count] = take::<1>(&mut cursor)?;
        if usize::from(count) > MAX_PEAKS {
            return None;
        }
        let peaks = (0..count).map(|_| take::<32>(&mut cursor)).collect::<Option<Vec<_>>>()?;
        let trail = Peaks::from_parts(peaks, trail_size)?;
        let owners = TreeRoot::take(&mut cursor)?;
        let segments = TreeRoot::take(&mut cursor)?;
        let tables = TreeRoot::take(&mut cursor)?;
        let incarnation = Incarnation {
            marker_lsn: u64::from_be_bytes(take(&mut cursor)?),
            cap_version: u64::from_be_bytes(take(&mut cursor)?),
            marker_version: u64::from_be_bytes(take(&mut cursor)?),
        };
        let undone = TreeRoot::take(&mut cursor)?;
        let restoring = match take::<1>(&mut cursor)? {
            [0] => None,
            [1] => Some(Restoring { c0: u64::from_be_bytes(take(&mut cursor)?), declared_at: u64::from_be_bytes(take(&mut cursor)?) }),
            _ => return None,
        };
        cursor.is_empty().then_some(Self {
            w, lease_v, lease_t, home_epoch, placed_from, tenures, trail, owners, segments, tables, incarnation, undone, restoring,
        })
    }

    /// The digest a Mark record and its frame's `HEADER_CONTROL` commitment carry.
    pub fn digest(&self) -> [u8; 32] {
        mark_fold_digest(&self.encode())
    }
}

/// A leaf kind of a fold tree: its domain, its fixed encoding and its order key.
pub trait FoldLeaf: Sized {
    const DOMAIN: &'static [u8];
    fn encode(&self) -> Vec<u8>;
    fn decode(bytes: &[u8]) -> Option<Self>;
    fn leaf(&self) -> Hash { leaf_hash(Self::DOMAIN, &self.encode()) }
}

/// The tree of `leaves`, already in their tree's order.
pub fn tree_of<L: FoldLeaf>(leaves: &[L]) -> TreeRoot {
    TreeRoot::of(&leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>())
}

/// One home tenure (V9′, R79 §3.1): the home epoch, the first version it granted under, and the lease it ended at, or open
/// while it is the current one. A same-seat resume under the same epoch continues its row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TenureRow {
    pub home_epoch: u64,
    pub first_version: u64,
    pub lease_v_at_end: Option<u64>,
}

impl TenureRow {
    /// Whether a grant made under `home_epoch` at version `u` lies in this tenure and below its lease.
    pub fn admits(&self, home_epoch: u64, u: u64) -> bool {
        self.home_epoch == home_epoch && u >= self.first_version && self.lease_v_at_end.is_none_or(|end| u <= end)
    }
}

impl FoldLeaf for TenureRow {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/tenure/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(25);
        bytes.extend(self.home_epoch.to_be_bytes());
        bytes.extend(self.first_version.to_be_bytes());
        put_option(&mut bytes, self.lease_v_at_end);
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let home_epoch = u64::from_be_bytes(take(&mut cursor)?);
        let first_version = u64::from_be_bytes(take(&mut cursor)?);
        let lease_v_at_end = take_option(&mut cursor)?;
        cursor.is_empty().then_some(Self { home_epoch, first_version, lease_v_at_end })
    }
}

/// The home record a trail leaf stands for (R79 §3.1). `Tables` is a change of the placed tables, which changes who
/// answers a selection as a `Place` does (resolved conservatively: R79 lists the roster records, and a table that becomes
/// placed between them must not read as home's).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum TrailKind {
    Place,
    Stream,
    ShardLossDeclared,
    ShardSuccession,
    Restored,
    Tables,
    Tenancy { changed: CellRange },
}

impl TrailKind {
    fn tag(self) -> u8 {
        match self {
            Self::Place => 1,
            Self::Stream => 2,
            Self::ShardLossDeclared => 3,
            Self::ShardSuccession => 4,
            Self::Restored => 5,
            Self::Tables => 6,
            Self::Tenancy { .. } => 7,
        }
    }

    fn of(tag: u8) -> Option<Self> {
        Some(match tag {
            1 => Self::Place,
            2 => Self::Stream,
            3 => Self::ShardLossDeclared,
            4 => Self::ShardSuccession,
            5 => Self::Restored,
            6 => Self::Tables,
            _ => return None,
        })
    }
}

/// One step of the placement trail (R79 §3.1): from `version` until the next leaf, the cells tile as `placement`, the
/// placed tables are `tables`, and the owners are `owners`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TrailLeaf {
    pub version: u64,
    pub kind: TrailKind,
    pub placement: TreeRoot,
    pub tables: TreeRoot,
    pub owners: TreeRoot,
    /// Absent until the first span. From then on even a vacant tree has an explicit root.
    #[serde(default)]
    pub tenancy: Option<TreeRoot>,
}

impl FoldLeaf for TrailLeaf {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/trail/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(186);
        bytes.extend(self.version.to_be_bytes());
        bytes.push(self.kind.tag());
        self.placement.encode_into(&mut bytes);
        self.tables.encode_into(&mut bytes);
        self.owners.encode_into(&mut bytes);
        if let Some(tenancy) = self.tenancy {
            tenancy.encode_into(&mut bytes);
            if let TrailKind::Tenancy { changed } = self.kind {
                encode_cell_range(&mut bytes, changed);
            }
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let version = u64::from_be_bytes(take(&mut cursor)?);
        let [tag] = take::<1>(&mut cursor)?;
        let placement = TreeRoot::take(&mut cursor)?;
        let tables = TreeRoot::take(&mut cursor)?;
        let owners = TreeRoot::take(&mut cursor)?;
        let tenancy = match cursor.len() {
            0 if tag != 7 => None,
            40 if tag != 7 => Some(TreeRoot::take(&mut cursor)?),
            57 if tag == 7 => Some(TreeRoot::take(&mut cursor)?),
            _ => return None,
        };
        let kind = if tag == 7 {
            TrailKind::Tenancy { changed: decode_cell_range(&mut cursor)? }
        } else {
            TrailKind::of(tag)?
        };
        cursor.is_empty().then_some(Self { version, kind, placement, tables, owners, tenancy })
    }
}

/// A tenancy span in family-major order, with identities represented by digests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenancyLeaf {
    pub cells: CellRange,
    pub family: FamilyId,
    pub participant: Hash,
    pub tenure: u64,
    pub decision: Hash,
    pub seated_database: [u8; 16],
    /// The version of the Restored marker, zero at birth.
    pub seated_marker: u64,
    pub claims_required: bool,
}

impl TenancyLeaf {
    pub fn family_key(&self) -> FamilyKey {
        FamilyKey { prefix: ((self.cells.start >> 32) as u32).to_be_bytes(), family: self.family }
    }
}

impl FoldLeaf for TenancyLeaf {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/tenancy/v2\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(146);
        encode_cell_range(&mut bytes, self.cells);
        bytes.extend(self.family.0);
        bytes.extend(self.participant);
        bytes.extend(self.tenure.to_be_bytes());
        bytes.extend(self.decision);
        bytes.extend(self.seated_database);
        bytes.extend(self.seated_marker.to_be_bytes());
        bytes.push(u8::from(self.claims_required));
        bytes
    }

    fn decode(mut bytes: &[u8]) -> Option<Self> {
        let cells = decode_cell_range(&mut bytes)?;
        let family = FamilyId(take(&mut bytes)?);
        let participant = take(&mut bytes)?;
        let tenure = u64::from_be_bytes(take(&mut bytes)?);
        let decision = take(&mut bytes)?;
        let seated_database = take(&mut bytes)?;
        let seated_marker = u64::from_be_bytes(take(&mut bytes)?);
        let claims_required = match take::<1>(&mut bytes)? {
            [0] => false,
            [1] => true,
            _ => return None,
        };
        (bytes.is_empty() && tenure > 0).then_some(Self {
            cells, family, participant, tenure, decision, seated_database, seated_marker, claims_required,
        })
    }
}

/// A fixed 17-byte cell range. The top of the space has one spelling.
fn encode_cell_range(bytes: &mut Vec<u8>, range: CellRange) {
    bytes.extend(range.start.to_be_bytes());
    bytes.push(u8::from(range.end.is_some()));
    bytes.extend(range.end.unwrap_or_default().to_be_bytes());
}

fn decode_cell_range(bytes: &mut &[u8]) -> Option<CellRange> {
    let start = u64::from_be_bytes(take(bytes)?);
    let [tag] = take::<1>(bytes)?;
    let end = u64::from_be_bytes(take(bytes)?);
    let end = match tag {
        0 if end == 0 => None,
        1 => Some(end),
        _ => return None,
    };
    CellRange::new(start, end).ok()
}

/// An owner's row (R79 §3.1): its database and epoch, the version its epoch began at, the version it is fenced through
/// (its final version for a merged giver, the fence of a failover), and its last grant as home's Mark lists it. Home's
/// row is shard 0 with the database's own id, epoch 0, and no fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct OwnerRow {
    pub shard: u32,
    pub database: [u8; 16],
    pub epoch: u64,
    pub epoch_from: u64,
    pub fenced_through: u64,
    pub last_grant: u64,
}

impl FoldLeaf for OwnerRow {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/owner/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + 16 + 32);
        bytes.extend(self.shard.to_be_bytes());
        bytes.extend(self.database);
        bytes.extend(self.epoch.to_be_bytes());
        bytes.extend(self.epoch_from.to_be_bytes());
        bytes.extend(self.fenced_through.to_be_bytes());
        bytes.extend(self.last_grant.to_be_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let row = Self {
            shard: u32::from_be_bytes(take(&mut cursor)?),
            database: take(&mut cursor)?,
            epoch: u64::from_be_bytes(take(&mut cursor)?),
            epoch_from: u64::from_be_bytes(take(&mut cursor)?),
            fenced_through: u64::from_be_bytes(take(&mut cursor)?),
            last_grant: u64::from_be_bytes(take(&mut cursor)?),
        };
        cursor.is_empty().then_some(row)
    }
}

/// One entry of the owner segment index (R79 §3.2, S1): from log position `base_lsn` of `shard`'s database under `epoch`,
/// its frames lie in `segment`, whose genesis digests to `genesis_digest`. The index is ordered by `(shard, epoch,
/// base_lsn)`; an entry at a base at or below an earlier one's supersedes it (S2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SegmentEntry {
    pub shard: u32,
    pub epoch: u64,
    pub base_lsn: u64,
    pub segment: [u8; 16],
    pub genesis_digest: [u8; 32],
}

impl SegmentEntry {
    /// The index order.
    pub fn key(&self) -> (u32, u64, u64) { (self.shard, self.epoch, self.base_lsn) }
}

/// The `genesis_digest` a [`SegmentEntry`] and an `OwnerSegment` record carry (R79 §3.2): `SHA-256` of the segment
/// genesis's canonical bytes (`SegmentGenesis::bytes`) under its own domain. A certificate inlines the genesis, and the
/// verifier recomputes this digest from it.
pub fn segment_genesis_digest(genesis: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new_with_prefix(b"rtdb/owner-genesis/v1\0");
    hash.update(genesis);
    hash.finalize().into()
}

impl FoldLeaf for SegmentEntry {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/segment/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + 16 + 16 + 32);
        bytes.extend(self.shard.to_be_bytes());
        bytes.extend(self.epoch.to_be_bytes());
        bytes.extend(self.base_lsn.to_be_bytes());
        bytes.extend(self.segment);
        bytes.extend(self.genesis_digest);
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let entry = Self {
            shard: u32::from_be_bytes(take(&mut cursor)?),
            epoch: u64::from_be_bytes(take(&mut cursor)?),
            base_lsn: u64::from_be_bytes(take(&mut cursor)?),
            segment: take(&mut cursor)?,
            genesis_digest: take(&mut cursor)?,
        };
        cursor.is_empty().then_some(entry)
    }
}

/// One cell range of the canonical placement tiling (R79 §3.3): the cells `[start, end)`, `end` `None` reaching `2^64`,
/// owned by `shard` (home's cells are explicit leaves of shard 0). The leaves of one trail step tile `[0, 2^64)` in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct PlacementLeaf {
    pub start: u64,
    pub end: Option<u64>,
    pub shard: u32,
}

impl PlacementLeaf {
    /// The exclusive end, up to `2^64`.
    pub fn end_wide(&self) -> u128 { self.end.map_or(1 << 64, u128::from) }
}

impl FoldLeaf for PlacementLeaf {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/placement/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(8 + 9 + 4);
        bytes.extend(self.start.to_be_bytes());
        put_option(&mut bytes, self.end);
        bytes.extend(self.shard.to_be_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let start = u64::from_be_bytes(take(&mut cursor)?);
        let end = take_option(&mut cursor)?;
        let shard = u32::from_be_bytes(take(&mut cursor)?);
        (cursor.is_empty() && end.is_none_or(|end| end > start)).then_some(Self { start, end, shard })
    }
}

/// A placed table, by oid (R79 §3.1 `tables_root`). A selected table that is not a leaf is at home.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct TableLeaf {
    pub oid: u32,
}

impl FoldLeaf for TableLeaf {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/table/v1\0";

    fn encode(&self) -> Vec<u8> { self.oid.to_be_bytes().to_vec() }

    fn decode(bytes: &[u8]) -> Option<Self> {
        Some(Self { oid: u32::from_be_bytes(bytes.try_into().ok()?) })
    }
}

/// A retained undone interval of versions, `(cap_version, marker_version]` (R79 §3.1): a restore undid every version above
/// its cap up to its marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct UndoneLeaf {
    pub cap_version: u64,
    pub marker_version: u64,
}

impl UndoneLeaf {
    pub fn holds(&self, v: u64) -> bool { self.cap_version < v && v <= self.marker_version }
}

impl FoldLeaf for UndoneLeaf {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/undone/v1\0";

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(16);
        bytes.extend(self.cap_version.to_be_bytes());
        bytes.extend(self.marker_version.to_be_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = bytes;
        let leaf = Self { cap_version: u64::from_be_bytes(take(&mut cursor)?), marker_version: u64::from_be_bytes(take(&mut cursor)?) };
        (cursor.is_empty() && leaf.cap_version < leaf.marker_version).then_some(leaf)
    }
}

fn put_option(bytes: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => bytes.push(0),
        Some(value) => {
            bytes.push(1);
            bytes.extend(value.to_be_bytes());
        }
    }
}

fn take_option(cursor: &mut &[u8]) -> Option<Option<u64>> {
    match take::<1>(cursor)? {
        [0] => Some(None),
        [1] => Some(Some(u64::from_be_bytes(take(cursor)?))),
        _ => None,
    }
}

fn take<const N: usize>(cursor: &mut &[u8]) -> Option<[u8; N]> {
    let (value, rest) = cursor.split_first_chunk::<N>()?;
    *cursor = rest;
    Some(*value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merkle::RangeProof;

    #[test]
    fn tenancy_trail_extensions_preserve_legacy_lengths_and_refuse_missing_hulls() {
        let empty = TreeRoot::empty();
        let base = TrailLeaf { version: 3, kind: TrailKind::Place, placement: empty, tables: empty, owners: empty, tenancy: None };
        let rooted = TrailLeaf { tenancy: Some(empty), ..base };
        let changed = TrailLeaf { kind: TrailKind::Tenancy { changed: CellRange { start: u64::MAX, end: None } }, ..rooted };
        for (leaf, size) in [(base, 129), (rooted, 169), (changed, 186)] {
            let bytes = leaf.encode();
            assert_eq!(bytes.len(), size);
            assert_eq!(TrailLeaf::decode(&bytes), Some(leaf));
        }
        let bytes = changed.encode();
        assert_eq!(&bytes[129..169], &rooted.encode()[129..169]);
        assert_eq!(TrailLeaf::decode(&bytes[..169]), None);
        let mut noncanonical = bytes;
        noncanonical[185] = 1;
        assert_eq!(TrailLeaf::decode(&noncanonical), None);
    }

    fn fold() -> MarkFold {
        let rows = [
            OwnerRow { shard: 0, database: [1; 16], epoch: 0, epoch_from: 0, fenced_through: 0, last_grant: 0 },
            OwnerRow { shard: 2, database: [2; 16], epoch: 3, epoch_from: 40, fenced_through: 39, last_grant: 57 },
        ];
        let tiling = [PlacementLeaf { start: 0, end: Some(1 << 40), shard: 0 }, PlacementLeaf { start: 1 << 40, end: None, shard: 2 }];
        let mut trail = Peaks::default();
        for version in [12, 40] {
            trail.push(TrailLeaf { version, kind: TrailKind::Place, placement: tree_of(&tiling), tables: tree_of(&[TableLeaf { oid: 7 }]), owners: tree_of(&rows), tenancy: None }.leaf());
        }
        MarkFold {
            w: 60, lease_v: 90, lease_t: 1_000, home_epoch: 4, placed_from: 12,
            tenures: tree_of(&[TenureRow { home_epoch: 4, first_version: 1, lease_v_at_end: None }]),
            trail, owners: tree_of(&rows),
            segments: tree_of(&[SegmentEntry { shard: 2, epoch: 3, base_lsn: 1, segment: [5; 16], genesis_digest: [6; 32] }]),
            tables: tree_of(&[TableLeaf { oid: 7 }]),
            incarnation: Incarnation::default(),
            undone: TreeRoot::empty(),
            restoring: Some(Restoring { c0: 50, declared_at: 55 }),
        }
    }

    #[test]
    fn a_fold_round_trips_through_its_one_encoding_and_its_digest_binds_every_field() {
        let fold = fold();
        let bytes = fold.encode();
        assert_eq!(MarkFold::decode(&bytes), Some(fold.clone()));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(MarkFold::decode(&trailing), None, "a trailing byte");
        let mut other = fold.clone();
        other.home_epoch += 1;
        assert_ne!(other.digest(), fold.digest(), "the home epoch");
        let mut other = fold.clone();
        other.trail.push([9; 32]);
        assert_ne!(other.digest(), fold.digest(), "the trail");
        let mut other = fold.clone();
        other.restoring = None;
        assert_ne!(other.digest(), fold.digest(), "the restoring bound");
    }

    #[test]
    fn a_fold_whose_trail_peaks_disagree_with_its_size_is_refused() {
        let mut bytes = fold().encode();
        // The trail's size follows the version, five fields of 8 and the tenure tree's 40 bytes.
        let at = 1 + 5 * 8 + 40;
        bytes[at..at + 8].copy_from_slice(&3_u64.to_be_bytes());
        assert_eq!(MarkFold::decode(&bytes), None);
    }

    #[test]
    fn each_leaf_round_trips_and_opens_only_in_its_own_tree() {
        let row = OwnerRow { shard: 2, database: [2; 16], epoch: 3, epoch_from: 40, fenced_through: 39, last_grant: 57 };
        assert_eq!(OwnerRow::decode(&row.encode()), Some(row));
        let entry = SegmentEntry { shard: 2, epoch: 3, base_lsn: 1, segment: [5; 16], genesis_digest: [6; 32] };
        assert_eq!(SegmentEntry::decode(&entry.encode()), Some(entry));
        let leaf = PlacementLeaf { start: 4, end: None, shard: 1 };
        assert_eq!(PlacementLeaf::decode(&leaf.encode()), Some(leaf));
        assert_eq!(PlacementLeaf::decode(&PlacementLeaf { start: 4, end: Some(4), shard: 1 }.encode()), None, "an empty range");
        let tenure = TenureRow { home_epoch: 4, first_version: 1, lease_v_at_end: Some(90) };
        assert_eq!(TenureRow::decode(&tenure.encode()), Some(tenure));
        assert!(tenure.admits(4, 90) && !tenure.admits(4, 91) && !tenure.admits(5, 10));
        let undone = UndoneLeaf { cap_version: 10, marker_version: 20 };
        assert_eq!(UndoneLeaf::decode(&undone.encode()), Some(undone));
        assert!(undone.holds(11) && undone.holds(20) && !undone.holds(10));
        assert_ne!(TableLeaf { oid: 1 }.leaf(), leaf_hash(UndoneLeaf::DOMAIN, &1_u32.to_be_bytes()), "domains separate trees");
    }

    #[test]
    fn an_owner_row_proves_into_its_tree_and_a_forged_one_does_not() {
        let rows = [
            OwnerRow { shard: 0, database: [1; 16], epoch: 0, epoch_from: 0, fenced_through: 0, last_grant: 0 },
            OwnerRow { shard: 2, database: [2; 16], epoch: 3, epoch_from: 40, fenced_through: 39, last_grant: 57 },
            OwnerRow { shard: 5, database: [3; 16], epoch: 1, epoch_from: 12, fenced_through: 0, last_grant: 58 },
        ];
        let leaves = rows.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
        let tree = tree_of(&rows);
        let proof = RangeProof::prove(&leaves, 1, 1).unwrap();
        assert!(proof.verifies(&[rows[1].leaf()], &tree));
        let forged = OwnerRow { epoch: 4, ..rows[1] };
        assert!(!proof.verifies(&[forged.leaf()], &tree), "a stale or forged epoch");
    }
}
