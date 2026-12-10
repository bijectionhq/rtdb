//! The root of roots (SHARD-v1 §8): a database of more than one shard publishes one catalog per shard, each named
//! under its shard's catalog id, and home's root lists every other shard's newest root beside its own image.
//! A database of one shard lists none, and its top pages keep the bytes they had before shards.

use {rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace}, rtdb_value::coord::SpaceId};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{error::Result, coord::{Lsn, Version}};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{TOP_PAGE_SEQ, WireRef, corrupt, is_top};

/// The id the pages and roots of `shard`'s catalog are named under, in the database whose catalog id is `database_id`.
/// Home's is the database's own, so a database of one shard names every page as it did before shards. Every other
/// shard's is derived from the database's and the shard's number, so no two shards of one database, and no shard and
/// another database, name one page alike.
pub fn shard_catalog_id(database_id: SpaceId, shard: ShardId) -> SpaceId {
    if shard == ShardId::HOME { return database_id; }
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.catalog-shard-id.v1");
    hash.update(database_id.0);
    hash.update(shard.0.to_be_bytes());
    SpaceId(hash.finalize().into())
}

/// One shard's entry in the root of roots: the places it owns, its newest root, the version that root covers, which
/// readers and completeness compare against, and the log position of the record it covers, where its replay resumes
/// and what trim keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardRoot {
    pub shard: ShardId,
    pub places: Vec<PlaceRange>,
    pub root: ObjectRef,
    pub frontier: Version,
    pub through: Lsn,
}

impl ShardRoot {
    /// Whether an exact read at `v` may start from this root: it covers no version above `v`.
    pub fn serves_exact_read(&self, v: Version) -> bool { self.frontier <= v }
}

/// The root an exact read at `v` starts from among one shard's `candidates`: the one covering the most of the line
/// without covering a version above `v`, to which the reader adds the shard's stream through `v` (SHARD-v1 §4).
/// `None` when every candidate covers a version above `v`, so an older root of the shard is needed.
pub fn exact_read_root<'a>(candidates: impl IntoIterator<Item = &'a ShardRoot>, v: Version) -> Option<&'a ShardRoot> {
    candidates.into_iter().filter(|root| root.serves_exact_read(v)).max_by_key(|root| (root.frontier, root.through))
}

/// A place range as a top page records it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WirePlace {
    Home,
    Prefixes { start: [u8; 4], end: Option<[u8; 4]> },
    /// SHARD-v2 R57, additive: a range of eight-byte cells.
    Cells { start: [u8; 8], end: Option<[u8; 8]> },
}

impl WirePlace {
    pub(super) fn of(place: &PlaceRange) -> Self {
        match place {
            PlaceRange::Home => Self::Home,
            PlaceRange::Prefixes { start, end } => Self::Prefixes { start: *start, end: *end },
            PlaceRange::Cells { start, end } => Self::Cells { start: *start, end: *end },
        }
    }

    pub(super) fn into_range(self) -> Result<PlaceRange> {
        match self {
            Self::Home => Ok(PlaceRange::Home),
            Self::Prefixes { start, end } if end.is_none_or(|end| start < end) => Ok(PlaceRange::Prefixes { start, end }),
            Self::Cells { start, end } if end.is_none_or(|end| start < end) => Ok(PlaceRange::Cells { start, end }),
            Self::Prefixes { .. } | Self::Cells { .. } => Err(corrupt("A top page records an empty place range")),
        }
    }
}

/// A [`ShardRoot`] as home's top page records it.
#[derive(Serialize, Deserialize)]
pub(super) struct WireShardRoot {
    shard: u32,
    places: Vec<WirePlace>,
    root: WireRef,
    frontier: u64,
    through: u64,
}

impl WireShardRoot {
    pub(super) fn of(root: &ShardRoot) -> Self {
        Self {
            shard: root.shard.0, places: root.places.iter().map(WirePlace::of).collect(),
            root: WireRef { database_id: root.root.name.space.bytes(), seq: root.root.name.seq, digest: root.root.digest },
            frontier: root.frontier.0, through: root.through.0,
        }
    }

    /// The entry, refused unless it names a shard other than home, owning some place, by a top page named at its
    /// `through`. The root is of the shard's catalog or, in a fork child, of the parent's shard it inherited, so its
    /// catalog id is not checked here.
    pub(super) fn into_root(self) -> Result<ShardRoot> {
        let shard = ShardId(self.shard);
        let name = ObjectName { space: ObjectSpace::from_bytes(self.root.database_id), seq: self.root.seq };
        if shard == ShardId::HOME || self.places.is_empty() {
            return Err(corrupt("The root of roots lists home, or a shard owning no place"));
        }
        if !is_top(&name) || name.seq & !TOP_PAGE_SEQ != self.through {
            return Err(corrupt("The root of roots names a shard root that is not a top page at its position"));
        }
        Ok(ShardRoot {
            shard, places: self.places.into_iter().map(WirePlace::into_range).collect::<Result<_>>()?,
            root: ObjectRef { name, digest: self.root.digest }, frontier: Version(self.frontier), through: Lsn(self.through),
        })
    }
}

/// What a top page carries after its positional fields, each present only where it says something: the image's
/// version frontier where it differs from its root's covered position, the places its shard owns where that is not all
/// of them, and, on home's root, every other shard's root. A page with none of them ends after its positional fields,
/// as every top page did before shards.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct TopTail {
    pub(super) frontier: Option<u64>,
    pub(super) places: Option<Vec<WirePlace>>,
    pub(super) shards: Option<Vec<WireShardRoot>>,
}

impl TopTail {
    pub(super) fn is_empty(&self) -> bool { self.frontier.is_none() && self.places.is_none() && self.shards.is_none() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(shard: u32, frontier: u64, through: u64) -> ShardRoot {
        let database_id = shard_catalog_id(SpaceId([5; 32]), ShardId(shard));
        ShardRoot {
            shard: ShardId(shard), places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }],
            root: ObjectRef { name: super::super::root_name(database_id, Lsn(through)), digest: [shard as u8; 32] },
            frontier: Version(frontier), through: Lsn(through),
        }
    }

    #[test]
    fn home_keeps_the_database_s_catalog_id_and_every_other_shard_names_its_own() {
        let database = SpaceId([5; 32]);
        assert_eq!(shard_catalog_id(database, ShardId::HOME), database);
        let (one, two) = (shard_catalog_id(database, ShardId(1)), shard_catalog_id(database, ShardId(2)));
        assert!(one != database && two != database && one != two);
        assert_ne!(shard_catalog_id(SpaceId([6; 32]), ShardId(1)), one);
    }

    #[test]
    fn an_exact_read_starts_from_the_newest_root_covering_no_version_above_it() {
        let roots = [root(1, 10, 4), root(1, 30, 9), root(1, 20, 7)];
        assert_eq!(exact_read_root(&roots, Version(25)), Some(&roots[2]));
        assert_eq!(exact_read_root(&roots, Version(30)), Some(&roots[1]));
        assert_eq!(exact_read_root(&roots, Version(10)), Some(&roots[0]));
        assert_eq!(exact_read_root(&roots, Version(9)), None, "every root covers a version above the read");
    }

    #[test]
    fn a_shard_root_entry_round_trips_and_is_refused_for_home_no_place_or_another_position() {
        let entry = root(1, 30, 9);
        assert_eq!(WireShardRoot::of(&entry).into_root().unwrap(), entry);
        let home = ShardRoot { shard: ShardId::HOME, ..entry.clone() };
        assert!(WireShardRoot::of(&home).into_root().is_err());
        let moved = ShardRoot { through: Lsn(8), ..entry.clone() };
        assert!(WireShardRoot::of(&moved).into_root().is_err());
        let leaf = ShardRoot { root: ObjectRef { name: ObjectName { seq: 9, ..entry.root.name }, ..entry.root }, ..entry.clone() };
        assert!(WireShardRoot::of(&leaf).into_root().is_err());
        let nowhere = ShardRoot { places: Vec::new(), ..entry };
        assert!(WireShardRoot::of(&nowhere).into_root().is_err());
    }
}
