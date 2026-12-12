//! The root of roots (SHARD-v1 §8): a database of more than one shard publishes one catalog per shard, each named
//! under its shard's catalog id, and home's root lists every other shard's newest root beside its own image.
//! A database of one shard lists none, and its top pages keep the bytes they had before shards.

use std::sync::Arc;

use {rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace}, rtdb_value::coord::SpaceId};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}, id::TableRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{BoundedCatalog, TOP_PAGE_SEQ, WireRef, corrupt, is_top};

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

impl BoundedCatalog {
    /// The places this catalog's shard owns, `None` for all of them, as the catalog of a database of one shard owns.
    pub fn places(&self) -> Option<&[PlaceRange]> { self.root.places.as_deref() }

    /// The catalog recording that its shard owns `places`, `None` for all of them. A shard owns some place, so an
    /// empty list is refused.
    pub fn with_places(&self, places: Option<Vec<PlaceRange>>) -> Result<Self> {
        if places.as_ref().is_some_and(Vec::is_empty) {
            return Err(Anomaly::from_code(crate::errors::SHARD_PLACES, "A shard's catalog owns some place"));
        }
        let mut next = self.clone();
        next.root.places = places;
        Ok(next)
    }

    /// On home's catalog, the root of roots: every other shard's newest root, in shard order; none for a database of
    /// one shard.
    pub fn shard_roots(&self) -> &[ShardRoot] { &self.root.shards }

    /// Home's catalog listing `roots` as the other shards' newest roots: each of a shard other than home, owning some
    /// place, named at its covered position, at most one per shard; they are kept in shard order.
    pub fn with_shard_roots(&self, mut roots: Vec<ShardRoot>) -> Result<Self> {
        let refuse = |message: &str| -> Result<Self> { Err(Anomaly::from_code(crate::errors::SHARD_ROOTS, message.to_owned())) };
        roots.sort_by_key(|root| root.shard);
        if roots.windows(2).any(|pair| pair[0].shard == pair[1].shard) {
            return refuse("The root of roots lists one shard twice");
        }
        if roots.iter().any(|root| {
            root.shard == ShardId::HOME || root.places.is_empty() || !is_top(&root.root.name)
                || root.root.name.seq & !TOP_PAGE_SEQ != root.through.0
        }) {
            return refuse("The root of roots lists home, a shard owning no place, or a root not named at its position");
        }
        let mut next = self.clone();
        next.root.shards = roots;
        Ok(next)
    }

    /// For an exact read at `v` on home's catalog, each other shard with the root the read starts from: its listed
    /// root where that covers no version above `v`, otherwise `None`, and the reader takes an older root of the shard
    /// ([`exact_read_root`]). Home's own image serves the read where its frontier is at or below `v`.
    pub fn shard_roots_at(&self, v: Version) -> impl Iterator<Item = (ShardId, Option<&ShardRoot>)> + '_ {
        self.root.shards.iter().map(move |root| (root.shard, root.serves_exact_read(v).then_some(root)))
    }

    /// Installs `root`, another catalog of this one's database (a shard's root its root of roots lists, SHARD-v1 §8),
    /// through this catalog's store, lineage key and page cache, following the successors this one follows.
    pub async fn install_listed(&self, root: ObjectRef) -> Result<Self> {
        let installed = Self::install(root, Arc::clone(&self.store.objects), self.store.names.clone(), Arc::clone(&self.cache)).await?;
        Ok(installed.with_successors(Arc::clone(&self.successors)))
    }

    /// Excludes an owner-local table's files from a split receiver's copy of this catalog.
    pub(crate) fn without_split_table(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        next.tables.remove(table);
        next
    }
}
