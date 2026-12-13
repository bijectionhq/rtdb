//! A shard's flush into its own catalog (SHARD-v1 §8 "Flush" and "Root of roots", §11 F6 and F7): the one
//! [`ShardFlush`] the stage-1 runtime runs.
//!
//! - A shard other than home freezes its live index, writes one level-0 file per table through `flush_cut`, each placed
//!   table's file named under its places' partition, folds the publications into its catalog, and writes its root
//!   under its own catalog id ([`shard_catalog_id`]), recording its places and its version frontier. Nothing is
//!   appended to home's log: the root is reachable once home's next root lists it.
//! - Home flushes the same way, and publishes its root, the root of roots, on its own stream: its `Publish` records,
//!   a `Beacon`, and the `RootPublish` naming the beacon's log position, appended alone ([`Home::append_exclusive`]) so
//!   that a replay of home's multiplexed log folds the same catalog and finds the beacon right before the root. The
//!   `RootPublish` carries the frame chain at the beacon, linked from the newest root's as today's flush links it.
//!
//! Before a root is written its catalog drops the column sketches of every table the lineage chain's erasures name
//! past its last drop, and of every table whose sketch page it cannot read, as today's root does
//! (`drop_inherited_sketches`): a shard other than home folds the drop into the image its root names, and home appends
//! a `SketchesDropped` in its root's group, so a replay of its log folds it at the same version.
//!
//! No publication of a shard's flush can be planned before an erase of its table that it does not absorb, which today's
//! cut re-uploads for (`absorbing_later_erases`): today's upload runs while its writer goes on appending, but a shard
//! flushes over its writer at rest, and folds each publication into the head it planned it at, home's under the log to
//! itself, so no erase lands between. The catalog's own check refuses the fold, failing the flush, if one ever did.
//!
//! Each root returned is the root of roots' entry for its shard: `frontier`, the version its image covers, and
//! `through`, the log position of the shard's last frame it covers, where its replay resumes and trim keeps.

use crate::HeadPlacement as _;
use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use {rtdb_fold_persisted::catalog::publish::RootPublish, rtdb_budget::memory::MemoryBudget};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_fold_persisted::catalog::PublishRecord;
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, CatalogEvent, FoldImage, ShardRoot, catalog_id, roots::write_root},
    head::HeadState,
};
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_unit_store::reclaim_ledger::{CollectionRecords, Retirement};
use rtdb_value::object::ObjectRef;
use rtdb_fold_persisted::{catalog::retirement::root_changes, durable_roots};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::{Lsn, Version}, timestamp::Timestamp};

use rtdb_writer::flush_cut::{PublicationStores, flush_cut};
use rtdb_writer::flush::{CATALOG_CODEC, Publications};
use crate::{FamilyClosure, Home, ShardFlush, ShardWriter};

pub(crate) fn clamp_root_frontier(frontier: Version, first_open: Option<Version>) -> Version {
    first_open.map_or(frontier, |v| frontier.min(Version(v.0.saturating_sub(1))))
}

pub(crate) fn check_root_frontier(frontier: Version, first_open: Option<Version>) -> Result<()> {
    if let Some(v) = first_open.filter(|v| frontier >= *v) {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
            "The root frontier reaches an unsettled owner fold")
            .with_context("frontier", frontier.0.into()).with_context("xact", v.0.into()));
    }
    Ok(())
}

/// The stage-1 flush of every shard of one database into its own catalog.
pub struct CatalogFlush {
    /// The database: each shard's catalog id is derived from it and the shard's number.
    database: uuid::Uuid,
    /// Home, which only home's own flush appends through; a shard seated on another node flushes with none.
    home: Option<Arc<Home>>,
    publications: Publications,
    memory: Arc<MemoryBudget>,
    /// Each shard's newest root and its image: the base its next root writes its page delta against, and the root its
    /// successor retires.
    roots: Mutex<BTreeMap<ShardId, (ObjectRef, Arc<BoundedCatalog>)>>,
    /// Where home's next `RootPublish` chain starts: the newest root's chain and the log position after the record it
    /// covers ([`rtdb_writer::flush::FlushRead::chain_from`]); `None` once the log was trimmed with no root.
    chain: Mutex<Option<([u8; 32], logkeeper_contract::Lsn)>>,
    /// The lineage chain's erasures as the database last read its ledgers, and the mark they stand at: what each
    /// shard's files are masked under, as today's cut masks its upload.
    erased: Mutex<(Arc<LineageErasures>, Option<LedgerMark>)>,
    /// The earliest mark files written since the database last took it were masked under: the erases newer than it are
    /// run for the next root ([`rtdb_writer::erasure::ErasureWork::cover_unrooted`]).
    unrooted: Mutex<Option<LedgerMark>>,
    /// The fork family whose committed mask every flush is fenced against (SHARD-v2 R52, R53); a flush with no family fences
    /// nothing and masks under the erasures as last read.
    family: Mutex<Arc<FamilyClosure>>,
}

/// The publications of one flush, one keyring per table, kept so that each records its object names before the root
/// that reaches them is written.
struct ShardCutStores {
    publications: Publications,
    opened: Mutex<Vec<Arc<PublicationKeys>>>,
}

impl PublicationStores for ShardCutStores {
    fn publication(&self, _table: &TableRef) -> Arc<UnitStore> {
        let publication = self.publications.publication();
        self.opened.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(publication.keys);
        publication.store
    }
}

/// A shard's live rows written out: the `Publish` record of each table's file, and the keyrings they are sealed under.
struct Written {
    records: Vec<PublishRecord>,
    keys: Vec<Arc<PublicationKeys>>,
    /// The newest transaction the files hold.
    hi: Option<Version>,
}

impl CatalogFlush {
    /// The flush of `database`, whose home is `home`, sealing each publication under a keyring of `publications`, the
    /// flush and the files charging `memory`; home's next root links its chain from `chain`.
    pub(crate) fn new(
        database: uuid::Uuid, home: Arc<Home>, publications: Publications, memory: Arc<MemoryBudget>,
        chain: Option<([u8; 32], logkeeper_contract::Lsn)>,
    ) -> Self {
        Self {
            database, home: Some(home), publications, memory, roots: Mutex::new(BTreeMap::new()), chain: Mutex::new(chain),
            erased: Mutex::new((LineageErasures::none(), None)), unrooted: Mutex::new(None), family: Mutex::new(FamilyClosure::alone()),
        }
    }

    /// The flush of a shard of `database` whose writer is seated on a node other than home's: it flushes shards, never
    /// home (SHARD-v2 R4), sealing each publication under a keyring of `publications`.
    pub(crate) fn seated(database: uuid::Uuid, publications: Publications, memory: Arc<MemoryBudget>) -> Self {
        Self {
            database, home: None, publications, memory, roots: Mutex::new(BTreeMap::new()), chain: Mutex::new(None),
            erased: Mutex::new((LineageErasures::none(), None)), unrooted: Mutex::new(None), family: Mutex::new(FamilyClosure::alone()),
        }
    }

    /// The store this flush's publications lie in, which reads home's files back (SHARD-v2 §5.1 X12): the first split's
    /// registration scan reads them through it.
    pub(crate) fn units(&self) -> &UnitStore { self.publications.units() }

    /// Fences every later flush against the committed mask of `family` (SHARD-v2 R52, R53), read afresh as each flush freezes
    /// its rows, so no version an erase by unit acknowledged anywhere in the family reaches a file whether or not this owner
    /// folded it and whether or not any member resolved it.
    pub(crate) fn fence_family(&self, family: Arc<FamilyClosure>) {
        *self.family.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = family;
    }

    /// What the flush of `head` masks under (SHARD-v2 R52, R53): the erasures as the database last read them, joined with the
    /// committed family mask read afresh now, and the mark the files are then held unrooted at. Taken as the new reading, so
    /// the sketch drops of the same root read the same mask.
    pub(crate) async fn fenced(&self, head: &HeadState) -> Result<(Arc<LineageErasures>, Option<LedgerMark>)> {
        let family = Arc::clone(&self.family.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        let ancestors = head.meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let fence = family.fence(ancestors).await?;
        let mut held = self.erased.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let fenced = (fence.for_flush(&held.0), fence.flush_mark(held.1.take()));
        *held = fenced.clone();
        Ok(fenced)
    }

    /// Masks every later flush's files under `erased`, the lineage chain's erasures read at `mark` (SHARD-v1 §8, as
    /// today's flush cut masks its upload).
    pub(crate) fn erasures(&self, erased: Arc<LineageErasures>, mark: Option<LedgerMark>) {
        *self.erased.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = (erased, mark);
    }

    /// The lineage chain's erasures as the database last read its ledgers.
    fn erased(&self) -> Arc<LineageErasures> {
        Arc::clone(&self.erased.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0)
    }

    /// Whether `catalog` must drop sketches before a root names it: the tables the lineage chain's erasures, as the
    /// database last read them, name past their last drop, or whose sketch page it cannot read.
    pub(crate) fn drops_sketches(&self, catalog: &BoundedCatalog) -> bool { !catalog.sketch_drops(&self.erased()).is_empty() }

    /// Takes the earliest mark the files written since the last take were masked under.
    pub(crate) fn take_unrooted(&self) -> Option<LedgerMark> {
        self.unrooted.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }

    /// Records `image` as the image of `root`, `shard`'s newest root: the base of its next root's page delta.
    pub(crate) fn rooted(&self, shard: ShardId, root: ObjectRef, image: Arc<BoundedCatalog>) {
        self.lock().insert(shard, (root, image));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<ShardId, (ObjectRef, Arc<BoundedCatalog>)>> {
        self.roots.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The base `shard`'s next root writes its delta against: its newest root image, or the empty image of `catalog`'s
    /// own catalog id, from which every page is fresh.
    fn since(&self, shard: ShardId, catalog: &BoundedCatalog) -> Arc<BoundedCatalog> {
        self.lock().get(&shard).map(|(_, since)| since).filter(|since| since.database_id() == catalog.database_id()).cloned()
            .unwrap_or_else(|| Arc::new(catalog.empty_fork_image()))
    }

    /// The root `shard`'s next root supersedes: the one whose image [`Self::since`] answers, `None` before its first.
    fn previous(&self, shard: ShardId, catalog: &BoundedCatalog) -> Option<ObjectRef> {
        self.lock().get(&shard).filter(|(_, since)| since.database_id() == catalog.database_id()).map(|(root, _)| *root)
    }

    /// Writes `head`'s live rows, every transaction it holds, into one level-0 file per table under the catalog
    /// `catalog` names them in, masked under the lineage chain's erasures as the database last read them, and returns
    /// their `Publish` records. Nothing is folded yet.
    async fn write(&self, head: &HeadState, catalog: &BoundedCatalog) -> Result<Written> {
        let live = head.live();
        let Some(hi) = live.latest_completed_tx().filter(|_| !live.last_writes().is_empty() || !live.batch_times().is_empty()) else {
            return Ok(Written { records: Vec::new(), keys: Vec::new(), hi: None });
        };
        let through = Version(u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::from_code(rtdb_writer::errors::FLUSH, "A live batch precedes the log"))?);
        // The flush fence (SHARD-v2 R52, R53): the committed family mask, read afresh as the rows freeze.
        let (erased, mark) = self.fenced(head).await?;
        // No version an entry read before the flush erases reaches its files; the mark is held until a root covers them.
        // The raw family mask names its issuers' own coordinates: it is bound to this head's history, as the single-log cut
        // binds its own, before the irreversible owner freeze (SHARD-v2 R70, V11), so an exact mark names only a source in
        // the common prefix and a diverged whole-row tie is ordered before the receiving reflection.
        let erased = head.meta.source_erasures(&erased);
        let frozen = live.freeze(hi)?.masking_erased(&erased, &self.memory)?;
        if let Some(mark) = mark {
            let mut unrooted = self.unrooted.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *unrooted = Some(unrooted.take().map_or_else(|| mark.clone(), |held| held.earliest(&mark)));
        }
        let stores = ShardCutStores { publications: self.publications.clone(), opened: Mutex::default() };
        let records = flush_cut(&frozen, through, catalog, &stores, &self.memory, head.snapshot().stats_seed()).await?;
        let keys = stores.opened.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(Written { records, keys, hi: Some(through) })
    }

    /// `head` with `records` folded at the versions `at` gives each: the catalog holds the files, and the live index
    /// drops the rows they hold once the last of them folds.
    async fn fold(head: HeadState, records: &[PublishRecord], at: impl Fn(usize) -> Version) -> Result<HeadState> {
        let mut head = head;
        for (index, record) in records.iter().enumerate() {
            let event = CatalogEvent::Publish(record.clone());
            head = head.make_event_resident(&event).await?;
            head = head.step(at(index), &event)?;
        }
        Ok(head)
    }

    /// Flushes `writer`, a shard other than home: its root, written under its catalog id with its places and frontier,
    /// is not appended anywhere; home's next root lists it.
    pub(crate) async fn flush_shard(&self, writer: &mut ShardWriter, first_open: Option<Version>) -> Result<ShardRoot> {
        let shard = writer.shard();
        let (last_frame, through) = writer.last_frame().unwrap_or((Version(0), logkeeper_contract::Lsn(0)));
        let through = Lsn(through.0);
        let frontier = clamp_root_frontier(last_frame.max(writer.applied_through()), first_open);
        check_root_frontier(frontier, first_open)?;
        let places: Vec<PlaceRange> = writer.places().iter().map(crate::multi::topology::place_range).collect();
        if places.is_empty() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A shard that owns no place has no root to publish"));
        }
        let head = writer.head().clone();
        // Derived from the database's id, so a shard's next flush, over a catalog already under its id, keeps it.
        let id = catalog_id(self.database, shard);
        let catalog = if head.catalog().database_id() == id { head.catalog().as_ref().clone() } else { head.catalog().with_catalog_id(id) };
        let catalog = catalog.with_places(Some(places.clone()))?;
        let head = head.with_catalog(Arc::new(catalog));
        let written = self.write(&head, &head.with_staged_allocations()?).await?;
        for keys in &written.keys {
            keys.publish().await?;
        }
        // A shard appends no `Publish`: its records fold just above the cut they planned at, `hi`, where home's fold at
        // their own later versions. A catalog folds a publication only above its base (engine audit A39), and the base
        // of a cut through `hi` is `hi`.
        let hi = written.hi;
        let folded_at = hi.map_or(Version(0), |hi| Version(hi.0.saturating_add(1)));
        let head = Self::fold(head, &written.records, |_| folded_at).await?;
        // No sketch page the root names was taken from an erased value, and every page it names is one it encoded.
        let drops = head.catalog().sketch_drops(&self.erased());
        let head = if drops.is_empty() { head } else {
            let event = CatalogEvent::DropSketches(drops);
            let head = head.make_event_resident(&event).await?;
            head.step(folded_at.max(writer.applied_through()), &event)?
        };
        let catalog = crate::PlacedHead::checkpoint_catalog(head.catalog(), head.meta.as_ref())?.with_frontier(frontier, through);
        // As home's flush: a root whose image leaves a table's last write unflushed, or flushed past the root's frontier,
        // is not published, since the union of exact reads across shard roots assumes every root's image complete.
        if !catalog.image_complete(frontier) {
            return Err(Anomaly::from_code(crate::errors::SHARD_IMAGE_INCOMPLETE, "The shard's image is incomplete at its root's frontier"));
        }
        let since = self.since(shard, &catalog);
        let publication = self.publications.publication();
        let (root, image) = write_root(&catalog, &since, through, &publication.store).await?;
        publication.keys.publish().await?;
        let image = Arc::new(image);
        writer.rebase(head.with_catalog(Arc::clone(&image)))?;
        self.rooted(shard, root, image);
        Ok(ShardRoot { shard, places, root, frontier, through })
    }

    /// Flushes home and publishes the root of roots on home's stream: its `Publish` records, a `Beacon` and the
    /// `RootPublish`, in one group with the log to itself, folded at their own versions as a replay folds them. The
    /// root lists every other shard's newest root its catalog holds. Its returned entry names home.
    async fn flush_home(&self, writer: &mut ShardWriter) -> Result<ShardRoot> {
        let home_handle = Arc::clone(self.home.as_ref()
            .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only home's own process flushes home"))?);
        writer.fold_witnessed()?;
        let head = writer.head().clone();
        let written = self.write(&head, &head.with_staged_allocations()?).await?;
        for keys in &written.keys {
            keys.publish().await?;
        }
        let since = self.since(ShardId::HOME, head.catalog());
        let previous = self.previous(ShardId::HOME, head.catalog());
        let database = self.database;
        let epoch = home_handle.home_epoch().0;
        let publication = self.publications.publication();
        // Home's sketch drop is a record of its stream, after its `Publish` records, as today's root appends it. It is
        // read off the head with the publications folded, as the root will name it: a publication registers its table
        // and folds the statistics of the rows it moved, whose sketches may hold a value an inherited erase names.
        // Folded just above the cut's base, as the group's slots will be (a catalog folds a publication only above it).
        let above = written.hi.map_or(Version(0), |hi| Version(hi.0.saturating_add(1)));
        let drops = Self::fold(head.clone(), &written.records, |_| above).await?.catalog().sketch_drops(&self.erased());
        let dropping = usize::from(!drops.is_empty());
        let count = written.records.len() + dropping + 2;
        let records = written.records.clone();
        // The floor in force on home's own database as the root is published; each shard's own database records its own.
        let history_floor = home_handle.restorable_version().await?;
        let chain = (*self.chain.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FLUSH_CHAIN, "The log was trimmed with no published root"))?;
        // Home seals the chain into the `RootPublish` once the records before it are durable (`append_exclusive`).
        let home = Arc::clone(&home_handle);
        let inventory = CollectionRecords::new(self.units());
        let mut live: Vec<_> = inventory.read_root_register(database).await?
            .iter().flat_map(|register| register.root_published()).collect();
        let prior = live.clone();
        let snapshot_through = writer.last_frame().map_or(logkeeper_contract::Lsn(0), |(_, through)| through);
        let (bound, (published, root, frontier), sealed) = home_handle.append_exclusive(count, Some(chain), |slots: Vec<(Version, logkeeper_contract::Lsn)>| async move {
            // The root names the state a replay holds after the record before its `RootPublish`, which folded the
            // witnesses of every frame of the log, the group's first frame carrying those no frame carried yet.
            let head = Self::fold_witnessed(&home, head)?;
            let placement = home.placement();
            let head = if placement.is_absent() {
                head
            } else {
                let folded = head.meta.shard_placement().clone().with_home_controls(&placement);
                let meta = head.meta.with_shard_placement(folded);
                head.with_meta(Arc::new(meta))
            };
            let folded = Self::fold(head, &records, |index| slots[index].0).await?;
            let folded = if drops.is_empty() { folded } else {
                let event = CatalogEvent::DropSketches(drops.clone());
                let folded = folded.make_event_resident(&event).await?;
                folded.step(slots[records.len()].0, &event)?
            };
            let (beacon, beacon_at) = slots[records.len() + dropping];
            let first_open = home.root_open_fold(ShardId::HOME, Some(snapshot_through)).await?;
            let frontier = clamp_root_frontier(beacon, first_open);
            check_root_frontier(frontier, first_open)?;
            let through = Lsn(beacon_at.0);
            let meta = Arc::clone(&folded.meta);
            // As a shard's flush: the root of roots lists home among the roots the union of exact reads across shards
            // takes complete against their frontiers, so home's image is judged against its clamped frontier before the
            // root is written. The group's versions are holes, and nothing of it is appended, if it is not.
            let catalog = crate::PlacedHead::checkpoint_catalog(folded.catalog(), meta.as_ref())?;
            let catalog = if frontier < beacon { catalog.with_frontier(frontier, through) } else { catalog };
            if !catalog.image_complete(frontier) {
                return Err(Anomaly::from_code(crate::errors::SHARD_IMAGE_INCOMPLETE, "Home's image is incomplete at its root's frontier"));
            }
            let (root, image) = write_root(&catalog, &since, through, &publication.store).await?;
            publication.keys.publish().await?;
            // What this root retires and adds, the superseded root of roots and every shard root it no longer lists included,
            // is recorded create-only before the `RootPublish` that names it, as a database of one shard records its own, so
            // collection reclaims a shard's superseded pages and the compacted files of its catalog (SHARD-v2 §2, K11).
            let changes = root_changes(&since, &image, previous, &root, image.names(), &publication.store).await?;
            let mut added = changes.added;
            added.insert(durable_roots::root_key(database, logkeeper_contract::Lsn(through.0 + 1))?);
            let retirement = Retirement::from_keys(through.0, root.digest, changes.retired, added)?;
            let inventory = CollectionRecords::new(&publication.store);
            inventory.write_retirement(database, &retirement).await?;
            inventory.write_root_register(database, epoch, prior, Some((through.0, root.digest))).await?;
            let root_publish = RootPublish {
                frontier, through, root: root.digest, codec: CATALOG_CODEC, chain: [0; 32], fold: image.fold_digest(through)?,
                t_through: meta.head().system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: history_floor.0,
            };
            // The head goes on from the published image, with the root's own publication folded, as a replay of the
            // `RootPublish` leaves it.
            let mut image = image;
            image.release_stored_bodies();
            let image = Arc::new(image);
            let floor = FoldImage { readable_from: folded.catalog().fold().readable_from, ..image.fold().clone() };
            let catalog = image.with_fold(floor).with_published(root_publish.t_through, meta.readable_window(), folded.meta.oldest_pin());
            let published = folded.with_catalog(Arc::new(catalog));
            // Each record is a catalog section of its own frame (Pass B); the `Beacon` is an empty entry.
            use rtdb_fold_persisted::sections::{CatalogPublish, RootPublish as RootPublishSection, SketchesDropped};
            let mut appended = records.into_iter().map(|record| rtdb_history::Entry::single(&CatalogPublish(record)))
                .collect::<Result<Vec<_>>>()?;
            if !drops.is_empty() {
                appended.push(rtdb_history::Entry::single(&SketchesDropped { tables: drops })?);
            }
            appended.push(rtdb_history::Entry::default());
            appended.push(rtdb_history::Entry::single(&RootPublishSection(root_publish))?);
            Ok((appended, (published, (root, image), frontier)))
        }).await?;
        let (root, image) = root;
        let identity = (bound.lsn.0 - 1, root.digest);
        let sealed = sealed.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FLUSH_CHAIN, "Home's root group sealed no chain"))?;
        *self.chain.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some((sealed, bound.lsn));
        // Noted first: the rebase publishes the head its fresh reads see, which the `RootPublish` moved.
        writer.note_frame(bound.through, bound.lsn);
        writer.rebase(published)?;
        self.rooted(ShardId::HOME, root, image);
        live.push(identity);
        inventory.write_root_register(database, epoch, live, None).await?;
        Ok(ShardRoot { shard: ShardId::HOME, places: vec![PlaceRange::Home], root, frontier, through: Lsn(bound.lsn.0 - 1) })
    }

    /// `head` with the keeper witnesses of home's whole log folded: every frame's already appended and those the group's
    /// first frame will carry, which the caller holds the log to itself for. A replay of home's log folds the same.
    fn fold_witnessed(home: &Home, head: HeadState) -> Result<HeadState> {
        let lo = home.carried_witness().max(home.pending_witness());
        match lo {
            Some(lo) if head.meta.witnessed_lo().is_none_or(|folded| folded < lo) => {
                let meta = head.meta.witnessed(lo);
                Ok(head.with_meta(Arc::new(meta)))
            }
            _ => Ok(head),
        }
    }

    /// Publishes home's root, the root of roots, listing `roots`, every other shard's newest root (SHARD-v1 §8): home's
    /// writer's catalog takes the list, and home flushes and publishes on its own stream.
    pub async fn publish_roots(&self, home_writer: &mut ShardWriter, roots: Vec<ShardRoot>) -> Result<ShardRoot> {
        if home_writer.shard() != ShardId::HOME {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's catalog holds the root of roots"));
        }
        let catalog = home_writer.head().catalog().with_shard_roots(roots)?;
        home_writer.rebase_catalog(catalog)?;
        self.flush_home(home_writer).await
    }
}

#[async_trait::async_trait]
impl ShardFlush for CatalogFlush {
    /// Flushes `writer` through every transaction it holds, so its root's frontier is the newest version it applied;
    /// a caller that needs a frontier at or above some version checks the root it gets. Home's flush publishes the root
    /// of roots as its catalog lists it.
    async fn flush(&self, writer: &mut ShardWriter, _through: Version) -> Result<ShardRoot> {
        if writer.shard() == ShardId::HOME {
            return self.flush_home(writer).await;
        }
        let first_open = if let Some(home) = &self.home {
            let through = writer.last_frame().map_or(logkeeper_contract::Lsn(0), |(_, through)| through);
            home.root_open_fold(writer.shard(), Some(through)).await?
        } else {
            // The transient D′ seat has already replayed only the chosen cut.
            None
        };
        self.flush_shard(writer, first_open).await
    }
}
