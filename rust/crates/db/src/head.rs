//! How the holder builds and steps its `HeadState` from the bounded catalog (bounded-holder-cutover §2.3, §2.9).
//! Passive: plain functions over values, called by replay on both the writer and its followers.

use std::sync::Arc;

use rtdb_format::journal::Record;
use rtdb_index::{
    LiveIndex, Snapshot, TrieCatalog,
    catalog::{BoundedCatalog, CatalogEvent, Decision, page_key, pages::TOP_PAGE_SEQ},
    fold_meta::FoldMeta,
    head::HeadState,
};
use rtdb_storage::ObjectStore;
use rtdb_trie::{FileClass, FileMeta, TrieConfig};
use rtdb_types::{
    Anomaly, Result, Timestamp, TransactionKey, TxId,
    kernel::{Announce, Incarnation, ObjectName, ObjectRef, Pos, Publication},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::replay::Catalogs;

/// The incarnation a database's catalog pages are named under.
pub(crate) fn incarnation(database: Uuid) -> Incarnation {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.catalog-incarnation.v1");
    hash.update(database.as_bytes());
    Incarnation(hash.finalize().into())
}

/// The head of a database no flush has announced yet.
pub(crate) fn empty(database: Uuid, catalogs: &Catalogs) -> HeadState {
    let catalog = BoundedCatalog::empty(incarnation(database), Default::default(), &catalogs.store, Arc::clone(&catalogs.cache));
    over(catalog, Arc::new(FoldMeta::new(*database.as_bytes())), LiveIndex::new(None, TrieConfig::default()))
}

/// The head opened from an installed root: an empty live index above the root's `through`.
pub(crate) fn open(database: Uuid, catalog: BoundedCatalog, announce: &Announce) -> Result<HeadState> {
    let meta = catalog.fold_meta()?.unwrap_or_else(|| FoldMeta::new(*database.as_bytes()));
    let flushed = TransactionKey { tx_id: tx_id(announce.through)?, system_time: announce.t_through };
    Ok(over(catalog, Arc::new(meta), LiveIndex::new(Some(flushed), TrieConfig::default())))
}

fn over(catalog: BoundedCatalog, meta: Arc<FoldMeta>, live: LiveIndex) -> HeadState {
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::clone(catalog.table_catalog()), Arc::new(live));
    HeadState { snapshot, catalog: Arc::new(catalog), meta }
}

pub(crate) fn live(head: &HeadState) -> &LiveIndex {
    head.snapshot.live()
}

/// The root an `Announce` names: the top page written when the catalog last folded an event, at `catalog_at`.
pub(crate) fn root(database: Uuid, catalog_at: Pos, announce: &Announce) -> ObjectRef {
    ObjectRef { name: ObjectName { incarnation: incarnation(database), seq: TOP_PAGE_SEQ | catalog_at.0 }, digest: announce.root }
}

/// `decide` and `step` refuse a table whose leaves are not resident, so a catalog record waits for them here first.
pub(crate) async fn make_resident(head: &HeadState, record: &Record) -> Result<()> {
    match record {
        Record::Publish(publication) => {
            head.catalog.tries(&publication.table).await?;
        }
        Record::Removed { .. } => {
            for table in head.catalog.tables() {
                head.catalog.tries(table).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Folds one catalog event; a flush `Publish` also absorbs the live index through its tail (§2.3 step 5).
pub(crate) fn step(head: &HeadState, at: Pos, event: &CatalogEvent) -> Result<HeadState> {
    if let CatalogEvent::Publish(publication, _) = event {
        let decision = head.catalog.decide(at, publication);
        if decision != Decision::Applied {
            return Err(invalid(&format!("The publication was refused: {decision:?}")));
        }
    }
    let catalog = head.catalog.step(at, event)
        .map_err(|refusal| invalid(&format!("The catalog refused an event: {:?}", refusal.0)))?;
    let live = match event {
        CatalogEvent::Publish(Publication { inputs, tail: Some((_, hi)), .. }, _) if inputs.is_empty() => {
            let live = live(head);
            let system_time = live.batch_times().get(&hi.0).copied()
                .or_else(|| live.latest_completed_tx().map(|key| key.system_time))
                .unwrap_or(Timestamp(0));
            live.absorb(TransactionKey { tx_id: tx_id(*hi)?, system_time })?
        }
        _ => live(head).clone(),
    };
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::clone(catalog.table_catalog()), Arc::new(live));
    Ok(HeadState { snapshot, catalog: Arc::new(catalog), meta: Arc::clone(&head.meta) })
}

/// The `FileMeta` the catalog folds for a journalled `Publish`.
/// The journal record carries only kernel outputs, so the descriptors are known only for a flush, whose outputs are whole-key L0 files.
pub(crate) fn publish_event(publication: &Publication) -> Result<CatalogEvent> {
    if !publication.inputs.is_empty() || publication.tail.is_none() {
        return Err(Anomaly::unsupported("rtdb/publication-descriptors",
            "A compaction publication needs file descriptors the journal record does not carry"));
    }
    let files = publication.outputs.iter()
        .map(|object| FileMeta { object: *object, level: 0, part: Vec::new(), class: FileClass::L0 })
        .collect();
    Ok(CatalogEvent::Publish(publication.clone(), files))
}

/// Writes catalog pages under their names before any `Announce` names their root.
pub(crate) async fn put_pages(store: &Arc<dyn ObjectStore>, pages: &[(ObjectName, bytes::Bytes)]) -> Result<()> {
    for (name, bytes) in pages {
        store.put(&page_key(name)?, bytes.clone()).await?;
    }
    Ok(())
}

fn tx_id(position: Pos) -> Result<TxId> {
    i64::try_from(position.0).map(TxId).map_err(|_| invalid("A batch position exceeds the transaction id range"))
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/head-fold", message)
}
