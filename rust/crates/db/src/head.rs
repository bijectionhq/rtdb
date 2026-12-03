//! The holder's glue around `HeadState` (bounded-holder-cutover §2.3, §2.9): how a database names its catalog, opens a head from an announced root, and folds a journal catalog record.

use std::sync::Arc;

use rtdb_format::journal::Record;
use rtdb_index::{LiveIndex, catalog::{BoundedCatalog, CatalogEvent, pages::TOP_PAGE_SEQ}, fold_meta::FoldMeta, head::HeadState};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, Result, TransactionKey, TxId,
    kernel::{Announce, Incarnation, ObjectName, ObjectRef},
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
    HeadState::empty(incarnation(database), FoldMeta::new(*database.as_bytes()), &catalogs.store,
        Arc::clone(&catalogs.cache), TrieConfig::default())
}

/// The head opened from an installed root: an empty live index above the root's `through`.
pub(crate) fn open(database: Uuid, catalog: BoundedCatalog, announce: &Announce) -> Result<HeadState> {
    let meta = catalog.fold_meta()?.unwrap_or_else(|| FoldMeta::new(*database.as_bytes()));
    let tx_id = i64::try_from(announce.through.0).map(TxId)
        .map_err(|_| Anomaly::fault("rtdb/head-open", "An announced position exceeds the transaction id range"))?;
    let flushed = TransactionKey { tx_id, system_time: announce.t_through };
    HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(flushed), TrieConfig::default()))
}

/// The root an `Announce` names.
/// A cut announces the catalog it folded through its last `Publish`, and that position is the `through` the top page is named at.
pub(crate) fn root(database: Uuid, announce: &Announce) -> ObjectRef {
    ObjectRef { name: ObjectName { incarnation: incarnation(database), seq: TOP_PAGE_SEQ | announce.through.0 }, digest: announce.root }
}

/// The catalog event a journal record folds, if any.
pub(crate) fn catalog_event(record: &Record) -> Option<CatalogEvent> {
    match record {
        Record::Publish(publish) => Some(CatalogEvent::Publish(publish.clone())),
        Record::Removed { names } => Some(CatalogEvent::Removed(names.clone())),
        _ => None,
    }
}

/// Raises the store history floor in the head's fold metadata; the cut is unchanged, so the state rebases onto it.
pub(crate) fn reclaim_store_history(transactions: &mut rtdb_tx::transact::TransactState, keep_from: u64) -> Result<()> {
    let head = transactions.head();
    let next = HeadState { meta: Arc::new(head.meta.reclaim_store_history(keep_from)), ..head.clone() };
    transactions.rebase(next)
}
