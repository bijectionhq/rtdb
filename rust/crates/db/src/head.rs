//! The holder's glue around `HeadState` (bounded-holder-cutover §2.3, §2.9): how a database names its catalog, opens a head from an announced root, and folds a journal catalog record.

use std::sync::Arc;

use rtdb_format::journal::Record;
use rtdb_index::{LiveIndex, catalog::{CatalogEvent, pages::TOP_PAGE_SEQ}, fold_meta::FoldMeta, head::HeadState};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, TransactionKey, TxId,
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
    HeadState::empty(incarnation(database), FoldMeta::new(*database.as_bytes()).with_limits(catalogs.fold_meta_limits), &catalogs.store,
        Arc::clone(&catalogs.cache), TrieConfig::default())
}

/// Why an announced root could not be installed, for the caller to act on: a deterministic refusal quarantines the
/// incarnation, an unsupported format redirects it to a node that reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallRefusal {
    Refused,
    FormatUnsupported { floor: FormatFloor },
}

impl InstallRefusal {
    pub const REFUSED: &'static str = "rtdb.fold/install-refused";
    pub const FORMAT_UNSUPPORTED: &'static str = "rtdb.fold/format-unsupported";

    pub fn code(self) -> &'static str {
        match self {
            Self::Refused => Self::REFUSED,
            Self::FormatUnsupported { .. } => Self::FORMAT_UNSUPPORTED,
        }
    }

    /// The refusal `error` carries, if it is one.
    pub fn of(error: &Anomaly) -> Option<Self> {
        match error.code.as_str() {
            Self::REFUSED => Some(Self::Refused),
            Self::FORMAT_UNSUPPORTED => Some(Self::FormatUnsupported { floor: FormatFloor::READ }),
            _ => None,
        }
    }

    fn anomaly(self, detail: impl std::fmt::Display) -> Anomaly {
        match self {
            Self::Refused => Anomaly::fault(Self::REFUSED, format!("The announced root cannot be installed: {detail}")),
            Self::FormatUnsupported { floor } => Anomaly::unsupported(Self::FORMAT_UNSUPPORTED,
                format!("The announced root needs catalog format {detail}, above this node's {}", floor.v)),
        }
    }
}

/// The highest catalog page codec this node reads; an `Announce` naming a higher one is for a newer node.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct FormatFloor {
    pub v: u64,
}

impl FormatFloor {
    pub const READ: Self = Self { v: 1 };

    fn admits(self, codec: u64) -> bool { codec <= self.v }
}

/// The head opened from an announced root: the catalog and fold metadata `HeadState::install` restores, with an empty live index above `through`.
/// Every failure but unavailable storage is an `InstallRefusal`.
pub(crate) async fn open(root: ObjectRef, announce: &Announce, catalogs: &Catalogs) -> Result<HeadState> {
    if !FormatFloor::READ.admits(announce.codec) {
        return Err(InstallRefusal::FormatUnsupported { floor: FormatFloor::READ }.anomaly(announce.codec));
    }
    let refused = |detail: &dyn std::fmt::Display| InstallRefusal::Refused.anomaly(detail);
    let tx_id = i64::try_from(announce.through.0).map(TxId)
        .map_err(|_| refused(&"an announced position exceeds the transaction id range"))?;
    let flushed = TransactionKey { tx_id, system_time: announce.t_through };
    let head = HeadState::install(root, &catalogs.store, Arc::clone(&catalogs.cache),
        LiveIndex::new(Some(flushed), TrieConfig::default())).await
        .map_err(|error| match error.category {
            // Unavailable storage refuses nothing deterministically: the caller retries the install.
            AnomalyCategory::Unavailable | AnomalyCategory::Busy => error,
            _ => refused(&error),
        })?
        .with_limits(catalogs.fold_meta_limits);
    if head.catalog.top_digest() != announce.root || head.catalog.fold_digest() != announce.fold {
        return Err(refused(&"the installed catalog does not match its announcement"));
    }
    Ok(head)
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

