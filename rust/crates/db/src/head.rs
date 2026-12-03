//! The holder's glue around `HeadState` (bounded-holder-cutover §2.3, §2.9): how a database names its catalog, opens a head from an announced root, and folds a journal catalog record.

use std::sync::Arc;

use rtdb_format::journal::Record;
use rtdb_index::{LiveIndex, catalog::{BoundedCatalog, CatalogEvent, root_name}, fold_meta::FoldMeta, head::{Cut, HeadState}};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, TransactionKey, TxId,
    kernel::{Announce, Cut as KernelCut, Incarnation, Lineage, ObjectRef, Pos},
    rtdb_v1::Basis,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::replay::{Catalogs, ForkPin};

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
    pub const FORMAT_UNSUPPORTED: &'static str = rtdb_format::FORMAT_UNSUPPORTED;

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

    pub(crate) fn anomaly(self, detail: impl std::fmt::Display) -> Anomaly {
        match self {
            Self::Refused => Anomaly::fault(Self::REFUSED, format!("The announced root cannot be installed: {detail}")),
            Self::FormatUnsupported { floor } => Anomaly::unsupported(Self::FORMAT_UNSUPPORTED,
                format!("The root needs page codec {detail}, above this node's {}", floor.v)),
        }
    }
}

/// The highest format this node reads: the writer format a journal's `FormatFloor` names, and the page codec an
/// `Announce` names.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct FormatFloor {
    pub v: u64,
}

impl FormatFloor {
    pub const READ: Self = Self { v: rtdb_format::FORMAT_VERSION as u64 };

    pub(crate) fn admits(self, version: u64) -> bool { version <= self.v }

    /// Refuses a journal or root floor above `FORMAT_VERSION`; a floor past `u32` is above every build.
    pub(crate) fn require(version: u64) -> Result<()> {
        rtdb_format::require_format(u32::try_from(version).unwrap_or(u32::MAX))
    }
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
    FormatFloor::require(head.meta.format_floor().into())?;
    if head.catalog.top_digest() != announce.root || head.catalog.fold_digest() != announce.fold {
        return Err(refused(&"the installed catalog does not match its announcement"));
    }
    Ok(head)
}

/// A fork child's head: `parent`'s root at `pin.at`, read in place, checked against the pinned digest, and
/// re-incarnated so the child's cuts name new pages under its own incarnation while unchanged pages keep the parent's.
/// The child's fold metadata starts fresh at the pinned position, with the parent cut as its lineage.
pub(crate) async fn open_fork(database: Uuid, parent: Uuid, pin: ForkPin, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &dyn std::fmt::Display| InstallRefusal::Refused.anomaly(detail);
    let name = root_name(incarnation(parent), Pos(pin.at));
    let catalog = BoundedCatalog::install(ObjectRef { name, digest: pin.root }, &catalogs.store, Arc::clone(&catalogs.cache)).await
        .map_err(|error| match error.category {
            AnomalyCategory::Unavailable | AnomalyCategory::Busy => error,
            _ => refused(&error),
        })?;
    if catalog.top_digest() != pin.root {
        return Err(refused(&"the parent's root does not match the digest the fork pinned"));
    }
    let parent_meta = catalog.fold_meta()?.ok_or_else(|| refused(&"the parent's root records no fold metadata"))?;
    let catalog = catalog.reincarnate(incarnation(database));
    let tx_id = i64::try_from(pin.at).map(TxId).map_err(|_| refused(&"the fork position exceeds the transaction id range"))?;
    let system_time = parent_meta.head().system_time;
    let lineage = Lineage { predecessor: KernelCut { incarnation: incarnation(parent), through: Pos(pin.at) }, evidence: pin.root };
    let meta = FoldMeta::new(*database.as_bytes()).with_lineage(lineage).with_ancestors(*parent.as_bytes(), pin.at, &parent_meta)
        .with_limits(catalogs.fold_meta_limits)
        .advance(Cut { basis: Basis::new(*database.as_bytes(), pin.at), system_time })?;
    HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(TransactionKey { tx_id, system_time }), TrieConfig::default()))
}

/// The root an `Announce` names: the top page named for its cut `through`.
pub(crate) fn root(database: Uuid, announce: &Announce) -> ObjectRef {
    ObjectRef { name: root_name(incarnation(database), announce.through), digest: announce.root }
}

/// The catalog event a journal record folds, if any.
pub(crate) fn catalog_event(record: &Record) -> Option<CatalogEvent> {
    match record {
        Record::Publish(publish) => Some(CatalogEvent::Publish(publish.clone())),
        Record::Removed { names } => Some(CatalogEvent::Removed(names.clone())),
        _ => None,
    }
}

