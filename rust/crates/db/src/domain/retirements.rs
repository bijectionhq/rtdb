//! Retirement records (IDEAL §5 GC step 1): what a root retires relative to the root it supersedes, written by the
//! writer that cuts it before the `RootPublish` that names it, under `collection/retired/<db>/<at>-<root>`.
//!
//! - `retired` lists the catalog pages, published objects and unit keys the predecessor reaches and the root does not.
//!   No later root of the same database reaches one again: page names only grow, a published name is never admitted
//!   twice, and a restore hides history rather than reinstating files.
//! - `added` lists the pages, published objects and root object the root reaches and its predecessor does not, whose
//!   upload tags collection removes once the root is registered as published, since reachability governs them from then
//!   on. A root whose `RootPublish` never landed leaves its uploads tagged, for its writer epoch's end to settle.
//! - A record is written only from the writer's committed catalog, so it is true whether or not its `RootPublish` lands.
//! - Disposal writes one more at position `u64::MAX`, retiring everything the ended database's roots reached.
//! - Collection deletes a record once every object it retires is gone; until then a retry re-deletes, which a missing
//!   object makes a no-op.

use rtdb_storage::ObjectRead;
use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_storage::{Error as StorageError, sealing::Passthrough};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const RETIRED: &str = "collection/retired";

/// The record format; a node refuses a record of another (L8).
pub(crate) const FORMAT: u8 = 1;

/// The position of the record disposal writes: past every root the database could have cut.
pub(crate) const DISPOSED_AT: u64 = u64::MAX;

/// One root's retirements.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Retirement {
    format: u8,
    /// The position the retiring root publishes: no root of the database at or past it reaches anything in `retired`.
    pub(crate) at: u64,
    /// The retiring root's top digest; zero in the record disposal writes.
    pub(crate) root: [u8; 32],
    pub(crate) retired: BTreeSet<String>,
    pub(crate) added: BTreeSet<String>,
}

impl Retirement {
    pub(crate) fn new(at: u64, root: [u8; 32], retired: BTreeSet<ObjectKey>, added: BTreeSet<ObjectKey>) -> Self {
        let names = |keys: BTreeSet<ObjectKey>| keys.into_iter().map(|key| key.as_str().to_owned()).collect();
        Self { format: FORMAT, at, root, retired: names(retired), added: names(added) }
    }

    pub(crate) fn is_empty(&self) -> bool { self.retired.is_empty() && self.added.is_empty() }

    pub(crate) fn retired(&self) -> Result<Vec<ObjectKey>> {
        self.retired.iter().map(|name| Ok(ObjectKey::new(name.clone())?)).collect()
    }

    pub(crate) fn added(&self) -> Result<Vec<ObjectKey>> {
        self.added.iter().map(|name| Ok(ObjectKey::new(name.clone())?)).collect()
    }
}

fn prefix(db: Uuid) -> String {
    format!("{RETIRED}/{}", db.simple())
}

/// The prefix of `db`'s records, which its disposal sweeps once its records are settled.
pub(crate) fn records_prefix(db: Uuid) -> String { prefix(db) }

fn record_object(db: Uuid, at: u64, root: [u8; 32]) -> Result<Passthrough> {
    let root: String = root[..8].iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(Passthrough::collection(&format!("retired/{}/{at:020}-{root}", db.simple()))?)
}

pub(crate) fn malformed() -> Anomaly { Anomaly::fault("rtdb/retirement-record", "A retirement record is malformed") }

/// Writes `retirement` as a record of `db`, unless it retires and adds nothing. A record already there, from a retry
/// or an earlier disposal pass, is kept.
pub(crate) async fn record(store: &dyn ObjectStore, db: Uuid, retirement: &Retirement) -> Result<()> {
    if retirement.is_empty() { return Ok(()); }
    let bytes = serde_json::to_vec(retirement).map_err(|_| malformed())?;
    match record_object(db, retirement.at, retirement.root)?.write(store, Bytes::from(bytes)).await {
        Ok(_) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// `db`'s records, oldest root first.
pub(crate) async fn pending(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<(ObjectKey, Retirement)>> {
    let mut keys: Vec<ObjectKey> = store.list(Some(&ObjectKey::new(prefix(db))?)).await?.into_iter().map(|object| object.key).collect();
    keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let mut records = Vec::with_capacity(keys.len());
    for key in keys {
        let bytes = match store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let retirement: Retirement = serde_json::from_slice(&bytes).map_err(|_| malformed())?;
        if retirement.format != FORMAT {
            return Err(Anomaly::unsupported("rtdb/retirement-format",
                format!("Retirement record format {} is not known to this node", retirement.format)));
        }
        records.push((key, retirement));
    }
    Ok(records)
}
