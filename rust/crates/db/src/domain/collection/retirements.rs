//! Retirement records (IDEAL §5 GC step 1): what a root retires relative to the root it supersedes, written by the
//! writer that cuts it before the `RootPublish` that names it, under `collection/retired/<db>/<at>-<root>`.
//!
//! - `retired` lists the catalog pages, published objects and unit keys the predecessor reaches and the root does not.
//!   No later root of the same database reaches one again: page names only grow, a published name is never admitted
//!   twice, and a restore hides history rather than reinstating files.
//! - `added` lists the pages, published objects and root object the root reaches and its predecessor does not, whose
//!   tenure tags collection removes once the root is registered as published, since reachability governs them from then
//!   on. A root whose `RootPublish` never landed leaves its uploads tagged, for its tenure's end to settle.
//! - A record is written only from the writer's committed catalog, so it is true whether or not its `RootPublish` lands.
//! - Disposal writes one more at position `u64::MAX`, retiring everything the ended database's roots reached.
//! - Collection deletes a record once every object it retires is gone; until then a retry re-deletes, which a missing
//!   object makes a no-op.

use std::collections::BTreeSet;

use rtdb_storage::Error as StorageError;
use rtdb_types::kernel::LineageId;
use serde::{Deserialize, Serialize};

use super::*;

const RETIRED: &str = "collection/retired";

/// The record format; a node refuses a record of another (L8).
const FORMAT: u8 = 1;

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

fn record_key(db: Uuid, at: u64, root: [u8; 32]) -> Result<ObjectKey> {
    let root: String = root[..8].iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(ObjectKey::new(format!("{}/{at:020}-{root}", prefix(db)))?)
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/retirement-record", "A retirement record is malformed") }

/// Writes `retirement` as a record of `db`, unless it retires and adds nothing. A record already there, from a retry
/// or an earlier disposal pass, is kept.
pub(crate) async fn record(store: &dyn ObjectStore, db: Uuid, retirement: &Retirement) -> Result<()> {
    if retirement.is_empty() { return Ok(()); }
    let bytes = serde_json::to_vec(retirement).map_err(|_| malformed())?;
    match store.put(&record_key(db, retirement.at, retirement.root)?, Bytes::from(bytes)).await {
        Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// `db`'s records, oldest root first.
pub(crate) async fn pending(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<(ObjectKey, Retirement)>> {
    let mut keys: Vec<ObjectKey> = store.list(Some(&ObjectKey::new(prefix(db))?)).await?.into_iter().map(|object| object.key).collect();
    keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let mut records = Vec::with_capacity(keys.len());
    for key in keys {
        let bytes = match store.get_fresh(&key).await {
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

/// Every database with a record, for the audit.
pub(crate) async fn databases(store: &dyn ObjectStore) -> Result<std::collections::BTreeMap<Uuid, usize>> {
    let mut databases = std::collections::BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(RETIRED)?)).await? {
        let db = object.key.as_str().strip_prefix(RETIRED).and_then(|rest| rest.split('/').nth(1));
        if let Some(db) = db.and_then(|db| Uuid::try_parse(db).ok()) {
            *databases.entry(db).or_insert(0) += 1;
        }
    }
    Ok(databases)
}

const PUNCTURES: &str = "collection/punctures";

/// The prefix of `db`'s records' seals, which its disposal sweeps with its records.
pub(crate) fn seals_prefix(db: Uuid) -> String {
    format!("{PUNCTURES}/{}", db.simple())
}

/// The seals of what `record_key` retires, beside it under `collection/punctures/`.
fn seals_key(record_key: &ObjectKey) -> Result<ObjectKey> {
    let name = record_key.as_str().strip_prefix(RETIRED).ok_or_else(malformed)?;
    Ok(ObjectKey::new(format!("{PUNCTURES}{name}"))?)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seals {
    format: u8,
    /// Each retired object sealed under a keyring: its name, lineage, keyring and object number.
    seals: Vec<(String, [u8; 16], [u8; 16], u16)>,
}

fn decode_seals(bytes: &[u8]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let seals: Seals = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    if seals.format != FORMAT {
        return Err(Anomaly::unsupported("rtdb/retirement-format",
            format!("Retirement seals format {} is not known to this node", seals.format)));
    }
    seals.seals.into_iter().map(|(name, lineage, keyring, object)| {
        Ok((ObjectKey::new(name)?, UnitSeal { lineage: LineageId(lineage), keyring, object }))
    }).collect()
}

/// The seals of the objects the record at `record_key` retires: read back when written already, otherwise what `read`
/// answers, written now. Written before the record's first deletion, so a pass that deleted its objects and failed before
/// puncturing them leaves the next pass what to puncture.
pub(crate) async fn seals(
    store: &dyn ObjectStore, record_key: &ObjectKey, read: impl std::future::Future<Output = Result<Vec<(ObjectKey, UnitSeal)>>>,
) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let key = seals_key(record_key)?;
    match store.get_fresh(&key).await {
        Ok(bytes) => return decode_seals(&bytes),
        Err(StorageError::MissingObject(_)) => {}
        Err(error) => return Err(error.into()),
    }
    let seals = read.await?;
    match store.put(&key, encode_seals(&seals)?).await {
        Ok(()) => Ok(seals),
        // A concurrent pass wrote them first, perhaps after a deletion this pass's read missed: theirs stand.
        Err(StorageError::ConflictingObject(_)) => decode_seals(&store.get_fresh(&key).await?),
        Err(error) => Err(error.into()),
    }
}

/// Removes the seals beside `record_key`, once their punctures are done and before the record goes.
pub(crate) async fn remove_seals(store: &dyn ObjectStore, record_key: &ObjectKey) -> Result<()> {
    super::delete_missing_ok(store, &seals_key(record_key)?).await
}

fn encode_seals(seals: &[(ObjectKey, UnitSeal)]) -> Result<Bytes> {
    let encoded = Seals {
        format: FORMAT,
        seals: seals.iter().map(|(name, seal)| (name.as_str().to_owned(), seal.lineage.0, seal.keyring, seal.object)).collect(),
    };
    Ok(Bytes::from(serde_json::to_vec(&encoded).map_err(|_| malformed())?))
}

/// A pass that deletes objects no retirement record names: orphan collection, or a disposal's sweep.
#[derive(Clone, Copy)]
pub(crate) enum IntentPass {
    Orphan,
    Sweep,
}

impl IntentPass {
    fn name(self) -> &'static str {
        match self {
            Self::Orphan => "orphan",
            Self::Sweep => "sweep",
        }
    }
}

/// Writes, before `pass` deletes anything, the seals of the objects it may delete, under
/// `collection/punctures/<db>/<pass>-<micros>-<pass id>`; `None` when none is sealed under a keyring. The pass punctures
/// what it deleted and then removes the intent; a later pass finishes one a crash left ([`intents`]).
pub(crate) async fn write_intent(
    store: &dyn ObjectStore, db: Uuid, pass: IntentPass, now: Timestamp, seals: &[(ObjectKey, UnitSeal)],
) -> Result<Option<ObjectKey>> {
    if seals.is_empty() { return Ok(None); }
    let key = ObjectKey::new(format!("{}/{}-{:020}-{}", seals_prefix(db), pass.name(), now.0.max(0), Uuid::new_v4().simple()))?;
    store.put(&key, encode_seals(seals)?).await?;
    Ok(Some(key))
}

/// Whether `key` is an intent of a pass of `db` rather than a record's seals.
pub(crate) fn is_intent(db: Uuid, key: &ObjectKey) -> bool {
    let Some(name) = key.as_str().strip_prefix(&seals_prefix(db)).and_then(|rest| rest.strip_prefix('/')) else { return false };
    [IntentPass::Orphan, IntentPass::Sweep].iter().any(|pass| name.starts_with(&format!("{}-", pass.name())))
}

/// `db`'s intents written before `before`, with their seals: those a pass that crashed may have left.
pub(crate) async fn intents(store: &dyn ObjectStore, db: Uuid, before: Timestamp) -> Result<Vec<(ObjectKey, Vec<(ObjectKey, UnitSeal)>)>> {
    let mut intents = Vec::new();
    for object in store.list(Some(&ObjectKey::new(seals_prefix(db))?)).await? {
        if !is_intent(db, &object.key) { continue; }
        let written = object.key.as_str().rsplit('/').next().and_then(|name| name.split('-').nth(1))
            .and_then(|micros| micros.parse::<i64>().ok()).ok_or_else(malformed)?;
        if written > before.0 { continue; }
        let bytes = match store.get_fresh(&object.key).await {
            Ok(bytes) => bytes,
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        intents.push((object.key, decode_seals(&bytes)?));
    }
    Ok(intents)
}
