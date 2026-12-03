//! The development backend: the whole table in one JSON file, or in memory.
//!
//! Every write computes the next state from the current one, persists it with a write, fsync and
//! rename, and only then installs it. A failed persist installs nothing and drops the cached state, so
//! the next call reloads what is on disk: the outcome of the failed write is unknown, and the table
//! keeps working once the disk does. There is no latch.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, TryLockError};
use std::io::{BufReader, BufWriter, ErrorKind, Write as _};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use crate::{
    Condition, Domain, DueItem, DueKey, Key, Millis, MemberItem, NodeId, Pool, Read, Stored, Table, Transacted, Value, Version,
    Versioned, Write, Written, check_write, outcome_unknown,
};

const FORMAT: u32 = 1;
const STATE: &str = "table.json";
const PENDING: &str = "table.pending";
const LOCK: &str = "table.lock";

type Items = BTreeMap<String, Stored>;

pub struct FileTable {
    inner: Mutex<Inner>,
}

struct Inner {
    /// `None` after a failed persist: reload from the file before the next call.
    items: Option<Items>,
    file: Option<StateFile>,
}

impl FileTable {
    /// A table that lives only as long as this value. For tests and the simulator.
    pub fn in_memory() -> Self {
        Self { inner: Mutex::new(Inner { items: Some(Items::new()), file: None }) }
    }

    /// Opens, or creates, the table in directory `root`, which this process then holds exclusively.
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root).map_err(io)?;
        let file = StateFile::lock(root)?;
        let items = if file.state_path().try_exists().map_err(io)? {
            file.load()?
        } else {
            let items = Items::new();
            file.save(&items)?;
            items
        };
        Ok(Self { inner: Mutex::new(Inner { items: Some(items), file: Some(file) }) })
    }
}

impl Inner {
    fn items(&mut self) -> Result<&Items> {
        if self.items.is_none() {
            let file = self.file.as_ref().ok_or_else(|| Anomaly::fault("rtdb.directory/state", "An in-memory table lost its state"))?;
            self.items = Some(file.load()?);
        }
        Ok(self.items.as_ref().expect("loaded above"))
    }

    fn install(&mut self, next: Items) -> Result<()> {
        if let Some(file) = &self.file {
            if let Err(error) = file.save(&next) {
                self.items = None;
                return Err(outcome_unknown(format!("The table file was not persisted: {error}")));
            }
        }
        self.items = Some(next);
        Ok(())
    }
}

fn holds(condition: Condition, current: Option<&Stored>, value: Option<&Value>) -> bool {
    match condition {
        Condition::Absent => current.is_none(),
        Condition::Version(version) => current.is_some_and(|current| current.version == version),
        Condition::Epoch => match (current, value) {
            (None, _) => true,
            (Some(Stored { value: Value::Route(stored), .. }), Some(Value::Route(next))) => stored.epoch <= next.epoch,
            _ => false,
        },
        Condition::OwedRank(rank) => match current {
            None => true,
            Some(Stored { value: Value::Due(item), .. }) => item.obligation.owed_rank().is_some_and(|stored| stored <= rank),
            Some(_) => false,
        },
        Condition::Always => true,
    }
}

/// Applies one checked write to `items`; returns the written or deleted version.
fn apply(items: &mut Items, encoded: String, write: &Write) -> Version {
    match write {
        Write::Put { value, .. } => {
            let version = items.get(&encoded).map_or(1, |current| current.version + 1);
            items.insert(encoded, Stored { value: value.clone(), version });
            version
        }
        Write::Delete { .. } => items.remove(&encoded).map_or(0, |removed| removed.version),
    }
}

fn parts(write: &Write) -> (Condition, Option<&Value>) {
    match write {
        Write::Put { condition, value, .. } => (*condition, Some(value)),
        Write::Delete { condition, .. } => (*condition, None),
    }
}

impl FileTable {
    fn write(&self, write: Write) -> Result<Written> {
        let (condition, value) = parts(&write);
        check_write(write.key(), condition, value)?;
        let encoded = write.key().encode()?;
        let mut inner = self.inner.lock();
        let items = inner.items()?;
        let current = items.get(&encoded);
        if !holds(condition, current, value) {
            return Ok(Written::Conflict(current.cloned()));
        }
        let mut next = items.clone();
        let version = apply(&mut next, encoded, &write);
        inner.install(next)?;
        Ok(Written::Applied(version))
    }
}

#[async_trait]
impl Table for FileTable {
    async fn get(&self, key: &Key, _read: Read) -> Result<Option<Stored>> {
        let encoded = key.encode()?;
        Ok(self.inner.lock().items()?.get(&encoded).cloned())
    }

    async fn put_if(&self, key: &Key, condition: Condition, value: Value) -> Result<Written> {
        self.write(Write::Put { key: key.clone(), condition, value })
    }

    async fn delete_if(&self, key: &Key, condition: Condition) -> Result<Written> {
        self.write(Write::Delete { key: key.clone(), condition })
    }

    async fn transact(&self, writes: Vec<Write>) -> Result<Transacted> {
        let mut encoded = Vec::with_capacity(writes.len());
        let mut seen = BTreeSet::new();
        for write in &writes {
            let (condition, value) = parts(write);
            check_write(write.key(), condition, value)?;
            let key = write.key().encode()?;
            if !seen.insert(key.clone()) {
                return Err(Anomaly::incorrect("rtdb.directory/transaction", format!("A transaction writes {key} twice")));
            }
            encoded.push(key);
        }
        let mut inner = self.inner.lock();
        let items = inner.items()?;
        for (index, (write, key)) in writes.iter().zip(&encoded).enumerate() {
            let (condition, value) = parts(write);
            let current = items.get(key);
            if !holds(condition, current, value) {
                return Ok(Transacted::Conflict { index, current: current.cloned() });
            }
        }
        let mut next = items.clone();
        for (write, key) in writes.iter().zip(encoded) {
            apply(&mut next, key, write);
        }
        inner.install(next)?;
        Ok(Transacted::Applied)
    }

    async fn query_due(&self, domain: &Domain, bucket: u16, until: Millis, limit: usize) -> Result<Vec<(DueKey, Versioned<DueItem>)>> {
        let mut inner = self.inner.lock();
        let mut due = Vec::new();
        for (encoded, stored) in inner.items()?.range("due#".to_owned()..) {
            if !encoded.starts_with("due#") { break; }
            let (Key::Due(key), Value::Due(item)) = (Key::parse(encoded)?, &stored.value) else { continue };
            if key.domain == *domain && key.bucket == bucket && item.due_at <= until {
                due.push((key, Versioned { value: item.clone(), version: stored.version }));
            }
        }
        due.sort_by_key(|(_, item)| item.value.due_at);
        due.truncate(limit);
        Ok(due)
    }

    async fn query_members(&self, pool: &Pool, _read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>> {
        let prefix = format!("member#{pool}#");
        let mut inner = self.inner.lock();
        let mut members = Vec::new();
        for (encoded, stored) in inner.items()?.range(prefix.clone()..) {
            if !encoded.starts_with(&prefix) { break; }
            let (Key::Member { pool: found, node }, Value::Member(item)) = (Key::parse(encoded)?, &stored.value) else { continue };
            if found == *pool {
                members.push((node, Versioned { value: item.clone(), version: stored.version }));
            }
        }
        Ok(members)
    }

    async fn query_workers(&self, domain: &Domain, _read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>> {
        let prefix = format!("worker#{domain}#");
        let mut inner = self.inner.lock();
        let mut workers = Vec::new();
        for (encoded, stored) in inner.items()?.range(prefix.clone()..) {
            if !encoded.starts_with(&prefix) { break; }
            let (Key::Worker { domain: found, node }, Value::Member(item)) = (Key::parse(encoded)?, &stored.value) else { continue };
            if found == *domain {
                workers.push((node, Versioned { value: item.clone(), version: stored.version }));
            }
        }
        Ok(workers)
    }
}

struct StateFile {
    root: PathBuf,
    _lock: File,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    format: u32,
    items: Items,
}

#[derive(Serialize)]
struct SnapshotRef<'a> {
    format: u32,
    items: &'a Items,
}

impl StateFile {
    fn lock(root: &Path) -> Result<Self> {
        let lock = File::options().read(true).write(true).create(true).truncate(false).open(root.join(LOCK)).map_err(io)?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/locked", "Another process holds this table file"),
            TryLockError::Error(error) => io(error),
        })?;
        Ok(Self { root: root.to_owned(), _lock: lock })
    }

    fn load(&self) -> Result<Items> {
        let source = File::open(self.state_path()).map_err(io)?;
        let snapshot: Snapshot = serde_json::from_reader(BufReader::new(source)).map_err(codec)?;
        if snapshot.format != FORMAT {
            return Err(Anomaly::incorrect("rtdb.directory/state-format", "Unsupported table file format"));
        }
        Ok(snapshot.items)
    }

    fn save(&self, items: &Items) -> Result<()> {
        let next = self.root.join(PENDING);
        match fs::remove_file(&next) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(io(error)),
        }
        let mut file = BufWriter::new(File::create_new(&next).map_err(io)?);
        serde_json::to_writer(&mut file, &SnapshotRef { format: FORMAT, items }).map_err(codec)?;
        file.flush().map_err(io)?;
        file.get_ref().sync_all().map_err(io)?;
        drop(file);
        fs::rename(next, self.state_path()).map_err(io)?;
        rtdb_types::directory_io::open_for_sync(&self.root).and_then(|root| root.sync_all()).map_err(io)
    }

    fn state_path(&self) -> PathBuf { self.root.join(STATE) }
}

fn io(error: std::io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/state", error.to_string())
}

fn codec(error: serde_json::Error) -> Anomaly {
    Anomaly::fault("rtdb.directory/state-codec", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Incarnation, Obligation, OwedReason};

    fn owed(through: u64, exact: bool, due_at: Millis) -> DueItem {
        DueItem { obligation: Obligation::Owed { pool: Pool::new("p"), reason: OwedReason::ErasureDeadline, through, exact }, due_at }
    }

    #[tokio::test]
    async fn an_owed_item_is_written_and_cleared_only_by_a_fold_at_least_as_new() {
        let table = FileTable::in_memory();
        let key = DueKey::new(Domain::new("d"), Incarnation::fresh(), OwedReason::ErasureDeadline.kind());
        assert!(table.arm_owed(&key, owed(5, false, 100)).await.unwrap().applied().is_some());
        // An older fold neither moves nor clears it, exact or not.
        assert!(table.arm_owed(&key, owed(4, true, 50)).await.unwrap().applied().is_none());
        assert!(table.clear_owed(&key, 4, true).await.unwrap().applied().is_none());
        assert_eq!(table.due(&key, Read::Consistent).await.unwrap().unwrap().value, owed(5, false, 100));
        // The same fold's cover moves a cover on.
        assert!(table.arm_owed(&key, owed(5, false, 200)).await.unwrap().applied().is_some());
        assert_eq!(table.due(&key, Read::Consistent).await.unwrap().unwrap().value, owed(5, false, 200));
        // Exact beats cover at the same fold: the exact arm displaces the cover, and a later cover or a serving
        // holder's clear at that fold leaves the exact time standing.
        assert!(table.arm_owed(&key, owed(5, true, 150)).await.unwrap().applied().is_some());
        assert!(table.arm_owed(&key, owed(5, false, 300)).await.unwrap().applied().is_none());
        assert!(table.clear_owed(&key, 5, false).await.unwrap().applied().is_none());
        assert_eq!(table.due(&key, Read::Consistent).await.unwrap().unwrap().value, owed(5, true, 150));
        // A newer fold's cover wins over an older exact arm, and a newer fold clears.
        assert!(table.arm_owed(&key, owed(6, false, 400)).await.unwrap().applied().is_some());
        assert!(table.clear_owed(&key, 7, false).await.unwrap().applied().is_some());
        assert!(table.due(&key, Read::Consistent).await.unwrap().is_none());
        // Clearing what is not there applies.
        assert!(table.clear_owed(&key, 1, true).await.unwrap().applied().is_some());
    }
}
