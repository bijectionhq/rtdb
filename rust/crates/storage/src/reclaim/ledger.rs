use std::{
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use fs2::FileExt;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, Result};

use crate::{AppleSync, Error, IoRegion, LocalStore, ObjectKey, object_store::sync_publication_parents};

use super::trace::{CasObservation, observe_cas};

mod authenticated;
#[cfg(feature = "remote")]
mod remote;
pub(in crate::reclaim) struct ErasureKeyBirth {
    pub producer: rtdb_reclaim::Incarnation,
    pub generation: u64,
}

pub use authenticated::{
    AppliedHoldChange, AppliedHoldChanges, CommittedGrant, CommittedReplicaTrim,
    CommittedSourceTrim, GrantOutcome, InstalledEpoch, ReclamationLedger, ReclamationSnapshot,
    RecoveryCheckpoint, ReplicaTrimOutcome, SessionRenewal,
};
pub(super) use authenticated::{SessionWrite, refused as refusal};

pub(crate) const LEDGER_KEY: &str = "reclaim-ledger";
const MAGIC: &[u8] = b"RTDBRECLAIM\x01";
pub const DEFAULT_RECOVERY_ROOTS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// The compare-and-swap object in one database's storage root.
#[derive(Clone)]
pub struct Ledger(Arc<dyn Backend>);

/// A read of the ledger. The snapshot can only replace the ledger it came from.
pub struct LedgerSnapshot {
    backend: Arc<dyn Backend>,
    observed: Option<ObservedEntry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CasOutcome {
    Committed { revision: u64 },
    Conflict,
}

impl Ledger {
    pub fn memory() -> Self {
        Self(Arc::new(MemoryLedger::default()))
    }

    /// A register under `base` in any store whose puts are create-only: revision `n` is the object `base/<n>`, and
    /// creating the next revision is the compare-and-swap. Its writes never delete, so a writer whose store refuses
    /// deletes can use it; the revisions it supersedes stay until a [`Self::pruning_in_store`] writer removes them.
    pub fn in_store(store: Arc<dyn crate::ObjectStore>, base: ObjectKey) -> Self {
        Self(Arc::new(StoreLedger { store, base, prune: false }))
    }

    /// As [`Self::in_store`], and each write also deletes the revisions below the one it replaced.
    pub fn pruning_in_store(store: Arc<dyn crate::ObjectStore>, base: ObjectKey) -> Self {
        Self(Arc::new(StoreLedger { store, base, prune: true }))
    }

    pub fn local(store: &LocalStore) -> Self {
        Self(Arc::new(LocalLedger {
            root: store.root().to_path_buf(),
            io: Arc::clone(store.io_region()),
        }))
    }

    pub async fn read(&self) -> Result<LedgerSnapshot> {
        let observed = self.0.read().await?;
        Ok(LedgerSnapshot {
            backend: Arc::clone(&self.0),
            observed,
        })
    }
}

impl LedgerSnapshot {
    pub fn bytes(&self) -> Option<&Bytes> {
        self.observed.as_ref().map(|seen| &seen.entry.bytes)
    }

    pub fn revision(&self) -> u64 {
        revision(self.observed.as_ref())
    }

    fn next_revision(&self) -> Result<u64> {
        self.revision()
            .checked_add(1)
            .ok_or_else(|| ledger_error("The reclamation ledger exhausted its revision numbers"))
    }

    /// Commits the replacement at this snapshot's revision.
    /// A storage error can leave the result unknown, so a retry starts with a fresh read.
    pub async fn cas(self, bytes: Bytes) -> Result<CasOutcome> {
        self.cas_observed(bytes, None).await
    }

    async fn cas_observed(
        self,
        bytes: Bytes,
        context: Option<CasObservation>,
    ) -> Result<CasOutcome> {
        let revision = self.next_revision()?;
        let entry = Entry { revision, bytes };
        let committed = self.backend.cas(self.observed, entry, context).await?;
        Ok(if committed {
            CasOutcome::Committed { revision }
        } else {
            CasOutcome::Conflict
        })
    }
}

struct ObservedEntry {
    entry: Entry,
    version: BackingVersion,
}

enum BackingVersion {
    Locked,
    #[cfg(feature = "remote")]
    Remote(object_store::UpdateVersion),
}

impl ObservedEntry {
    fn locked(entry: Entry) -> Self {
        Self {
            entry,
            version: BackingVersion::Locked,
        }
    }

    fn into_locked(self) -> Result<Entry> {
        match self.version {
            BackingVersion::Locked => Ok(self.entry),
            #[cfg(feature = "remote")]
            BackingVersion::Remote(_) => {
                Err(ledger_error("The locked CAS received a provider version"))
            }
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
struct Entry {
    revision: u64,
    bytes: Bytes,
}

impl Entry {
    fn decode(bytes: Bytes) -> Result<Self> {
        let Some(header) = bytes
            .strip_prefix(MAGIC)
            .and_then(|bytes| bytes.first_chunk())
        else {
            return Err(ledger_error("Malformed reclamation ledger header"));
        };
        let revision = u64::from_be_bytes(*header);
        if revision == 0 {
            return Err(ledger_error(
                "A persisted reclamation ledger has revision zero",
            ));
        }
        let bytes = bytes.slice(MAGIC.len() + size_of::<u64>()..);
        Ok(Self { revision, bytes })
    }

    fn encode(&self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(MAGIC.len() + size_of::<u64>() + self.bytes.len());
        bytes.put_slice(MAGIC);
        bytes.put_u64(self.revision);
        bytes.put_slice(&self.bytes);
        bytes.freeze()
    }
}

fn revision(observed: Option<&ObservedEntry>) -> u64 {
    observed.map_or(0, |observed| observed.entry.revision)
}

fn ledger_error(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-ledger", message)
}

#[async_trait]
trait Backend: Send + Sync {
    async fn read(&self) -> Result<Option<ObservedEntry>>;
    async fn cas(
        &self,
        expected: Option<ObservedEntry>,
        replacement: Entry,
        context: Option<CasObservation>,
    ) -> Result<bool>;
}

#[derive(Default)]
struct MemoryLedger(Mutex<Option<Entry>>);

#[async_trait]
impl Backend for MemoryLedger {
    async fn read(&self) -> Result<Option<ObservedEntry>> {
        Ok(self.0.lock().clone().map(ObservedEntry::locked))
    }

    async fn cas(
        &self,
        expected: Option<ObservedEntry>,
        replacement: Entry,
        context: Option<CasObservation>,
    ) -> Result<bool> {
        let mut entry = self.0.lock();
        let expected_revision = revision(expected.as_ref());
        let accepted = *entry == expected.map(ObservedEntry::into_locked).transpose()?;
        let next = replacement.revision;
        if accepted {
            *entry = Some(replacement);
        }
        let result = Ok(accepted);
        observe_cas(context.as_ref(), expected_revision, next, &result);
        result
    }
}

#[derive(Clone)]
struct LocalLedger {
    root: PathBuf,
    io: Arc<IoRegion>,
}

impl LocalLedger {
    fn directory(&self) -> PathBuf {
        self.root.join(".tmp")
    }

    fn lock(&self) -> Result<File> {
        let directory = self.directory();
        let path = directory.join("reclaim-ledger.lock");
        fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
        let gate = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| Error::io(&path, error))?;
        FileExt::lock_exclusive(&gate).map_err(|error| Error::io(&path, error))?;
        Ok(gate)
    }

    fn read_entry(&self) -> Result<Option<Entry>> {
        let path = self.directory().join(LEDGER_KEY);
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(Entry::decode(bytes.into())?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::io(&path, error).into()),
        }
    }

    fn read_current(&self) -> Result<Option<Entry>> {
        let _gate = self.lock()?;
        let entry = self.read_entry()?;
        if entry.is_some() {
            // A cancelled or failed CAS may have renamed the file before its directory sync completed.
            self.sync_entry()?;
        }
        Ok(entry)
    }

    fn sync_entry(&self) -> Result<()> {
        let path = self.directory().join(LEDGER_KEY);
        Ok(sync_publication_parents(
            &path,
            &self.root,
            AppleSync::Full,
        )?)
    }

    fn replace(&self, expected: Option<Entry>, replacement: Entry) -> Result<bool> {
        let _gate = self.lock()?;
        if self.read_entry()? != expected {
            return Ok(false);
        }
        let directory = self.directory();
        let mut temporary = tempfile::NamedTempFile::new_in(&directory)
            .map_err(|error| Error::io(&directory, error))?;
        temporary
            .write_all(&replacement.encode())
            .map_err(|error| Error::io(temporary.path(), error))?;
        crate::sync_file(temporary.as_file(), AppleSync::Full)
            .map_err(|error| Error::io(temporary.path(), error))?;
        let path = directory.join(LEDGER_KEY);
        temporary
            .persist(&path)
            .map_err(|error| Error::io(&path, error.error))?;
        self.sync_entry()?;
        Ok(true)
    }
}

#[async_trait]
impl Backend for LocalLedger {
    async fn read(&self) -> Result<Option<ObservedEntry>> {
        let ledger = self.clone();
        self.io
            .run_blocking(move || {
                Ok(ledger
                    .read_current()
                    .map(|entry| entry.map(ObservedEntry::locked)))
            })
            .await?
    }

    async fn cas(
        &self,
        expected: Option<ObservedEntry>,
        replacement: Entry,
        context: Option<CasObservation>,
    ) -> Result<bool> {
        let ledger = self.clone();
        self.io
            .run_blocking(move || {
                let next = replacement.revision;
                let expected_revision = revision(expected.as_ref());
                let result = expected
                    .map(ObservedEntry::into_locked)
                    .transpose()
                    .and_then(|expected| ledger.replace(expected, replacement));
                observe_cas(context.as_ref(), expected_revision, next, &result);
                Ok(result)
            })
            .await?
    }
}

struct StoreLedger {
    store: Arc<dyn crate::ObjectStore>,
    base: ObjectKey,
    prune: bool,
}

impl StoreLedger {
    fn key(&self, revision: u64) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}/{revision:016x}", self.base.as_str()))?)
    }

    async fn revisions(&self) -> Result<Vec<u64>> {
        let mut revisions: Vec<u64> = self.store.list(Some(&self.base)).await?.iter()
            .filter_map(|object| object.key.as_str().rsplit('/').next().and_then(|name| u64::from_str_radix(name, 16).ok()))
            .collect();
        revisions.sort_unstable();
        Ok(revisions)
    }
}

#[async_trait]
impl Backend for StoreLedger {
    async fn read(&self) -> Result<Option<ObservedEntry>> {
        // A writer prunes the revisions below the one it replaced, so a listed revision can be gone by the read;
        // the newest one still present is then current or about to be replaced, and either way its swap is checked.
        for revision in self.revisions().await?.into_iter().rev() {
            match self.store.get_fresh(&self.key(revision)?).await {
                Ok(bytes) => {
                    let entry = Entry::decode(bytes)?;
                    if entry.revision != revision {
                        return Err(ledger_error("A reclamation ledger revision is stored under another revision's name"));
                    }
                    return Ok(Some(ObservedEntry::locked(entry)));
                }
                Err(Error::MissingObject(_)) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(None)
    }

    async fn cas(
        &self,
        expected: Option<ObservedEntry>,
        replacement: Entry,
        context: Option<CasObservation>,
    ) -> Result<bool> {
        let expected_revision = revision(expected.as_ref());
        if replacement.revision != expected_revision.saturating_add(1) {
            return Err(ledger_error("A reclamation ledger replacement skips a revision"));
        }
        let next = replacement.revision;
        let result = match self.store.put(&self.key(next)?, replacement.encode()).await {
            Ok(()) => Ok(true),
            Err(Error::ConflictingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        };
        observe_cas(context.as_ref(), expected_revision, next, &result);
        if self.prune && result.as_ref().is_ok_and(|committed| *committed) {
            for old in self.revisions().await?.into_iter().take_while(|old| *old < expected_revision) {
                match self.store.delete(&self.key(old)?).await {
                    Ok(()) | Err(Error::MissingObject(_)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) async fn competing_ledger_snapshots(first: &Ledger, other: &Ledger) {
        let initial = first.read().await.unwrap();
        let competing = other.read().await.unwrap();
        assert_eq!(initial.revision(), 0);
        assert_eq!(initial.bytes(), None);
        let payload = Bytes::from_static(b"ledger contents");
        assert_eq!(
            initial.cas(payload.clone()).await.unwrap(),
            CasOutcome::Committed { revision: 1 }
        );
        assert_eq!(
            competing.cas(Bytes::new()).await.unwrap(),
            CasOutcome::Conflict
        );

        let before = first.read().await.unwrap();
        let repeat = other.read().await.unwrap();
        assert_eq!(repeat.bytes(), Some(&payload));
        assert_eq!(
            repeat.cas(payload.clone()).await.unwrap(),
            CasOutcome::Committed { revision: 2 }
        );
        assert_eq!(
            before.cas(Bytes::new()).await.unwrap(),
            CasOutcome::Conflict
        );
        assert_eq!(first.read().await.unwrap().bytes(), Some(&payload));
    }

    #[tokio::test]
    async fn memory_ledger_rejects_stale_snapshots() {
        let ledger = Ledger::memory();
        competing_ledger_snapshots(&ledger, &ledger.clone()).await;
    }

    #[tokio::test]
    async fn local_ledger_rejects_stale_snapshots_across_opens() {
        let directory = tempfile::tempdir().unwrap();
        let first = Ledger::local(&LocalStore::open(directory.path()).unwrap());
        let second = Ledger::local(&LocalStore::open(directory.path()).unwrap());
        competing_ledger_snapshots(&first, &second).await;
        let reopened = Ledger::local(&LocalStore::open(directory.path()).unwrap());
        assert_eq!(reopened.read().await.unwrap().revision(), 2);
    }

    #[tokio::test]
    async fn local_ledger_refuses_a_malformed_file() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalStore::open(directory.path()).unwrap();
        let state_directory = directory.path().join(".tmp");
        fs::create_dir_all(&state_directory).unwrap();
        fs::write(state_directory.join(LEDGER_KEY), MAGIC).unwrap();
        let Err(error) = Ledger::local(&store).read().await else {
            panic!("a malformed ledger must not open");
        };
        assert_eq!(error.code, "rtdb.storage/reclaim-ledger");
    }
}
