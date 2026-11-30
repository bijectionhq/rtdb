//! The root stream: where every RTDB stream is bound before it exists.
//!
//! A stream's ID is the digest of its genesis, so RTDB cannot derive IDs from
//! its own identities. Each deployment keeps one root stream whose records
//! map those identities (`BindingKey`) to streams. The rule is
//! record-then-create (`RootStream::bind`): the genesis is built client-side,
//! committed in the root stream under a seal and a conditional append, and only
//! then created, so a stream exists only if its binding committed first. The
//! creation is idempotent, so whoever opens a binding first finishes a creator
//! that crashed in between (`RootStream::open`). Each append carries the new
//! index root. The untrimmed journal retains the index paths and binding proofs.

use std::{collections::BTreeMap, path::Path, sync::{Arc, RwLock}, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    BoxFuture, Epoch, Genesis, HistoryArchive, HistoryInclusion, Journal, JournalError, Lsn, StreamId, StreamJournal, Survivor,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::JournalFile;

mod index;

use index::{Record, Snapshot};

/// Attempts of one `bind` before it reports the journal unavailable.
const ATTEMPTS: usize = 16;
/// Records per page during survivor recovery.
const PAGE: usize = 256;
/// How long `StreamJournal::connect` and its calls wait for a keeper.
const DEADLINE: Duration = Duration::from_secs(5);

/// What RTDB identity a stream was created for.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub enum BindingKey {
    /// A database's activation control stream.
    Control { authority: Uuid, name: String },
    /// A database incarnation: first, recovery successor or fork child.
    Incarnation { incarnation: Uuid },
}

/// One root-stream record: `key` is served by `stream`, which `genesis`
/// creates. Readers check `stream == stream_id(genesis)`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamBinding {
    pub key: BindingKey,
    pub stream: StreamId,
    pub genesis: Genesis,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BindingProof {
    record: Vec<u8>,
    inclusion: Vec<u8>,
}

impl BindingProof {
    pub(super) const MAX_BYTES: usize = 8 << 20;

    pub(super) fn verify(&self, journal: &JournalFile, key: &BindingKey) -> Result<StreamId> {
        let proof = HistoryInclusion::from_bytes(&self.inclusion).map_err(|_| invalid_binding_proof())?;
        let leaf = proof.verify(&journal.anchor).map_err(|_| invalid_binding_proof())?;
        if leaf.stream != journal.root || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(&self.record)) {
            return Err(invalid_binding_proof());
        }
        let binding = Record::decode(leaf.at, Bytes::copy_from_slice(&self.record))?.binding;
        if &binding.key != key { return Err(invalid_binding_proof()); }
        Ok(binding.stream)
    }
}

fn invalid_binding_proof() -> Anomaly {
    Anomaly::incorrect("rtdb/root-binding-proof", "The proof does not bind this incarnation in the configured root stream")
}

/// A journal that can mint the genesis of a stream before creating it.
pub trait Minting: Journal {
    /// A fresh genesis for a new stream. Nothing is created.
    fn mint(&self) -> BoxFuture<'_, rtdb_stream_journal::Result<Genesis>>;

    /// Authenticates bytes at a committed root position.
    fn verify_root_record(
        &self, root: StreamId, at: Lsn, hash: [u8; 32],
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>>;
}

impl Minting for StreamJournal {
    fn mint(&self) -> BoxFuture<'_, rtdb_stream_journal::Result<Genesis>> {
        Box::pin(self.genesis())
    }

    fn verify_root_record(
        &self, root: StreamId, at: Lsn, hash: [u8; 32],
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        Box::pin(async move {
            let proof = self.inclusion(root, at, at).await?;
            let leaf = proof.verify(self.anchor()).map_err(|_| JournalError::Corrupted)?;
            if leaf.stream != root || leaf.at != at || leaf.payload_sha256 != hash {
                return Err(JournalError::Corrupted);
            }
            Ok(())
        })
    }
}

/// The deployment's bound streams.
pub struct RootStream {
    journal: Arc<dyn Minting>,
    stream: StreamId,
    epoch: tokio::sync::Mutex<Epoch>,
    applied: RwLock<Applied>,
}

#[derive(Default)]
struct Applied {
    snapshot: Snapshot,
    bindings: BTreeMap<BindingKey, Arc<Record>>,
}

impl RootStream {
    /// Opens the root stream a binding file names, creating it if its creator
    /// crashed after recording it.
    pub async fn connect(journal: Arc<dyn Minting>, root: StreamId, genesis: Genesis) -> Result<Arc<Self>> {
        if genesis.stream_id() != root {
            return Err(fault("The journal binding's root stream is not the ID of its root genesis"));
        }
        journal.create(genesis).await.map_err(journal_error)?;
        Self::read_existing(journal, root).await
    }

    pub async fn read_existing(journal: Arc<dyn Minting>, root: StreamId) -> Result<Arc<Self>> {
        let snapshot = Snapshot::default().refresh(journal.as_ref(), root).await?;
        Ok(Arc::new(Self {
            journal, stream: root, epoch: Epoch(1).into(),
            applied: RwLock::new(Applied { snapshot, ..Applied::default() }),
        }))
    }

    /// The stream bound to `key`, created if its binder crashed before
    /// creating it. `None` when nothing is bound.
    pub async fn open(&self, key: &BindingKey) -> Result<Option<StreamId>> {
        match self.resolve(key).await? {
            Some(record) => self.create(&record.binding).await.map(Some),
            None => Ok(None),
        }
    }

    /// The stream bound to `key` as recorded, without creating it. `None` when
    /// nothing is bound. A retired incarnation's stream was deleted, and
    /// whoever settles that retirement must not create it again.
    pub async fn lookup(&self, key: &BindingKey) -> Result<Option<StreamId>> {
        Ok(self.resolve(key).await?.map(|record| record.binding.stream))
    }

    fn cached(&self, key: &BindingKey) -> Option<Arc<Record>> {
        self.applied.read().unwrap().bindings.get(key).cloned()
    }

    fn snapshot(&self) -> Snapshot {
        self.applied.read().unwrap().snapshot.clone()
    }

    fn remember(&self, record: &Arc<Record>) {
        self.applied.write().unwrap().bindings.insert(record.binding.key.clone(), Arc::clone(record));
    }

    // The caller serializes publication with local binds.
    async fn refresh(&self, snapshot: &Snapshot) -> Result<Snapshot> {
        let fresh = snapshot.refresh(self.journal.as_ref(), self.stream).await?;
        self.applied.write().unwrap().snapshot = fresh.clone();
        Ok(fresh)
    }

    async fn resolve(&self, key: &BindingKey) -> Result<Option<Arc<Record>>> {
        if let Some(record) = self.cached(key) {
            return Ok(Some(record));
        }
        let _epoch = self.epoch.lock().await;
        if let Some(record) = self.cached(key) {
            return Ok(Some(record));
        }
        let snapshot = self.snapshot();
        let mut record = snapshot.search(self.journal.as_ref(), self.stream, key).await?.found(key);
        if record.is_none() {
            let fresh = self.refresh(&snapshot).await?;
            if fresh.head() != snapshot.head() {
                record = fresh.search(self.journal.as_ref(), self.stream, key).await?.found(key);
            }
        }
        if let Some(record) = &record {
            self.remember(record);
        }
        Ok(record)
    }

    pub(super) async fn prove_binding(&self, journal: &StreamJournal, key: &BindingKey) -> Result<BindingProof> {
        let record = self.resolve(key).await?.ok_or_else(invalid_binding_proof)?;
        let inclusion = journal.inclusion(self.stream, record.at, self.snapshot().head()).await.map_err(journal_error)?;
        Ok(BindingProof { record: record.bytes.to_vec(), inclusion: inclusion.to_bytes() })
    }

    /// The stream bound to `key`: the existing binding, or a new one that
    /// commits before its stream is created. Concurrent binders of one key
    /// agree on one binding; a loser records and creates nothing.
    pub async fn bind(&self, key: BindingKey) -> Result<StreamId> {
        let record = match self.resolve(&key).await? {
            Some(record) => record,
            None => self.record_binding(key).await?,
        };
        self.create(&record.binding).await
    }

    async fn record_binding(&self, key: BindingKey) -> Result<Arc<Record>> {
        let mut epoch = self.epoch.lock().await;
        let mut minted = None;
        for _ in 0..ATTEMPTS {
            if let Some(record) = self.cached(&key) {
                return Ok(record);
            }
            let snapshot = self.refresh(&self.snapshot()).await?;
            let path = snapshot.search(self.journal.as_ref(), self.stream, &key).await?;
            if let Some(record) = path.found(&key) {
                self.remember(&record);
                return Ok(record);
            }
            let genesis = match minted.take() {
                Some(genesis) => genesis,
                None => self.journal.mint().await.map_err(journal_error)?,
            };
            let record = snapshot.insert(StreamBinding { key: key.clone(), stream: genesis.stream_id(), genesis }, path)?;
            match self.journal.seal(self.stream, *epoch).await {
                Ok(head) if head == snapshot.head() => {}
                Ok(_) | Err(JournalError::Unavailable) => {
                    minted = Some(record.binding.genesis.clone());
                    continue;
                }
                Err(JournalError::Fenced { current }) => {
                    *epoch = Epoch(epoch.0.max(current.0).saturating_add(1));
                    minted = Some(record.binding.genesis.clone());
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            }
            match self.journal.append(self.stream, *epoch, record.at, vec![record.bytes.clone()]).await {
                Ok(head) if head == record.at => {
                    let mut applied = self.applied.write().unwrap();
                    applied.snapshot = Snapshot::committed(Arc::clone(&record));
                    applied.bindings.insert(key, Arc::clone(&record));
                    return Ok(record);
                }
                Ok(_) => return Err(fault("The root append acknowledged a different position")),
                Err(JournalError::Conflict { .. } | JournalError::Fenced { .. } | JournalError::Unavailable) => {
                    minted = Some(record.binding.genesis.clone());
                }
                Err(error) => return Err(journal_error(error)),
            }
        }
        Err(unavailable())
    }

    /// Creates the stream a recorded binding names. Idempotent. A stream
    /// deleted after its binding is a fault: the incarnation was retired.
    async fn create(&self, binding: &StreamBinding) -> Result<StreamId> {
        match self.journal.create(binding.genesis.clone()).await {
            Ok(stream) if stream == binding.stream => Ok(stream),
            Ok(_) => Err(fault("The journal created another stream than a binding names")),
            Err(JournalError::Deleted) => Err(fault("A bound stream was deleted")),
            Err(error) => Err(journal_error(error)),
        }
    }
}

struct SurvivorReplay {
    head: Lsn,
    bindings: BTreeMap<BindingKey, StreamId>,
}

impl SurvivorReplay {
    /// Replays an exact certified root prefix from one keeper.
    async fn from_survivor(journal: &StreamJournal, survivor: &Survivor, archive: &HistoryArchive) -> Result<Self> {
        let mut replay = Self { head: Lsn(0), bindings: BTreeMap::new() };
        let end = survivor.end();
        while replay.head < end {
            let from = Lsn(replay.head.0 + 1);
            let count = (end.0 - replay.head.0).min(PAGE as u64) as usize;
            let page = journal.salvage_read(survivor, from, count).await.map_err(journal_error)?;
            if page.head != end || page.records.is_empty() {
                return Err(unavailable());
            }
            if page.floor != Lsn(1) || page.records.len() > count {
                return Err(fault("The survivor did not retain the complete root stream"));
            }
            for (at, bytes) in page.records {
                let leaf = archive.leaf(at).map_err(|_| fault("The certified root archive is missing a record"))?;
                if leaf.at != at || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(&bytes)) {
                    return Err(fault("A survivor root record differs from its certified leaf"));
                }
                replay.apply(Record::decode(at, bytes)?)?;
            }
        }
        Ok(replay)
    }

    fn apply(&mut self, record: Record) -> Result<()> {
        if record.at.0 != self.head.0 + 1 {
            return Err(fault("The survivor root stream skipped a record"));
        }
        if self.bindings.insert(record.binding.key, record.binding.stream).is_some() {
            return Err(fault("A key is bound twice in the root stream"));
        }
        self.head = record.at;
        Ok(())
    }
}

/// `rtdb multi-journal init`: creates the deployment's root stream by the same
/// record-then-create rule and records it in the binding file. Run again, it
/// finishes a creation that crashed after the file was written.
pub async fn initialize(file: &Path) -> Result<StreamId> {
    let site = crate::config::JournalSite::read(file)?;
    let journal = StreamJournal::open(&site.url, &site.credentials(), site.anchor.clone(), DEADLINE)
        .await
        .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-connect", error.to_string()))?;
    let (root, genesis) = match site.root {
        Some(root) => root,
        None => {
            let genesis = journal.genesis().await.map_err(journal_error)?;
            let root = genesis.stream_id();
            site.record_root(file, root, &genesis)?;
            (root, genesis)
        }
    };
    RootStream::connect(Arc::new(journal), root, genesis).await?;
    Ok(root)
}

/// Connects the journal and the root stream a binding file names.
pub async fn connect_binding(binding: &JournalFile) -> Result<(Arc<StreamJournal>, Arc<RootStream>)> {
    let journal = connect_journal(binding).await?;
    let root = RootStream::connect(journal.clone(), binding.root, binding.root_genesis.clone()).await?;
    Ok((journal, root))
}

/// Resolves a root binding with credentials that can only read the journal.
pub async fn connect_reader_binding(binding: &JournalFile) -> Result<(Arc<StreamJournal>, Arc<RootStream>)> {
    let journal = connect_journal(binding).await?;
    let root = RootStream::read_existing(journal.clone(), binding.root).await?;
    Ok((journal, root))
}

/// Resolves an existing source binding for recovery even if only a keeper
/// with a certified root prefix remains. A binding found there is immutable.
/// Absence from that prefix says nothing about its unknown tail.
pub async fn connect_recovery_reader_binding(binding: &JournalFile, key: &BindingKey) -> Result<(Arc<StreamJournal>, Option<StreamId>)> {
    let journal = connect_recovery_journal(binding).await?;
    let live = async { RootStream::read_existing(journal.clone(), binding.root).await?.lookup(key).await };
    let stream = match live.await {
        Ok(stream) => stream,
        Err(error) if error.category == AnomalyCategory::Unavailable => {
            surviving_root(&journal, binding.root).await?.bindings.get(key).copied()
        }
        Err(error) => return Err(error),
    };
    Ok((journal, stream))
}

async fn surviving_root(journal: &StreamJournal, root: StreamId) -> Result<SurvivorReplay> {
    let mut largest_archive: Option<HistoryArchive> = None;
    let mut replay = None;
    // Logkeeper verifies these cuts against the anchor and returns them in descending order.
    for survivor in journal.survivors(root).await.map_err(journal_error)? {
        let cut = survivor.cut();
        if cut.end() == Lsn(0) {
            continue;
        }
        if let Some(largest) = &largest_archive
            && largest.prefix_root(cut.end()) != Ok(cut.root())
        {
            return Err(fault("Certified root cuts disagree about their shared prefix"));
        }
        if replay.is_some() {
            continue;
        }
        let archive = match journal.salvage_archive(&survivor).await {
            Ok(archive) => archive,
            Err(JournalError::Unavailable) => continue,
            Err(error) => return Err(journal_error(error)),
        };
        match SurvivorReplay::from_survivor(journal, &survivor, &archive).await {
            Ok(candidate) => replay = Some(candidate),
            Err(error) if error.category == AnomalyCategory::Unavailable => {}
            Err(error) => return Err(error),
        }
        largest_archive.get_or_insert(archive);
    }
    replay.ok_or_else(unavailable)
}

pub(super) async fn connect_recovery_journal(binding: &JournalFile) -> Result<Arc<StreamJournal>> {
    StreamJournal::connect_for_recovery(&binding.binding(), DEADLINE).await.map(Arc::new).map_err(connect_error)
}

pub async fn connect_journal(binding: &JournalFile) -> Result<Arc<StreamJournal>> {
    StreamJournal::connect(&binding.binding(), DEADLINE)
        .await
        .map(Arc::new)
        .map_err(connect_error)
}

fn connect_error(error: std::io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-connect", error.to_string())
}

fn fault(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/root-binding", message)
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", "The root stream is unavailable")
}

fn journal_error(error: JournalError) -> Anomaly {
    match error {
        JournalError::Unavailable => unavailable(),
        error => Anomaly::fault("rtdb/root-stream", format!("The root stream refused a call: {error}")),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use futures::FutureExt;
    use rtdb_stream_journal::{Page, testing::{self, Cluster, Options}};

    use super::*;

    const A: &str = "urn:logkeeper:client:a";
    const B: &str = "urn:logkeeper:client:b";

    /// A writer that remembers every genesis it minted and every stream it
    /// created, and can refuse to create: a binder that crashed after its
    /// binding committed.
    struct Binder {
        writer: StreamJournal,
        minted: Mutex<Vec<Genesis>>,
        created: Mutex<Vec<StreamId>>,
        crashed: AtomicBool,
        head_unavailable: AtomicBool,
        reads: Mutex<Vec<(Lsn, usize, usize)>>,
    }

    impl Binder {
        fn new(cluster: &Cluster, principal: &str) -> Arc<Self> {
            Arc::new(Self {
                writer: StreamJournal::for_cluster(cluster, principal).unwrap(),
                minted: Mutex::default(),
                created: Mutex::default(),
                crashed: AtomicBool::new(false),
                head_unavailable: AtomicBool::new(false),
                reads: Mutex::default(),
            })
        }
    }

    impl Journal for Binder {
        fn create(&self, genesis: Genesis) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
            Box::pin(async move {
                if self.crashed.load(Ordering::SeqCst) {
                    return Err(JournalError::Unavailable);
                }
                let stream = self.writer.create(genesis).await?;
                self.created.lock().unwrap().push(stream);
                Ok(stream)
            })
        }

        fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
            self.writer.seal(stream, epoch)
        }

        fn append(&self, stream: StreamId, epoch: Epoch, at: Lsn, records: Vec<Bytes>) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
            self.writer.append(stream, epoch, at, records)
        }

        fn read(&self, stream: StreamId, from: Lsn, max: usize, wait: Duration) -> BoxFuture<'_, rtdb_stream_journal::Result<Page>> {
            Box::pin(async move {
                let page = self.writer.read(stream, from, max, wait).await?;
                self.reads.lock().unwrap().push((from, max, page.records.len()));
                Ok(page)
            })
        }

        fn head(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
            if self.head_unavailable.load(Ordering::SeqCst) {
                Box::pin(async { Err(JournalError::Unavailable) })
            } else {
                self.writer.head(stream)
            }
        }

        fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
            self.writer.trim(stream, epoch, through)
        }

        fn delete(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
            self.writer.delete(stream)
        }
    }

    impl Minting for Binder {
        fn mint(&self) -> BoxFuture<'_, rtdb_stream_journal::Result<Genesis>> {
            Box::pin(async move {
                let genesis = self.writer.genesis().await?;
                self.minted.lock().unwrap().push(genesis.clone());
                Ok(genesis)
            })
        }

        fn verify_root_record(
            &self, root: StreamId, at: Lsn, hash: [u8; 32],
        ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
            self.writer.verify_root_record(root, at, hash)
        }
    }

    async fn cluster() -> Cluster {
        Cluster::in_memory(Options::new([A, B])).await.unwrap()
    }

    fn incarnation(number: u128) -> BindingKey {
        BindingKey::Incarnation { incarnation: Uuid::from_u128(number) }
    }

    /// The root stream of `nonce`, opened by `binder`.
    async fn root(cluster: &Cluster, binder: &Arc<Binder>, nonce: u128) -> (Arc<RootStream>, StreamId, Genesis) {
        let genesis = testing::genesis(cluster, nonce);
        let stream = genesis.stream_id();
        (RootStream::connect(binder.clone(), stream, genesis.clone()).await.unwrap(), stream, genesis)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_opens_existing_root_without_create() {
        let cluster = cluster().await;
        let (writer, reader) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (root, stream, _) = root(&cluster, &writer, 1).await;
        let key = incarnation(7);
        let expected = root.bind(key.clone()).await.unwrap();

        reader.crashed.store(true, Ordering::SeqCst);
        let root = RootStream::read_existing(reader.clone(), stream).await.unwrap();
        assert_eq!(root.lookup(&key).await.unwrap(), Some(expected));
        assert!(reader.created.lock().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bounded_root_bootstrap_reopens_history_through_point_reads() {
        let cluster = cluster().await;
        let (writer, reader) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (root, stream, _) = root(&cluster, &writer, 1).await;
        let stale = RootStream::read_existing(reader.clone(), stream).await.unwrap();
        let mut expected = Vec::new();
        for number in 1..=128 {
            expected.push(root.bind(incarnation(number)).await.unwrap());
        }
        drop(root);
        reader.crashed.store(true, Ordering::SeqCst);
        let restarted = RootStream::read_existing(reader.clone(), stream).await.unwrap();
        let bootstrap = std::mem::take(&mut *reader.reads.lock().unwrap());
        assert_eq!(bootstrap.first().unwrap().0, Lsn(128));
        assert!(bootstrap.len() < expected.len());
        assert!(bootstrap.iter().all(|(_, requested, returned)| (*requested, *returned) == (1, 1)));

        assert_eq!(restarted.lookup(&incarnation(1)).await.unwrap(), Some(expected[0]));
        let oldest = std::mem::take(&mut *reader.reads.lock().unwrap());
        assert!(oldest.len() < expected.len());
        assert!(oldest.iter().all(|(_, requested, returned)| (*requested, *returned) == (1, 1)));
        eprintln!("root records read across {} bindings: startup {}, oldest lookup {}", expected.len(), bootstrap.len(), oldest.len());

        assert_eq!(stale.lookup(&incarnation(1)).await.unwrap(), Some(expected[0]));
        for (index, stream) in expected.into_iter().enumerate() {
            assert_eq!(restarted.lookup(&incarnation(index as u128 + 1)).await.unwrap(), Some(stream));
        }
        assert_eq!(restarted.lookup(&incarnation(129)).await.unwrap(), None);
        assert!(reader.created.lock().unwrap().is_empty());

        let proof = restarted.prove_binding(&reader.writer, &incarnation(1)).await.unwrap();
        let inclusion = HistoryInclusion::from_bytes(&proof.inclusion).unwrap();
        let leaf = inclusion.verify(reader.writer.anchor()).unwrap();
        assert_eq!((leaf.stream, leaf.at), (stream, Lsn(1)));
        assert_eq!(leaf.payload_sha256, <[u8; 32]>::from(Sha256::digest(&proof.record)));
    }

    #[tokio::test]
    async fn known_binding_resolves_during_refresh_without_a_journal_head() {
        let cluster = cluster().await;
        let (writer, reader) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (root, stream, _) = root(&cluster, &writer, 1).await;
        let key = incarnation(7);
        let expected = root.bind(key.clone()).await.unwrap();
        let reader_root = RootStream::read_existing(reader.clone(), stream).await.unwrap();
        assert_eq!(reader_root.lookup(&key).await.unwrap(), Some(expected));
        reader.head_unavailable.store(true, Ordering::SeqCst);

        {
            let _epoch = reader_root.epoch.lock().await;
            let found = reader_root.lookup(&key).now_or_never().expect("a known binding is immediately available");
            assert_eq!(found.unwrap(), Some(expected));
        }
        assert_eq!(reader_root.lookup(&incarnation(8)).await.unwrap_err().category, AnomalyCategory::Unavailable);
        assert!(reader.created.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_binding_committed_after_a_miss_is_discovered() {
        let cluster = cluster().await;
        let (writer, reader) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (writer_root, stream, _) = root(&cluster, &writer, 1).await;
        let reader_root = RootStream::read_existing(reader.clone(), stream).await.unwrap();
        let key = incarnation(7);
        assert_eq!(reader_root.lookup(&key).await.unwrap(), None);

        let expected = writer_root.bind(key.clone()).await.unwrap();
        assert_eq!(reader_root.lookup(&key).await.unwrap(), Some(expected));
        reader.head_unavailable.store(true, Ordering::SeqCst);
        assert_eq!(reader_root.lookup(&key).await.unwrap(), Some(expected));
        assert!(reader.created.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_known_binding_retains_the_stream_identity_after_a_tombstone() {
        let cluster = cluster().await;
        let writer = Binder::new(&cluster, A);
        let (root, _, _) = root(&cluster, &writer, 1).await;
        let key = incarnation(7);
        let stream = root.bind(key.clone()).await.unwrap();
        writer.delete(stream).await.unwrap();

        writer.head_unavailable.store(true, Ordering::SeqCst);
        assert_eq!(root.lookup(&key).await.unwrap(), Some(stream));
        for error in [root.open(&key).await.unwrap_err(), root.bind(key).await.unwrap_err()] {
            assert_eq!(error.code, "rtdb/root-binding");
        }
        writer.head_unavailable.store(false, Ordering::SeqCst);
        assert_eq!(writer.head(stream).await, Err(JournalError::Deleted));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_resolves_source_binding_after_root_quorum_loss() {
        let mut cluster = Cluster::start(Options::new([A, B])).await.unwrap();
        let writer = Binder::new(&cluster, A);
        let (root, stream, genesis) = root(&cluster, &writer, 1).await;
        let key = incarnation(7);
        let expected = root.bind(key.clone()).await.unwrap();
        cluster.credentials(B).unwrap();
        let binding = JournalFile {
            url: cluster.url(),
            anchor: rtdb_stream_journal::JournalTrustAnchor::read(&cluster.anchor_file()).unwrap(),
            tls_dir: cluster.credentials_dir(B),
            root: stream,
            root_genesis: genesis,
            stream_quota_bytes: None,
        };
        let (journal, resolved) = connect_recovery_reader_binding(&binding, &key).await.unwrap();
        assert_eq!(resolved, Some(expected));

        // After the binding is certified, leave an acknowledged but uncertified
        // tail that would fail root replay if the reader used the live records.
        let keepers = cluster.keepers();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                writer.head(stream).await.unwrap();
                if journal.survivors(stream).await.unwrap().iter().any(|survivor| {
                    survivor.keeper().keeper() == keepers[0] && survivor.end() == Lsn(1)
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        assert_eq!(cluster.uncertified_tail(testing::StreamId(stream.0), 1).await.unwrap().0, 2);
        cluster.lose(&keepers[1..]).await.unwrap();

        assert!(connect_reader_binding(&binding).await.is_err());
        let (journal, resolved) = connect_recovery_reader_binding(&binding, &key).await.unwrap();
        assert_eq!(journal.head(stream).await, Err(JournalError::Unavailable));
        assert_eq!(resolved, Some(expected));
        assert_eq!(connect_recovery_reader_binding(&binding, &incarnation(8)).await.unwrap().1, None);
        cluster.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_binders_race_on_one_key_and_the_loser_creates_nothing() {
        let cluster = cluster().await;
        let (a, b) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (first, root_stream, genesis) = root(&cluster, &a, 1).await;
        let second = RootStream::connect(b.clone(), root_stream, genesis).await.unwrap();
        let mut won = Vec::new();
        for number in 1..=6 {
            let key = incarnation(number);
            let (from_a, from_b) = tokio::join!(first.bind(key.clone()), second.bind(key.clone()));
            let (from_a, from_b) = (from_a.unwrap(), from_b.unwrap());
            assert_eq!(from_a, from_b, "one binding wins");
            won.push(from_a);
            assert_eq!(first.lookup(&key).await.unwrap(), Some(from_a));
            // Whoever minted another genesis lost: it recorded and created nothing.
            for binder in [&a, &b] {
                for minted in binder.minted.lock().unwrap().iter().filter(|minted| !won.contains(&minted.stream_id())) {
                    assert_eq!(binder.head(minted.stream_id()).await, Err(JournalError::NotFound));
                    assert!(!binder.created.lock().unwrap().contains(&minted.stream_id()));
                }
            }
            assert_eq!(a.head(from_a).await, Ok(Lsn(0)));
        }
        // Every stream either binder created is the root or a winner.
        let mut winners = Vec::new();
        for number in 1..=6 {
            winners.push(first.lookup(&incarnation(number)).await.unwrap().unwrap());
        }
        for binder in [&a, &b] {
            assert!(binder.created.lock().unwrap().iter().all(|stream| *stream == root_stream || winners.contains(stream)));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_crash_between_the_binding_and_create_is_finished_by_the_next_open() {
        let cluster = cluster().await;
        let (a, b) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (crashing, root_stream, genesis) = root(&cluster, &a, 1).await;
        let key = incarnation(7);
        a.crashed.store(true, Ordering::SeqCst);
        assert_eq!(crashing.bind(key.clone()).await.unwrap_err().code, "rtdb/journal-unavailable");

        // The binding committed, and nothing exists.
        let follower = RootStream::connect(b.clone(), root_stream, genesis).await.unwrap();
        let stream = follower.lookup(&key).await.unwrap().expect("the binding committed first");
        assert_eq!(b.head(stream).await, Err(JournalError::NotFound));
        assert_eq!(follower.bind(incarnation(8)).await.is_ok(), true, "an unrelated binding is unaffected");

        // The next open creates it, and so does the crashed binder after its restart.
        assert_eq!(follower.open(&key).await.unwrap(), Some(stream));
        assert_eq!(b.head(stream).await, Ok(Lsn(0)));
        a.crashed.store(false, Ordering::SeqCst);
        assert_eq!(crashing.bind(key).await.unwrap(), stream);
        assert_eq!(follower.open(&incarnation(9)).await.unwrap(), None, "nothing bound, nothing created");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn indexed_bindings_resolve_identically() {
        let cluster = cluster().await;
        let (a, b) = (Binder::new(&cluster, A), Binder::new(&cluster, B));
        let (writer, root_stream, genesis) = root(&cluster, &a, 1).await;
        let keys = [
            BindingKey::Control { authority: Uuid::from_u128(1), name: "xtdb".into() },
            incarnation(1),
            incarnation(2),
        ];
        let mut bound = Vec::new();
        for key in &keys {
            bound.push(writer.bind(key.clone()).await.unwrap());
        }
        assert_eq!(bound.iter().collect::<std::collections::BTreeSet<_>>().len(), 3);
        // A binding is idempotent for the binder and every reader.
        assert_eq!(writer.bind(keys[1].clone()).await.unwrap(), bound[1]);

        let reader = RootStream::connect(b.clone(), root_stream, genesis.clone()).await.unwrap();
        for (key, stream) in keys.iter().zip(&bound) {
            assert_eq!(reader.lookup(key).await.unwrap(), Some(*stream));
            assert_eq!(reader.open(key).await.unwrap(), Some(*stream));
        }
        let late = writer.bind(incarnation(3)).await.unwrap();
        assert_eq!(reader.lookup(&incarnation(3)).await.unwrap(), Some(late));
        let page = b.read(root_stream, Lsn(1), 16, Duration::ZERO).await.unwrap();
        let decoded = page.records.iter().map(|(at, bytes)| Record::decode(*at, bytes.clone()).unwrap()).collect::<Vec<_>>();
        assert_eq!(decoded.iter().map(|record| record.binding.stream).collect::<Vec<_>>(), [bound.clone(), vec![late]].concat());
        assert!(serde_json::from_slice::<serde_json::Value>(&page.records[0].1).is_ok());
    }

    /// Commits `record` as the root stream's next record, as a faulty binder would.
    async fn commit(binder: &Binder, root: StreamId, epoch: u64, at: u64, record: Bytes) {
        assert!(binder.seal(root, Epoch(epoch)).await.is_ok());
        binder.append(root, Epoch(epoch), Lsn(at), vec![record]).await.unwrap();
    }

    fn binding(cluster: &Cluster, key: BindingKey, nonce: u128) -> StreamBinding {
        let genesis = testing::genesis(cluster, nonce);
        StreamBinding { key, stream: genesis.stream_id(), genesis }
    }

    #[tokio::test]
    async fn bootstrap_rejects_a_certified_index_with_an_incorrect_reference() {
        let cluster = cluster().await;
        let writer = Binder::new(&cluster, A);
        let (root, stream, _) = root(&cluster, &writer, 1).await;
        root.bind(incarnation(1)).await.unwrap();
        let snapshot = root.snapshot();
        let path = snapshot.search(writer.as_ref(), stream, &incarnation(2)).await.unwrap();
        let candidate = snapshot.insert(binding(&cluster, incarnation(2), 12), path).unwrap();
        let mut invalid: serde_json::Value = serde_json::from_slice(&candidate.bytes).unwrap();
        let digit = &mut invalid["forks"][0]["other"]["hash"][0];
        *digit = serde_json::Value::from(digit.as_u64().unwrap() ^ 1);
        commit(&writer, stream, 2, 2, serde_json::to_vec(&invalid).unwrap().into()).await;

        let error = RootStream::read_existing(writer, stream).await.err().unwrap();
        assert_eq!(error.code, "rtdb/root-binding");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_duplicate_binding_or_a_stream_that_is_not_its_genesis_is_a_fault() {
        let cluster = cluster().await;
        let a = Binder::new(&cluster, A);

        let (root, duplicated, genesis) = root(&cluster, &a, 10).await;
        root.bind(incarnation(1)).await.unwrap();
        let snapshot = root.snapshot();
        let path = snapshot.search(a.as_ref(), duplicated, &incarnation(2)).await.unwrap();
        let candidate = snapshot.insert(binding(&cluster, incarnation(2), 12), path).unwrap();
        let mut invalid: serde_json::Value = serde_json::from_slice(&candidate.bytes).unwrap();
        invalid["key"] = serde_json::to_value(incarnation(1)).unwrap();
        commit(&a, duplicated, 2, 2, serde_json::to_vec(&invalid).unwrap().into()).await;
        let fault = RootStream::connect(a.clone(), duplicated, genesis).await.err().unwrap();
        assert_eq!(fault.code, "rtdb/root-binding");
        assert!(fault.message.as_deref().is_some_and(|message| message.contains("bound twice")), "{fault:?}");

        let genesis = testing::genesis(&cluster, 20);
        let forged = genesis.stream_id();
        a.create(genesis.clone()).await.unwrap();
        let valid = Snapshot::default().insert(binding(&cluster, incarnation(2), 21), Default::default()).unwrap();
        let mut invalid: serde_json::Value = serde_json::from_slice(&valid.bytes).unwrap();
        invalid["stream"] = serde_json::to_value(rtdb_stream_journal::text::stream_to_text(StreamId(valid.binding.stream.0 ^ 1))).unwrap();
        commit(&a, forged, 1, 1, serde_json::to_vec(&invalid).unwrap().into()).await;
        let fault = RootStream::connect(a.clone(), forged, genesis).await.err().unwrap();
        assert_eq!(fault.code, "rtdb/root-binding");

        // Records that are not bindings, and a root that is not its genesis.
        let genesis = testing::genesis(&cluster, 30);
        let garbled = genesis.stream_id();
        a.create(genesis.clone()).await.unwrap();
        commit(&a, garbled, 1, 1, Bytes::from_static(b"not json")).await;
        assert_eq!(RootStream::connect(a.clone(), garbled, genesis).await.err().unwrap().code, "rtdb/root-binding");
        let wrong = RootStream::connect(a.clone(), StreamId(5), testing::genesis(&cluster, 31)).await.err().unwrap();
        assert_eq!(wrong.code, "rtdb/root-binding");
    }
}
