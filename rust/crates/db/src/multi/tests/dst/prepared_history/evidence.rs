use std::sync::Arc;

use std::{
    collections::BTreeMap,
    env, fs,
    ops::Range,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use bytes::Bytes;
use rtdb_lineage::SignedApplicationCut;
use rtdb_storage::{ObjectObservation, Result};
use rtdb_store::{LocalStore, ObjectKey, ObjectStore, StoredObject};
use rtdb_stream_journal::Lsn;
use rtdb_types::dst_trace;
use serde::Serialize;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Mode {
    LocalPrepared,
    ReducedCore,
    MissingPrerequisite,
}

#[derive(Serialize)]
pub(super) struct Observation {
    pub mode: Mode,
    pub verdict: &'static str,
    pub eligible_keepers: Vec<String>,
    pub required: Vec<String>,
    pub missing: Vec<String>,
    pub work: BTreeMap<&'static str, u64>,
    pub observed_object_bytes: u64,
    pub milestones: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal_code: Option<&'static str>,
}

#[derive(Serialize)]
struct Cut {
    position: u64,
    root_sha256: String,
}

#[derive(Serialize)]
pub(super) struct RecoveryRecord {
    schema_version: u8,
    owner: &'static str,
    seed: u64,
    stream_id: String,
    journal_id: String,
    incarnation: String,
    cut: Cut,
    retained_floor: u64,
    prepared_through: u64,
    stopped_keeper_slot: Option<usize>,
    signed_archive: String,
    signed_archive_sha256: String,
    trust_anchor: String,
    trust_anchor_sha256: String,
    pub observations: Vec<Observation>,
}

impl RecoveryRecord {
    pub(super) fn new(
        seed: u64,
        cut: SignedApplicationCut,
        floor: Lsn,
        prepared: Lsn,
        stopped: Option<usize>,
        archive: &[u8],
        anchor: &[u8],
    ) -> Self {
        Self {
            schema_version: 1,
            owner: "rtdb",
            seed,
            stream_id: format!("{:032x}", cut.stream.0),
            journal_id: cut.journal.to_string(),
            incarnation: super::DATABASE.simple().to_string(),
            cut: Cut { position: cut.through.0, root_sha256: dst_trace::hex(&cut.root) },
            retained_floor: floor.0,
            prepared_through: prepared.0,
            stopped_keeper_slot: stopped,
            signed_archive: format!("rtdb-prepared-history-{seed}.archive"),
            signed_archive_sha256: dst_trace::digest(archive),
            trust_anchor: format!("rtdb-prepared-history-{seed}.anchor"),
            trust_anchor_sha256: dst_trace::digest(anchor),
            observations: Vec::new(),
        }
    }

    pub(super) fn journal_requirements(&self) -> Vec<String> {
        vec![
            format!("journal-cut:{}:{}:{}", self.stream_id, self.cut.position, self.cut.root_sha256),
            format!("source-generation:{}:1", self.incarnation),
        ]
    }

    pub(super) fn write(&self) {
        if self.observations.is_empty() {
            return;
        }
        let Some(directory) = env::var_os("RTDB_DST_ARTIFACTS") else { return };
        let directory = Path::new(&directory);
        fs::create_dir_all(directory).unwrap();
        let name = format!("rtdb-prepared-history-{}.recovery.json", self.seed);
        fs::write(directory.join(name), serde_json::to_vec_pretty(self).unwrap()).unwrap();
    }
}

pub(super) struct ObjectReads {
    store: Arc<LocalStore>,
    checkpoint: Option<ObjectKey>,
    reads: AtomicU64,
    bytes: AtomicU64,
    checkpoint_reads: AtomicU64,
}

impl ObjectReads {
    pub(super) fn new(store: Arc<LocalStore>, checkpoint: Option<ObjectKey>) -> Self {
        Self { store, checkpoint, reads: 0.into(), bytes: 0.into(), checkpoint_reads: 0.into() }
    }

    fn attempted(&self, key: &ObjectKey) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.checkpoint.as_ref() == Some(key) {
            self.checkpoint_reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn read_bytes(&self, bytes: &Bytes) {
        self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
    }

    pub(super) fn work(&self) -> BTreeMap<&'static str, u64> {
        BTreeMap::from([
            ("checkpoint_fetches", self.checkpoint_reads.load(Ordering::Relaxed)),
            ("object_read_calls", self.reads.load(Ordering::Relaxed)),
        ])
    }

    pub(super) fn observed_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl ObjectStore for ObjectReads {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        self.store.head(key).await
    }

    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        self.store.head_fresh(key).await
    }

    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> {
        self.store.observe_head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        self.attempted(key);
        let bytes = self.store.get(key).await?;
        self.read_bytes(&bytes);
        Ok(bytes)
    }

    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        self.attempted(key);
        let bytes = self.store.get_fresh(key).await?;
        self.read_bytes(&bytes);
        Ok(bytes)
    }

    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        self.attempted(key);
        let bytes = self.store.get_fresh_exact(key, length).await?;
        self.read_bytes(&bytes);
        Ok(bytes)
    }

    async fn observe_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<ObjectObservation<Bytes>> {
        self.attempted(key);
        let observed = self.store.observe_fresh_exact(key, length).await?;
        self.read_bytes(&observed.value);
        Ok(observed)
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        self.attempted(key);
        let bytes = self.store.get_range(key, range).await?;
        self.read_bytes(&bytes);
        Ok(bytes)
    }

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        self.store.put(key, bytes).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        self.store.put_file(key, source).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        self.store.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.store.delete(key).await
    }
}
