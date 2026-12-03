use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use bytes::Bytes;
use ring::digest::{SHA256, digest};
use rtdb_format::{keys::PhysicalObjectName, log::proto::publication};
use rtdb_reclaim::{Digest, Edge, Edges, Incarnation, Position};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectPublication, Result};

use crate::{Error, ObjectStore, allocation::ObjectAllocator};

use super::{
    ledger::{CasOutcome, ReclamationLedger},
    names::legacy_incarnation,
};

/// Writes fresh allocation names within one producer incarnation.
pub struct AllocationWriter {
    names: Arc<ObjectAllocator>,
    ledger: Arc<ReclamationLedger>,
    objects: Arc<dyn ObjectStore>,
}

/// A durable allocation that admits one create-only provider call.
pub struct ReservedAllocation {
    name: PhysicalObjectName,
}

impl ReservedAllocation {
    pub fn name(&self) -> PhysicalObjectName {
        self.name
    }
}

/// A completed output in the writer's private temporary directory.
#[derive(Clone, Copy)]
pub struct CompletedFile<'a> {
    pub path: &'a Path,
    pub length: u64,
}

/// The immutable address and digest of the bytes before storage encryption.
/// The optional provider publication is returned to the caller for its history record.
#[derive(Debug)]
pub struct StoredAllocation {
    pub name: PhysicalObjectName,
    pub digest: Digest,
    pub length: u64,
    pub revision: u64,
    pub publication: Option<PhysicalObjectPublication>,
}

impl StoredAllocation {
    /// Encodes the name, length and digest verified by the allocation writer.
    pub fn publication_object(&self) -> publication::PhysicalObject {
        let name = self.name.history_name();
        publication::PhysicalObject { sealed: None,
            name: Some(publication::ObjectName {
                incarnation: Some(name.incarnation.0.to_vec()),
                sequence: Some(name.seq),
            }),
            sha256: Some(self.digest.to_vec()),
            length: Some(self.length),
            version: self.publication.clone().map(Into::into),
        }
    }
}

impl AllocationWriter {
    /// The ledger and object store must belong to the same database residence.
    pub fn new(ledger: Arc<ReclamationLedger>, objects: Arc<dyn ObjectStore>) -> Self {
        Self::for_registered_names(ledger, objects, Arc::new(ObjectAllocator::fresh()))
    }

    pub(super) fn for_registered_names(
        ledger: Arc<ReclamationLedger>,
        objects: Arc<dyn ObjectStore>,
        names: Arc<ObjectAllocator>,
    ) -> Self {
        Self {
            names,
            ledger,
            objects,
        }
    }

    /// Identifies this producer to the owner that tracks session expiry.
    pub fn producer(&self) -> Incarnation {
        legacy_incarnation(self.names.incarnation())
    }

    /// Records the allocation and its authenticated children before any provider write.
    /// The caller supplies the edge snapshot at `head` and the complete direct edges of these bytes.
    /// A failed provider write leaves its allocation for retirement after the producer drains.
    pub async fn put_at(
        &self,
        head: Position,
        edges: &(dyn Edges + Sync),
        children: &[Edge],
        bytes: Bytes,
    ) -> Result<StoredAllocation> {
        let digest = content_digest(&bytes);
        self.put_bound_at(head, edges, children, bytes, digest)
            .await
    }

    /// Publishes an exact-length snapshot of the completed file under a fresh allocation.
    /// The caller reserves space for the captured file in the output directory.
    pub async fn put_file_at(
        &self,
        head: Position,
        edges: &(dyn Edges + Sync),
        children: &[Edge],
        file: CompletedFile<'_>,
    ) -> Result<StoredAllocation> {
        let path = file.path.to_path_buf();
        let length = file.length;
        let (bytes, digest) = tokio::task::spawn_blocking(move || {
            let bytes = snapshot_file(&path, length)?;
            let digest = content_digest(&bytes);
            Ok::<_, Anomaly>((bytes, digest))
        })
        .await
        .map_err(|error| {
            Anomaly::fault("rtdb.storage/allocation-file-worker", error.to_string())
        })??;
        self.put_bound_at(head, edges, children, bytes, digest)
            .await
    }

    async fn put_bound_at(
        &self,
        head: Position,
        edges: &(dyn Edges + Sync),
        children: &[Edge],
        bytes: Bytes,
        digest: Digest,
    ) -> Result<StoredAllocation> {
        let name = self.names.allocate()?;
        let length = bytes.len() as u64;
        let revision = loop {
            let snapshot = self.ledger.read().await?;
            if snapshot.state().head() != head {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.storage/reclaim-allocation-head",
                    "The allocation requires an edge snapshot at the ledger head",
                ));
            }
            match snapshot
                .register_allocation(name, digest, children, edges)
                .await?
            {
                CasOutcome::Committed { revision } => break revision,
                CasOutcome::Conflict => continue,
            }
        };
        let publication = self
            .objects
            .create_allocated(ReservedAllocation { name }, bytes)
            .await?;
        Ok(StoredAllocation {
            name,
            digest,
            length,
            revision,
            publication,
        })
    }

    /// Releases the producer's hold after its reference applies in history or the abandoned write drains.
    pub async fn release(&self, allocation: &StoredAllocation) -> Result<()> {
        loop {
            let snapshot = self.ledger.read().await?;
            if snapshot
                .release_allocation(self.producer(), allocation.name)
                .await?
            {
                return Ok(());
            }
        }
    }
}

fn content_digest(bytes: &[u8]) -> Digest {
    digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 digest width")
}

fn snapshot_file(path: &Path, length: u64) -> Result<Bytes> {
    let mut source = File::open(path).map_err(|error| Error::io(path, error))?;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut snapshot =
        tempfile::tempfile_in(directory).map_err(|error| Error::io(directory, error))?;
    let copied = io::copy(&mut source.by_ref().take(length), &mut snapshot)
        .map_err(|error| Error::io(path, error))?;
    let mut extra = [0];
    if copied != length
        || source
            .read(&mut extra)
            .map_err(|error| Error::io(path, error))?
            != 0
    {
        return Err(Anomaly::fault(
            "rtdb.storage/allocation-file-length",
            "The completed file length differs from its recorded length",
        ));
    }
    if length == 0 {
        return Ok(Bytes::new());
    }
    // SAFETY: this anonymous snapshot has no other writer and this handle only maps it before closing.
    let map = unsafe { memmap2::Mmap::map(&snapshot) }.map_err(|error| Error::io(path, error))?;
    Ok(Bytes::from_owner(map))
}
