use std::sync::Arc;

use bytes::Bytes;
use ring::digest::{SHA256, digest};
use rtdb_format::keys::PhysicalObjectName;
use rtdb_reclaim::{Digest, Edge, Edges, Incarnation, Position};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectPublication, Result};

use crate::{ObjectStore, allocation::ObjectAllocator};

use super::ledger::{CasOutcome, ReclamationLedger};

/// Writes fresh allocation names within one producer incarnation.
pub struct AllocationWriter {
    names: ObjectAllocator,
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

/// The immutable address and digest of the bytes before storage encryption.
/// The optional provider publication is returned to the caller for its history record.
#[derive(Debug)]
pub struct StoredAllocation {
    pub name: PhysicalObjectName,
    pub digest: Digest,
    pub revision: u64,
    pub publication: Option<PhysicalObjectPublication>,
}

impl AllocationWriter {
    /// The ledger and object store must belong to the same database residence.
    pub fn new(ledger: Arc<ReclamationLedger>, objects: Arc<dyn ObjectStore>) -> Self {
        Self {
            names: ObjectAllocator::fresh(),
            ledger,
            objects,
        }
    }

    /// Identifies this producer to the owner that tracks session expiry.
    pub fn producer(&self) -> Incarnation {
        Incarnation(self.names.incarnation().as_u128())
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
        let name = self.names.allocate()?;
        let digest: Digest = digest(&SHA256, &bytes)
            .as_ref()
            .try_into()
            .expect("SHA-256 digest width");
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
