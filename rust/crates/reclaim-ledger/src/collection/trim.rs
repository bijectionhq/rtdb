//! A trim requires a registered root, fresh bytes, and the backend's cursor for those bytes.
use bytes::Bytes;
use rtdb_log::{DurableRoot, LogCursor, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{CollectionRecords, basis::TrimEvidence};

#[async_trait::async_trait]
pub trait RootReadBack: Send + Sync {
    /// Read directly from storage and validate ownership and position before returning bytes.
    async fn read_back(&self, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Option<Bytes>>;
}

pub struct TrimBasis(DurableRoot);

impl TrimBasis {
    pub fn cursor(&self) -> &LogCursor { self.0.cursor() }
    pub fn digest(&self) -> [u8; 32] { self.0.digest() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrimRefusal { Unregistered, Unnamed }

impl CollectionRecords<'_> {
    pub async fn trim_basis(
        &self, log: &dyn RtdbLog, evidence: TrimEvidence, roots: &dyn RootReadBack,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        let id = evidence.checkpoint().cursor().database();
        let register = self.read_root_register(id.uuid()).await?;
        let Some(selected) = register.and_then(|register| register.select(evidence)) else {
            return Ok(Err(TrimRefusal::Unregistered));
        };
        let root = selected.checkpoint();
        let bytes = roots.read_back(id.uuid(), root.cursor().through(), root.digest()).await?;
        if !bytes.is_some_and(|image| root.matches(&image)) {
            return Err(Anomaly::from_code(crate::errors::ROOT_REGISTRY, "The registered root could not be read back intact"));
        }
        let installed = log.durable_root(id).await.map_err(StorageRefusal::anomaly)?;
        let named = super::basis::installed_step(installed.as_ref() == Some(root), selected);
        Ok(named.map(|held| TrimBasis(held.into_root())).ok_or(TrimRefusal::Unnamed))
    }
}
