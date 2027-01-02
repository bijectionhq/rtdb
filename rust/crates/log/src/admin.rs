//! Scope and operator verification stay on the backend's administrative handle.
use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_domain::names::{CellName, DomainName};
use rtdb_storage_encoding::coord::DatabaseId;

use crate::{DurableRoot, LogCursor, LostCut, MutationError, StorageRefusal, log_address, port::Port, proof::portable};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct SourceId(pub u128);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct StoreId(pub u128);

/// The deployment operator supplies the signed declaration for exactly this store.
/// The operator key stays outside the process.
#[async_trait::async_trait]
pub trait Operator: Send + Sync {
    async fn destruction_signature(
        &self, cell: &CellName, domain: &DomainName, source: SourceId, store: StoreId,
    ) -> Result<[u8; 64], OperatorError>;
}

pub use crate::refusal_step::OperatorError;

/// Canonical operator signing bytes for Logkeeper's StoreDestroyed statement.
/// Logkeeper verifies the signature before it records the declaration.
pub fn destruction_message(cell: &CellName, source: SourceId, store: StoreId) -> Vec<u8> {
    let mut bytes = b"logkeeper/store-destroyed/v1\0".to_vec();
    append_store(&mut bytes, cell, source, store);
    bytes
}

pub(super) fn append_store(bytes: &mut Vec<u8>, cell: &CellName, source: SourceId, store: StoreId) {
    bytes.extend_from_slice(&source.0.to_be_bytes());
    bytes.extend_from_slice(&store.0.to_be_bytes());
    bytes.extend_from_slice(cell.as_str().as_bytes());
}

struct Authority(Arc<dyn Operator>);

impl logkeeper::StoreDestructionAuthority for Authority {
    fn statement<'a>(
        &'a self, cluster: &'a logkeeper::ClusterId, scope: &'a logkeeper::ScopeId,
        keeper: logkeeper::KeeperId, store: logkeeper::StoreIncarnation,
    ) -> BoxFuture<'a, Result<Vec<u8>, logkeeper::Refusal>> {
        Box::pin(async move {
            let cell = log_address::cell(cluster).map_err(|_| logkeeper::Refusal::Unauthorized)?;
            let domain = log_address::domain(scope).map_err(|_| logkeeper::Refusal::Unauthorized)?;
            let signature = self.0.destruction_signature(&cell, &domain, SourceId(keeper.0), StoreId(store.0)).await
                .map_err(crate::refusal_step::operator_refusal)?;
            let mut statement = signature.to_vec();
            append_store(&mut statement, &cell, SourceId(keeper.0), StoreId(store.0));
            Ok(statement)
        })
    }
}

/// Trims and ends logs, which only a member of the pool may do (X-23).
#[derive(Clone)]
pub struct Admin(pub(crate) Port);

impl Admin {
    /// Bind a recovery point without giving up the records it covers.
    pub async fn install_checkpoint(&self, cursor: &LogCursor, digest: [u8; 32]) -> Result<DurableRoot, MutationError> {
        self.0.changing()?.admin().install_checkpoint(&cursor.0, digest).await.map(Into::into).map_err(Into::into)
    }

    /// The caller has recorded the trim. `None` means all outstanding stores
    /// reported erasure in progress. Only a returned root confirms retirement.
    pub async fn advance_trim(&self, cursor: &LogCursor, digest: [u8; 32]) -> Result<Option<DurableRoot>, MutationError> {
        match self.0.changing()?.advance_trim(&cursor.0, digest).await? {
            logkeeper::TrimProgress::Complete(root) => Ok(Some(root.into())),
            logkeeper::TrimProgress::Erasing => Ok(None),
        }
    }

    /// The caller must persist the image before handing over its digest.
    pub async fn trim(&self, cursor: &LogCursor, digest: [u8; 32]) -> Result<DurableRoot, MutationError> {
        self.0.changing()?.trim(&cursor.0, digest).await.map(Into::into).map_err(Into::into)
    }

    pub async fn retire_log(&self, database: DatabaseId) -> Result<(), MutationError> {
        self.0.changing()?.retire_log(log_address::log_id(database.uuid())).await.map_err(Into::into)
    }

    pub async fn erase_scope(&self, domain: &DomainName) -> Result<(), MutationError> {
        self.0.changing()?.erase_scope(&log_address::scope_id(domain)).await.map_err(Into::into)
    }

    pub async fn declare_loss(&self, database: DatabaseId) -> Result<LostCut, MutationError> {
        let lost = self.0.changing()?.declare_loss(log_address::log_id(database.uuid())).await?;
        Ok(LostCut { cursor: LogCursor(lost.through_cursor), proof: portable(lost.proof) })
    }
}

/// The deployment opens this handle with writer credentials for a specific cluster.
pub struct StoreAdmin(pub(crate) logkeeper::Admin);

impl StoreAdmin {
    pub fn with_operator(self, operator: Arc<dyn Operator>) -> Result<Self, StorageRefusal> {
        self.0.with_operator(Arc::new(Authority(operator))).map(Self).map_err(Into::into)
    }

    pub async fn declare_store_destroyed(
        &self, domain: &DomainName, source: SourceId, store: StoreId,
    ) -> Result<(), MutationError> {
        self.0.declare_store_destroyed(
            &log_address::scope_id(domain), logkeeper::KeeperId(source.0), logkeeper::StoreIncarnation(store.0),
        ).await.map_err(Into::into)
    }
}
