//! Durable records shared by cell administration and certificate issuance.

pub mod accounts;
mod errors;
mod pool_domain;

pub use pool_domain::{MediaNames, PoolDomainRecord, StorageBinding};

/// Read-only access to complete objects in the register namespace.
/// Check the declared size before reading and the cumulative size as bytes arrive.
/// Only a confirmed missing key returns `None`.
#[async_trait::async_trait]
pub trait IssuerRegisterStore: Send + Sync {
    async fn read(&self, relative_key: &str, valid_size: fn(Option<i64>) -> bool) -> rtdb_value::error::Result<Option<Vec<u8>>>;
}
