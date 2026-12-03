use std::sync::Arc;

use async_trait::async_trait;
use rtdb_crypt::{
    Context, DataKey, Generation, KeyFailure, KeyService, Kms, ServicePlaintext, open_with_service,
    seal_with_service,
};
use rtdb_types::{
    Anomaly, Result,
    kernel::{Incarnation, KeyName},
};
use uuid::Uuid;

/// One database's generations in its domain's key service: generation `n` is `KeyName { domain, generation: n }`.
#[derive(Clone)]
pub struct DatabaseKeys {
    service: Arc<dyn KeyService>,
    database: Uuid,
    domain: Incarnation,
}

impl DatabaseKeys {
    pub fn new(service: Arc<dyn KeyService>, database: Uuid, domain: Incarnation) -> Self {
        Self { service, database, domain }
    }

    pub fn service(&self) -> &Arc<dyn KeyService> {
        &self.service
    }

    pub fn database(&self) -> Uuid {
        self.database
    }

    pub fn domain(&self) -> Incarnation {
        self.domain
    }

    pub fn name(&self, generation: u64) -> KeyName {
        KeyName { domain: self.domain, generation }
    }

    pub async fn create(&self, generation: u64) -> Result<()> {
        self.service.create(self.name(generation)).await
    }

    /// Seal once and keep the returned bytes for retries of the same append or put.
    pub async fn seal(&self, generation: u64, context: Context, plaintext: &[u8]) -> Result<Vec<u8>> {
        Ok(seal_with_service(self.service.as_ref(), self.name(generation), context, plaintext).await?.into_bytes())
    }

    pub async fn open(&self, context: Context, envelope: &[u8]) -> Result<ServicePlaintext> {
        open_with_service(self.service.as_ref(), self.domain, context, envelope).await
    }

    pub fn sealed_size_bound(&self, plaintext_bytes: usize) -> Option<usize> {
        rtdb_crypt::sealed_service_record_size_bound(self.service.as_ref(), plaintext_bytes)
    }

    fn generation(&self, generation: Generation) -> Result<KeyName> {
        if generation.database != self.database {
            return Err(Anomaly::fault("rtdb.store/key-database", "The generation names another database"));
        }
        Ok(self.name(generation.number))
    }
}

/// The token authority still speaks `Kms`. A key service has no deadline-armed retirement, and destroys only
/// under a reclamation grant, so retirement and destruction refuse here.
#[async_trait]
impl Kms for DatabaseKeys {
    fn max_wrapped_key_bytes(&self) -> Option<usize> {
        self.service.max_wrapped_key_bytes()
    }

    async fn generation_destroyed(&self, generation: Generation) -> Result<bool> {
        self.service.destroyed(self.generation(generation)?).await
    }

    async fn create(&self, generation: Generation) -> Result<()> {
        self.service.create(self.generation(generation)?).await
    }

    async fn wrap(&self, generation: Generation, key: &DataKey, context: &[u8]) -> Result<Vec<u8>> {
        self.service.wrap(self.generation(generation)?, key, context).await
    }

    async fn unwrap(&self, generation: Generation, wrapped: &[u8], context: &[u8]) -> Result<DataKey> {
        self.service.unwrap(self.generation(generation)?, wrapped, context).await.map_err(Anomaly::from)
    }

    async fn retire(&self, _generation: Generation, _unreadable_by: i64) -> Result<()> {
        Err(retirement_unsupported())
    }

    async fn check_readable(&self, generation: Generation) -> Result<()> {
        if self.service.destroyed(self.generation(generation)?).await? {
            return Err(KeyFailure::Destroyed.into());
        }
        Ok(())
    }

    async fn destroy(&self, _generation: Generation) -> Result<()> {
        Err(retirement_unsupported())
    }
}

pub fn retirement_unsupported() -> Anomaly {
    Anomaly::unsupported(
        "rtdb.store/key-retirement-unsupported",
        "A key service retires a generation only under a reclamation grant",
    )
}
