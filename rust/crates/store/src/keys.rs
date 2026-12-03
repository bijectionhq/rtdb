use std::sync::Arc;

use rtdb_crypt::{
    Context, Destroyed, DestructionGrant, KeyService, ServicePlaintext, condemned_generation, open_with_service,
    seal_with_service,
};
use rtdb_types::{
    Anomaly, AnomalyCategory, Result,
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

    /// Refuses `rtdb/unit-unreadable` (`Fault`) once the envelope's generation has been destroyed.
    pub async fn open(&self, context: Context, envelope: &[u8]) -> Result<ServicePlaintext> {
        open_with_service(self.service.as_ref(), self.domain, context, envelope).await.map_err(|error| {
            if error.code != "rtdb.crypt/generation-destroyed" { return error; }
            Anomaly::new(AnomalyCategory::Fault, "rtdb/unit-unreadable", "The record's key generation has been destroyed")
        })
    }

    pub fn sealed_size_bound(&self, plaintext_bytes: usize) -> Option<usize> {
        rtdb_crypt::sealed_service_record_size_bound(self.service.as_ref(), plaintext_bytes)
    }

    pub async fn destroyed(&self, generation: u64) -> Result<bool> {
        self.service.destroyed(self.name(generation)).await
    }

    /// Destroys the generation `grant` condemns, which must be one of this database's.
    pub async fn destroy(&self, grant: &DestructionGrant) -> Result<Destroyed> {
        if condemned_generation(grant).domain != self.domain {
            return Err(Anomaly::incorrect("rtdb.store/key-grant", "The destruction grant condemns another database's generation"));
        }
        self.service.destroy(grant).await
    }
}
