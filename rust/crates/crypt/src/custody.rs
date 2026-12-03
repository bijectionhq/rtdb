use std::sync::Arc;

use rtdb_types::{Anomaly, Result, kernel::Incarnation};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Context, Destroyed, DestructionGrant, KeyService, Plaintext, SealedRecord, ServiceGeneration,
    condemned_generation, erased_under_view, open_in_generation, record_key_failure,
    seal_with_service,
};

/// Each database incarnation has independent custody of every group key.
/// A group's key is its own P5 generation, so destroying it erases that group alone.
#[derive(Clone)]
pub struct CustodyVault {
    incarnation: Uuid,
    domain: Incarnation,
    keys: Arc<dyn KeyService>,
}

impl CustodyVault {
    /// `domain` is the key domain under which the incarnation's custody generations are named.
    pub fn new(incarnation: Uuid, keys: Arc<dyn KeyService>, domain: Incarnation) -> Self {
        Self {
            incarnation,
            domain,
            keys,
        }
    }

    pub async fn create(&self, group: [u8; 16]) -> Result<()> {
        self.keys.create(self.generation(group)).await
    }

    pub async fn seal(&self, group: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
        seal_with_service(
            self.keys.as_ref(),
            self.generation(group),
            Context::CustodyValue { binding },
            payload,
        )
        .await
        .map(SealedRecord::into_bytes)
    }

    pub async fn open(&self, group: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Plaintext> {
        open_in_generation(
            self.keys.as_ref(),
            self.generation(group),
            Context::CustodyValue { binding },
            envelope,
        )
        .await
        .map_err(record_key_failure)
    }

    /// Fails with `erased_under_view` once the group's generation is destroyed.
    pub async fn check_readable(&self, group: [u8; 16]) -> Result<()> {
        if self.keys.destroyed(self.generation(group)).await? {
            return Err(erased_under_view());
        }
        Ok(())
    }

    /// Destroys the group's generation. The grant must condemn exactly that generation.
    pub async fn destroy(&self, group: [u8; 16], grant: &DestructionGrant) -> Result<Destroyed> {
        if condemned_generation(grant) != self.generation(group) {
            return Err(Anomaly::incorrect(
                "rtdb.crypt/custody-grant",
                "The destruction grant does not condemn this custody group's generation",
            ));
        }
        self.keys.destroy(grant).await
    }

    /// The P5 generation that holds `group`'s key.
    pub fn generation(&self, group: [u8; 16]) -> ServiceGeneration {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/v2/custody-group\0");
        digest.update(self.domain.0);
        digest.update(self.incarnation.as_bytes());
        digest.update(group);
        ServiceGeneration {
            domain: Incarnation(digest.finalize().into()),
            generation: 0,
        }
    }
}
