//! The host's signer custody adapter over the pool's wrapped key generations.

use rtdb_trust::capability::{PoolSigner, SignerCustody};
use rtdb_unit_store::crypt::due_signing::DueSigningKeys;
use rtdb_value::error::{Anomaly, Result};

/// The signer custody carried by a hosted pool's key-home providers.
pub struct DueSigningCustody {
    keys: DueSigningKeys,
}

impl DueSigningCustody {
    pub(crate) fn new(keys: DueSigningKeys) -> Self {
        Self { keys }
    }
}

impl SignerCustody for DueSigningCustody {
    async fn stage(&self, version: u64) -> Result<PoolSigner> {
        self.keys.stage(version).await.map_err(unavailable)
    }

    async fn open(&self, version: u64) -> Result<PoolSigner> {
        self.keys.open(version).await.map_err(unavailable)
    }
}

fn unavailable(_: keyhome::Error) -> Anomaly {
    Anomaly::from_code(rtdb_trust::errors::GRANT_ROOTS, "Pool grant trust roots are unavailable")
}
