//! The signer custody adapter over the pool's wrapped key generations.

use rtdb_crypto::evidence::{PoolSigner, SignerCustody};
use rtdb_keys::pool_keys::PoolKeys;
use rtdb_keys::keyrings::map_keyhome_error;
use rtdb_value::error::Result;

/// The signer custody carried by a hosted pool's key-home providers.
pub struct DueSigningCustody {
    keys: PoolKeys,
}

impl DueSigningCustody {
    pub fn new(keys: PoolKeys) -> Self {
        Self { keys }
    }
}

impl SignerCustody for DueSigningCustody {
    async fn stage(&self, version: u64) -> Result<PoolSigner> {
        self.keys.stage(version).await.map(|key| PoolSigner::new(version, key.as_bytes()))
            .map_err(|error| map_keyhome_error(format!("pool signing key {version}"), error))
    }

    async fn open(&self, version: u64) -> Result<PoolSigner> {
        self.keys.open(version).await.map(|key| PoolSigner::new(version, key.as_bytes()))
            .map_err(|error| map_keyhome_error(format!("pool signing key {version}"), error))
    }
}
