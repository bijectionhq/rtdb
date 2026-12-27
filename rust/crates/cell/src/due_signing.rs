//! The signer custody adapter over the pool's wrapped key generations.

use rtdb_trust::capability::{PoolSigner, SignerCustody};
use rtdb_keys::due_signing::DueSigningKeys;
use rtdb_value::error::{Anomaly, Result};

#[path = "due_signing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_signing_step;

use due_signing_step::{Told, told};

/// The signer custody carried by a hosted pool's key-home providers.
pub struct DueSigningCustody {
    keys: DueSigningKeys,
}

impl DueSigningCustody {
    pub fn new(keys: DueSigningKeys) -> Self {
        Self { keys }
    }
}

impl SignerCustody for DueSigningCustody {
    async fn stage(&self, version: u64) -> Result<PoolSigner> {
        self.keys.stage(version).await.map(|key| PoolSigner::new(version, key.as_bytes())).map_err(unavailable)
    }

    async fn open(&self, version: u64) -> Result<PoolSigner> {
        self.keys.open(version).await.map(|key| PoolSigner::new(version, key.as_bytes())).map_err(unavailable)
    }
}

/// A key-home storage denial stays the definite typed storage refusal; anything else leaves the trust roots unavailable.
fn unavailable(error: keyhome::Error) -> Anomaly {
    match told(denial(error)) {
        Told::Denied((operation, object)) => rtdb_log::storage_denied(operation, object),
        Told::Unavailable => Anomaly::from_code(rtdb_trust::errors::GRANT_ROOTS, "Pool grant trust roots are unavailable"),
    }
}

/// The operation that storage denied, and the object it was for.
fn denial(error: keyhome::Error) -> Option<(logkeeper_contract::ObjectOperation, String)> {
    match error {
        keyhome::Error::Denied { operation, object } => Some((rtdb_keys::register_media::object_operation(operation), object)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::Retry;

    use super::*;

    #[test]
    fn a_denied_signer_key_read_is_a_definite_storage_denial() {
        let denied = unavailable(keyhome::Error::Denied { operation: keyhome::KeyOperation::Get, object: "due/v1".into() });
        assert_eq!(denied.code, rtdb_blob::error::PERMISSION_DENIED);
        assert_eq!(denied.retry(), Retry::Never);
        assert_eq!(unavailable(keyhome::Error::Busy("throttled".into())).code, rtdb_trust::errors::GRANT_ROOTS);
    }
}
