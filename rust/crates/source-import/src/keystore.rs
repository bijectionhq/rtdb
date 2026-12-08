//! Offline JKS / PKCS12 / PEM keystore translation into `rtdb-outbound` `TrustAnchors` and
//! `ClientIdentity` via [`crate::java_keystore::KeyStore`] (Pass F §3.5).

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_outbound::{ClientIdentity, TrustAnchors};
use crate::java_keystore::{KeyStore, StoreFormat, StoreUse};
use zeroize::Zeroizing;

/// Imports trusted root certificates from a Java JKS/PKCS12 or PEM truststore into pinned DER
/// [`TrustAnchors`].
pub fn import_truststore(
    bytes: &[u8],
    format: StoreFormat,
    store_password: Option<&str>,
) -> Result<TrustAnchors, String> {
    let bound = KeyStore::allocation_bound_with_passwords(bytes.len(), store_password, None)
        .map_err(|e| e.to_string())?;
    let budget = Arc::new(MemoryBudget::new(bound.saturating_mul(2).max(1024 * 1024)));
    let reservation = budget.reserve(bound).map_err(|e| e.to_string())?;
    let store = KeyStore::decode(bytes, format, StoreUse::Trust, store_password, None, reservation)
        .map_err(|e| e.to_string())?;
    TrustAnchors::new(store.trusted_certificates().to_vec()).map_err(|e| e.to_string())
}

/// Imports a client identity from a Java JKS/PKCS12 or PEM keystore into DER [`ClientIdentity`].
pub fn import_keystore_identity(
    bytes: &[u8],
    format: StoreFormat,
    store_password: Option<&str>,
    key_password: Option<&str>,
) -> Result<ClientIdentity, String> {
    let bound = KeyStore::allocation_bound_with_passwords(bytes.len(), store_password, key_password)
        .map_err(|e| e.to_string())?;
    let budget = Arc::new(MemoryBudget::new(bound.saturating_mul(2).max(1024 * 1024)));
    let reservation = budget.reserve(bound).map_err(|e| e.to_string())?;
    let store = KeyStore::decode(
        bytes,
        format,
        StoreUse::Identity,
        store_password,
        key_password,
        reservation,
    )
    .map_err(|e| e.to_string())?;
    let first = store
        .identities()
        .first()
        .ok_or("Keystore contains no private-key identity")?;
    Ok(ClientIdentity {
        certificate_chain_der: first.certificates().to_vec(),
        private_key_pkcs8_der: Zeroizing::new(first.private_key_pkcs8().to_vec()),
    })
}
