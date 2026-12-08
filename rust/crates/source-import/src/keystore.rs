//! Offline JKS / PKCS12 / PEM keystore translation into `rtdb-outbound` `TrustAnchors` and
//! `ClientIdentity` and into PEM key material for `rtdb_tls::pem::identity` via
//! [`crate::java_keystore::KeyStore`] (Pass F §3.5 / Pass H).

use std::fmt;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_outbound::{ClientIdentity, TrustAnchors};
use rtdb_value::error::Anomaly;
use zeroize::Zeroizing;

use crate::java_keystore::{self, KeyStore, StoreFormat, StoreUse};

/// Exported PEM certificate chain (leaf first) and unencrypted PKCS#8 PEM private key,
/// accepted directly by `rtdb_tls::pem::identity` and `server.ssl.{certificate,privateKey}`.
#[derive(Clone, PartialEq, Eq)]
pub struct ExportedPemIdentity {
    pub certificate_chain_pem: Vec<u8>,
    pub private_key_pem: Zeroizing<Vec<u8>>,
    pub certificate_count: usize,
}

impl fmt::Debug for ExportedPemIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExportedPemIdentity")
            .field("certificate_chain_pem_bytes", &self.certificate_chain_pem.len())
            .field("private_key_pem", &"<redacted>")
            .field("certificate_count", &self.certificate_count)
            .finish()
    }
}

/// Exported PEM bundle of trusted X.509 certificates from a Java keystore or truststore.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportedPemTruststore {
    pub certificates_pem: Vec<u8>,
    pub certificate_count: usize,
}

/// Exports one private-key identity from a keystore into a leaf-first PEM certificate chain
/// and an unencrypted PKCS#8 PEM private key.
///
/// When `alias` is `Some`, selects the identity with that exact UTF-16 alias; otherwise selects
/// the first identity in Java store enumeration order.
///
/// - Errors: `rtdb.source-import/invalid-keystore` when the store is malformed, the password is
///   wrong, no usable private-key identity exists, or the requested alias is absent.
pub fn export_keystore_identity_pem(
    bytes: &[u8],
    format: StoreFormat,
    store_password: Option<&str>,
    key_password: Option<&str>,
    alias: Option<&str>,
) -> rtdb_value::error::Result<ExportedPemIdentity> {
    let store = decode_store(bytes, format, StoreUse::Identity, store_password, key_password)?;
    let identity = match alias {
        Some(target) => {
            let target_utf16: Vec<u16> = target.encode_utf16().collect();
            store
                .identities()
                .iter()
                .find(|entry| entry.alias() == Some(target_utf16.as_slice()))
                .ok_or_else(|| {
                    Anomaly::incorrect(
                        "rtdb.source-import/invalid-keystore",
                        format!("Keystore contains no private-key identity with alias {target:?}"),
                    )
                })?
        }
        None => store.identities().first().ok_or_else(|| {
            Anomaly::incorrect(
                "rtdb.source-import/invalid-keystore",
                "Keystore contains no private-key identity",
            )
        })?,
    };
    let mut certificate_chain_pem = Vec::new();
    for certificate in identity.certificates() {
        java_keystore::pem_block(&mut certificate_chain_pem, "CERTIFICATE", certificate);
    }
    let mut private_key_pem = Zeroizing::new(Vec::new());
    java_keystore::pem_block(&mut private_key_pem, "PRIVATE KEY", identity.private_key_pkcs8());
    Ok(ExportedPemIdentity {
        certificate_chain_pem,
        private_key_pem,
        certificate_count: identity.certificates().len(),
    })
}

/// Exports trusted X.509 certificates from a keystore or truststore into a PEM bundle.
///
/// - Errors: `rtdb.source-import/invalid-keystore` when the store is malformed, the password is
///   wrong, or the store contains no trusted certificates.
pub fn export_truststore_pem(
    bytes: &[u8],
    format: StoreFormat,
    store_password: Option<&str>,
) -> rtdb_value::error::Result<ExportedPemTruststore> {
    let store = decode_store(bytes, format, StoreUse::Trust, store_password, None)?;
    let trusted = store.trusted_certificates();
    if trusted.is_empty() {
        return Err(Anomaly::incorrect(
            "rtdb.source-import/invalid-keystore",
            "Truststore contains no trusted certificates",
        ));
    }
    let mut certificates_pem = Vec::new();
    for certificate in trusted {
        java_keystore::pem_block(&mut certificates_pem, "CERTIFICATE", certificate);
    }
    Ok(ExportedPemTruststore {
        certificates_pem,
        certificate_count: trusted.len(),
    })
}

fn decode_store(
    bytes: &[u8],
    format: StoreFormat,
    usage: StoreUse,
    store_password: Option<&str>,
    key_password: Option<&str>,
) -> rtdb_value::error::Result<KeyStore> {
    let bound = KeyStore::allocation_bound_with_passwords(bytes.len(), store_password, key_password)?;
    let budget = Arc::new(MemoryBudget::new(bound.saturating_mul(2).max(1024 * 1024)));
    let reservation = budget.reserve(bound)?;
    KeyStore::decode(bytes, format, usage, store_password, key_password, reservation)
}

/// Imports trusted root certificates from a Java JKS/PKCS12 or PEM truststore into pinned DER
/// [`TrustAnchors`].
pub fn import_truststore(
    bytes: &[u8],
    format: StoreFormat,
    store_password: Option<&str>,
) -> Result<TrustAnchors, String> {
    let store = decode_store(bytes, format, StoreUse::Trust, store_password, None)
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
    let store = decode_store(bytes, format, StoreUse::Identity, store_password, key_password)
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
