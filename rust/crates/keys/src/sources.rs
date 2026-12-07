//! Typed [`rtdb_seal::KeySource`] markers owned by the key crate (Pass L §3.4).
//!
//! Each purpose declares its own key-source type with a distinct domain separator so a
//! [`rtdb_seal::Sealed<S>`] of one purpose can never be opened under another.

use rtdb_seal::KeySource;

/// Outer `Record(Random)` layer of log frames, derived from a database's generation series.
pub struct DatabaseLogKey;

impl KeySource for DatabaseLogKey {
    const DOMAIN: &'static str = "rtdb/keys/database-log/v1";
}

/// Reclaim value sealed under a database's generation series.
pub struct DatabaseReclaimKey;

impl KeySource for DatabaseReclaimKey {
    const DOMAIN: &'static str = "rtdb/keys/database-reclaim/v1";
}

/// Token keys sealed under a database's generation series.
pub struct TokenKeySource;

impl KeySource for TokenKeySource {
    const DOMAIN: &'static str = "rtdb/keys/token/v1";
}

/// Domain-scoped named secrets stored in [`crate::secret_vault::SecretVault`].
pub struct SecretVaultKey;

impl KeySource for SecretVaultKey {
    const DOMAIN: &'static str = "rtdb/keys/secret-vault/v1";
}

/// Per-page unit encryption keys derived from a publication keyring leaf.
pub struct UnitPageKey;

impl KeySource for UnitPageKey {
    const DOMAIN: &'static str = "rtdb/keys/unit-page/v1";
}
