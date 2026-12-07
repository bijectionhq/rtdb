//! A database's token keys and authority under which its claims are signed and verified.

use std::sync::Arc;

use rtdb_unit_store::crypt::{database_keys::DatabaseKeys, token_keys::StoredTokenKeys, tokens::TokenAuthority};
use rtdb_value::error::Result;

/// Passive: completes every call on the caller's coroutine.
pub(super) struct Custody {
    keys: Arc<StoredTokenKeys>,
    tokens: TokenAuthority,
}

impl Custody {
    pub(super) fn new(keys: Arc<StoredTokenKeys>, tokens: TokenAuthority) -> Self {
        Self { keys, tokens }
    }

    /// Creates the database's token keys under `service`; idempotent.
    pub(super) async fn create_keys(&self, service: &DatabaseKeys) -> Result<()> {
        self.keys.install(service, 1).await.map(|_| ())
    }

    pub(super) fn tokens(&self) -> &TokenAuthority { &self.tokens }
}
