//! A database's custody: the token keys and authority its claims are signed and verified under, whether its rows are
//! held under custody groups, and how far the key home was last found to owe it no key destroy.

use std::sync::{Arc, Mutex, PoisonError};

use rtdb_unit_store::crypt::{database_keys::DatabaseKeys, token_keys::StoredTokenKeys, tokens::TokenAuthority};
use rtdb_value::{error::Result, position::WireBasis as Basis};

/// Passive: completes every call on the caller's coroutine. `settled` is a memo the writer writes and its reclaim
/// pass reads, with nobody waiting on it.
pub(super) struct Custody {
    keys: Arc<StoredTokenKeys>,
    tokens: TokenAuthority,
    rows: bool,
    /// The fold's newest custody revocation through which the key home was found to hold no key this database owes
    /// destroying: a memo of the fold, valid only while it equals the fold's own (`revocation_owed`).
    settled: Mutex<Option<Basis>>,
}

impl Custody {
    pub(super) fn new(keys: Arc<StoredTokenKeys>, tokens: TokenAuthority) -> Self {
        Self { keys, tokens, rows: false, settled: Mutex::new(None) }
    }

    /// Creates the database's token keys under `service`; idempotent.
    pub(super) async fn create_keys(&self, service: &DatabaseKeys) -> Result<()> {
        self.keys.install(service, 1).await.map(|_| ())
    }

    pub(super) fn tokens(&self) -> &TokenAuthority { &self.tokens }

    pub(super) fn hold_rows(&mut self) { self.rows = true; }

    pub(super) fn holds_rows(&self) -> bool { self.rows }

    pub(super) fn settled(&self) -> Option<Basis> {
        *self.settled.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn settle(&self, through: Option<Basis>) {
        *self.settled.lock().unwrap_or_else(PoisonError::into_inner) = through;
    }
}
