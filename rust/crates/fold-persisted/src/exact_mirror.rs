//! A verified read head and the evidence needed to use it without the writer lock.

use std::sync::{Arc, RwLock};

use logkeeper_contract::Lsn;
use rtdb_log::FreshProbe;
use rtdb_value::{error::Result, coord::Cut as Basis};

use crate::head::HeadState;

/// The committed head and the masks it was built with, swapped whole on each install.
pub struct VerifiedExactState {
    pub database_id: [u8; 16],
    pub head: HeadState,
    pub committed_lsn: Lsn,
    /// The masking evidence captured at the installed head, if the writer read the ledgers.
    pub masking: Option<Arc<dyn ExactMasking>>,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub committed_lsn: Lsn,
    pub probe: FreshProbe,
    masking: Option<Arc<dyn ExactMasking>>,
}

/// Supplies fresh masking evidence for the ledger marks captured with a verified head.
#[async_trait::async_trait]
pub trait ExactMasking: Send + Sync {
    async fn ledgers_unchanged(&self) -> Result<bool>;
}

impl ExactMirrorView {
    /// Whether the masks captured with the head still cover the latest erase and revocation records.
    pub async fn ledgers_unchanged(&self) -> Result<bool> {
        match &self.masking {
            Some(masking) => masking.ledgers_unchanged().await,
            None => Ok(false),
        }
    }
}

/// Passive reader of the latest verified head, shared with the writer that installs it.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    fresh: Option<FreshProbe>,
    snapshot: Arc<RwLock<Option<VerifiedExactState>>>,
}

impl ExactQuorumMirror {
    pub fn new(fresh: Option<FreshProbe>, snapshot: Arc<RwLock<Option<VerifiedExactState>>>) -> Self {
        Self { fresh, snapshot }
    }

    /// The mirrored head, when it covers `basis` and a fresh probe can confirm it.
    /// Its cuts read as the confirmed path's do only while the log holds no masking record past `committed_lsn`.
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let fresh = self.fresh.clone()?;
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.database_id() != state.database_id || basis > state.head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: state.head.clone(),
            committed_lsn: state.committed_lsn,
            probe: fresh,
            masking: state.masking.clone(),
        })
    }
}
