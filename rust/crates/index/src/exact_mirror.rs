//! A verified read head and the evidence needed to use it without the writer lock.

use std::sync::{Arc, RwLock};

use rtdb_fold::erase_mask::LedgerMark;
use rtdb_log::FreshProbe;
use rtdb_storage::ObjectStore;
use rtdb_types::{Result, rtdb_v1::Basis};
use uuid::Uuid;

use rtdb_index_ledger::erase_ledger::{self, MaskingMarks, RevocationMark};

use crate::head::HeadState;

/// The committed head and the masks it was built with, swapped whole on each install.
pub struct VerifiedExactState {
    pub database_id: [u8; 16],
    pub head: HeadState,
    pub committed_head: u64,
    /// The newest entry of each erase ledger of the lineage chain `head` masks; `None` before the first read of them.
    pub ledgers: Option<LedgerMark>,
    /// The newest revocation record of each ancestor `head` masks; `None` before the first read of them.
    pub revocations: Option<RevocationMark>,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub committed_head: u64,
    pub probe: FreshProbe,
    ledgers: Option<LedgerMark>,
    revocations: Option<RevocationMark>,
    listing: LedgerListing,
}

/// Where a lineage chain's erase ledgers are listed: the domain's store, under the domain's name, and where their
/// masking marks are read when the domain keeps them.
#[derive(Clone)]
struct LedgerListing {
    store: Arc<dyn ObjectStore>,
    domain: String,
    marks: Option<MaskingMarks>,
    database: Uuid,
}

impl ExactMirrorView {
    /// Whether every erase ledger of the lineage chain still ends at the entry the mirrored head masks under, and every
    /// ancestor's revocation records at the record, so that an ancestor's erase or custody revocation since then counts
    /// as masking past the head; a head that never read its ledgers does not.
    pub async fn ledgers_unchanged(&self) -> Result<bool> {
        let (Some(mark), Some(revocations)) = (&self.ledgers, &self.revocations) else { return Ok(false) };
        let chain = mark.0.iter().map(|(db, _)| Uuid::from_bytes(*db)).collect::<Vec<_>>();
        let LedgerListing { store, domain, marks, database } = &self.listing;
        if let Some(marks) = marks {
            return Ok(!revocations.marked_past(marks, *database, mark).await?);
        }
        Ok(!erase_ledger::overtaken(store.as_ref(), domain, &chain, mark).await?
            && !revocations.overtaken(store.as_ref(), domain).await?)
    }
}

/// Passive reader of the latest verified head, shared with the writer that installs it.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    fresh: Option<FreshProbe>,
    snapshot: Arc<RwLock<Option<VerifiedExactState>>>,
    listing: LedgerListing,
}

impl ExactQuorumMirror {
    pub fn new(
        fresh: Option<FreshProbe>, snapshot: Arc<RwLock<Option<VerifiedExactState>>>, store: Arc<dyn ObjectStore>,
        domain: String, marks: Option<MaskingMarks>, database: Uuid,
    ) -> Self {
        Self { fresh, snapshot, listing: LedgerListing { store, domain, marks, database } }
    }

    /// The mirrored head, when it covers `basis` and a fresh probe can confirm it.
    /// Its cuts read as the confirmed path's do only while the log holds no masking record past `committed_head`.
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let fresh = self.fresh.clone()?;
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.database_id() != state.database_id || basis > state.head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: state.head.clone(),
            committed_head: state.committed_head,
            probe: fresh,
            ledgers: state.ledgers.clone(),
            revocations: state.revocations.clone(),
            listing: self.listing.clone(),
        })
    }
}
