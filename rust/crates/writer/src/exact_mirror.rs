//! A verified read head and the evidence needed to use it without the writer lock.

use std::sync::{Arc, OnceLock, RwLock};

use logkeeper_contract::Lsn;
use rtdb_erase_ledger::erase_ledger::{EraseLedger, ErasureReader, ExactMasking};
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_log::FreshProbe;
use rtdb_value::{error::Result, coord::Cut as Basis};

use rtdb_fold_persisted::HeadState;

/// The committed head and the masks it was built with, swapped whole on each install.
pub struct VerifiedExactState {
    database_id: [u8; 16],
    committed_lsn: Lsn,
    head: Arc<MirrorHead>,
}

struct MirrorHead {
    applied: HeadState,
    masks: Option<MirrorMasks>,
    projected: OnceLock<HeadState>,
}

struct MirrorMasks {
    erasures: Arc<LineageErasures>,
    reader: Arc<ErasureReader>,
    mark: LedgerMark,
    limit: u64,
    evidence: Arc<dyn ExactMasking>,
}

impl VerifiedExactState {
    pub(crate) fn capture(
        database_id: [u8; 16], committed_lsn: Lsn, applied: HeadState, reader: &Arc<ErasureReader>,
        limit: u64, ledger: impl FnOnce() -> EraseLedger,
    ) -> Self {
        let masks = reader.captured_masks().map(|(erasures, mark)| MirrorMasks {
            erasures, reader: Arc::clone(reader), evidence: ledger().exact_masking(mark.clone()), mark, limit,
        });
        Self { database_id, committed_lsn, head: Arc::new(MirrorHead { applied, masks, projected: OnceLock::new() }) }
    }
}

impl MirrorHead {
    fn projected(&self) -> &HeadState {
        self.projected.get_or_init(|| match &self.masks {
            Some(masks) => self.applied.with_lineage_erasures(Arc::clone(&masks.erasures))
                .with_erasure_reader(Arc::clone(&masks.reader), masks.mark.clone(), masks.limit),
            None => self.applied.with_lineage_erasures(LineageErasures::none()),
        })
    }
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub committed_lsn: Lsn,
    pub probe: FreshProbe,
    masking: Option<Arc<dyn ExactMasking>>,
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
        if basis.database_id() != state.database_id || !basis.order(state.head.applied.cut().basis).is_some_and(|order| order.is_le()) {
            return None;
        }
        let committed_lsn = state.committed_lsn;
        let head = Arc::clone(&state.head);
        drop(guard);
        Some(ExactMirrorView {
            head: head.projected().clone(),
            committed_lsn,
            probe: fresh,
            masking: head.masks.as_ref().map(|masks| Arc::clone(&masks.evidence)),
        })
    }
}
