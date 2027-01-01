//! A verified read head and the evidence needed to use it without the writer lock.

#[path = "exact_mirror_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exact_mirror_step;
use exact_mirror_step as step;

use std::sync::{Arc, OnceLock, RwLock};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_erase_ledger::erase_ledger::{EraseLedger, ErasureReader, ExactMasking};
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_log::RtdbLog;
use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_value::error::Result;

use rtdb_fold_persisted::HeadState;

/// The committed head and the masks it was built with, swapped whole on each install.
pub struct VerifiedExactState {
    database_id: [u8; 16],
    committed_lsn: Lsn,
    head: Arc<MirrorHead>,
}

struct MirrorHead {
    applied: HeadState,
    masks: MirrorMasks,
    projected: OnceLock<HeadState>,
}

struct MirrorMasks {
    erasures: Arc<LineageErasures>,
    reader: Arc<ErasureReader>,
    mark: LedgerMark,
    evidence: Arc<dyn ExactMasking>,
}

impl VerifiedExactState {
    /// `None` while `reader` read no ledger: a mirror answers rows, and nobody knows then which of them are erased.
    pub(crate) fn capture(
        database_id: [u8; 16], committed_lsn: Lsn, applied: HeadState, reader: &Arc<ErasureReader>,
        ledger: impl FnOnce() -> EraseLedger,
    ) -> Option<Self> {
        let read = reader.reading()?;
        let masks = MirrorMasks {
            erasures: Arc::clone(read.erasures()), reader: Arc::clone(reader),
            evidence: ledger().exact_masking(read.mark().clone()), mark: read.mark().clone(),
        };
        Some(Self { database_id, committed_lsn, head: Arc::new(MirrorHead { applied, masks, projected: OnceLock::new() }) })
    }

    /// Whether the mirrored head is of the database of `basis` and covers it.
    fn serves(&self, basis: Basis) -> bool {
        step::check_database(u128::from_be_bytes(basis.database_id()), u128::from_be_bytes(self.database_id)).is_ok()
            && step::check_basis(basis.order(self.head.applied.cut().basis)).is_ok()
    }
}

impl MirrorHead {
    fn projected(&self) -> &HeadState {
        let masks = &self.masks;
        self.projected.get_or_init(|| self.applied.with_lineage_erasures(Arc::clone(&masks.erasures))
            .with_erasure_reader(Arc::clone(&masks.reader), masks.mark.clone()))
    }
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub committed_lsn: Lsn,
    /// The log that confirms the head.
    pub probe: Arc<dyn RtdbLog>,
    masking: Arc<dyn ExactMasking>,
}

impl ExactMirrorView {
    /// Whether the masks captured with the head still cover the latest erase and revocation records.
    pub async fn ledgers_unchanged(&self) -> Result<bool> {
        self.masking.ledgers_unchanged().await
    }
}

/// Passive reader of the latest verified head, shared with the writer that installs it.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    log: Arc<dyn RtdbLog>,
    snapshot: Arc<RwLock<Option<VerifiedExactState>>>,
}

impl ExactQuorumMirror {
    pub fn new(log: Arc<dyn RtdbLog>, snapshot: Arc<RwLock<Option<VerifiedExactState>>>) -> Self {
        Self { log, snapshot }
    }

    /// The mirrored head, when it covers `basis`. The caller confirms it against the log.
    /// Its cuts read as the confirmed path's do only while the log holds no masking record past `committed_lsn`.
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let guard = self.snapshot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = step::installed_head(guard.as_ref()).ok()?;
        if !state.serves(basis) { return None; }
        let committed_lsn = state.committed_lsn;
        let head = Arc::clone(&state.head);
        drop(guard);
        Some(ExactMirrorView {
            head: head.projected().clone(),
            committed_lsn,
            probe: Arc::clone(&self.log),
            masking: Arc::clone(&head.masks.evidence),
        })
    }
}
