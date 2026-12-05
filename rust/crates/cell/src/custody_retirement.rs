mod derivative_retirement;
mod epoch_retirement;
mod original;
pub mod request;
mod survivor_readiness;

use rtdb_fold_persisted::custody_release::CustodyCarrierAuthority;
use rtdb_value::error::{Anomaly, AnomalyCategory};

pub use derivative_retirement::{
    DerivativeGeneration, DerivativeKeyDisposition, DerivativeRetirementMode, FactDerivativeRetirement,
    FactDerivativePage, FactDerivativePageRequest, FactRetirementFrame, FactRetirementScan, RetiredFactCloseRequest,
};
pub use epoch_retirement::{
    EpochDerivativeRetirement, EpochDerivativePage, EpochDerivativePageRequest, EpochEvidenceSource, EpochRetirement,
    EpochRetirementFrame, EpochRetirementReceipt, EpochSourceCut, EpochSourceElection, EpochSourceRetirement,
    PredecessorClosingStore, PredecessorEpochDerivativePageRequest, PredecessorEpochDerivativeRetirement,
    PredecessorEpochInventory, PredecessorEpochInventoryRequest, RetiredEpochDerivativePageRequest,
    RetiredEpochDerivativeRetirement, RetiredEpochSource,
};
pub use epoch_retirement::page::confirms_mounted_epoch_terminal;
pub use original::{
    InheritedContributor, InheritedFamily, InheritedFamilyPoint, OriginalCarrierObservations,
    OriginalCarrierReceipt, OriginalReceipt, OriginalWriterPoint, RegisteredCustodyResponse,
    custody_frame_commitment, original_writer_commitment, same_original_installation,
};
mod contracts;
pub use contracts::{AuthenticatedEpochClose, AuthenticatedFactClose, ClosureProposal, ClosureReadiness,
    EpochRetirementProposal, FactRetirementProposal, NativeCoverage, RetirementRoutes};
pub use survivor_readiness::{
    ClosureSurvivorAttestation, ClosureSurvivorRequest, DerivativeEnrollmentSeal,
    PredecessorEnrollmentSeal, confirms_survivor_readiness,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarrierObservation {
    Live,
    Disposed { evidence_sha256: [u8; 32] },
}

pub fn release_unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/custody-release-authority",
        "The original response release authority is unavailable",
    )
}
