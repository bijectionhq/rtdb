use serde::Deserialize;

use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, FactCloseRetirementRequest, OriginalClosureRequest};
use rtdb_types::custody_release::{CustodyCarrierAuthority, CustodyReleaseRegistration, CustodyResponsePart};

use super::{DerivativeEnrollmentSeal, PredecessorEnrollmentSeal, RetiredEpochSource, RetiredFactCloseRequest};

/// A custody response or retirement operation submitted to the cell.
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Prepare {
        registration: CustodyReleaseRegistration,
    },
    Stage {
        registration: CustodyReleaseRegistration,
    },
    Promote {
        registration: CustodyReleaseRegistration,
    },
    Check(ResponseRequest),
    Admit(ResponseRequest),
    ResolveScoped { read_proofs: Vec<Vec<u8>> },
    ResolveScopedOccurrences { read_proofs: Vec<Vec<u8>> },
    CheckScoped(ScopedResponseRequest),
    AdmitScoped(ScopedResponseRequest),
    Cancel {
        registration: CustodyReleaseRegistration,
    },
    Dispose {
        registration: CustodyReleaseRegistration,
    },
    Drained {
        authority: CustodyCarrierAuthority,
        group: [u8; 16],
        revoked_at: Vec<u8>,
        inventory_sha256: [u8; 32],
    },
    ClosureSurvivorsReady {
        close: OriginalClosureRequest,
        partition: [u8; 16],
        local_enrollment: DerivativeEnrollmentSeal,
        predecessor_enrollment: Option<PredecessorEnrollmentSeal>,
    },
    FactCloseDerivativesRetired {
        close: FactCloseRetirementRequest,
    },
    RetiredFactCloseDerivativesRetired(RetiredFactCloseRequest),
    EpochCloseDerivativesRetired {
        close: EpochCloseRetirementRequest,
    },
    RetiredEpochCloseDerivativesRetired {
        retired: RetiredEpochSource,
        close: EpochCloseRetirementRequest,
        routes: Vec<ClosureRoute>,
    },
    PredecessorEpochDerivativesRetired {
        predecessor: RetiredEpochSource,
        close: EpochCloseRetirementRequest,
    },
    RetiredPredecessorEpochDerivativesRetired {
        closing: RetiredEpochSource,
        predecessor: RetiredEpochSource,
        close: EpochCloseRetirementRequest,
        routes: Vec<ClosureRoute>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseRequest {
    pub registrations: Vec<CustodyReleaseRegistration>,
    pub frame_sha256: [u8; 32],
    pub read_proofs: Vec<Vec<u8>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedResponseRequest {
    pub part: CustodyResponsePart,
    pub frame_sha256: [u8; 32],
    pub read_proofs: Vec<Vec<u8>>,
}
