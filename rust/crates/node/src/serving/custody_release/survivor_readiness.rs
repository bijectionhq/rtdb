use rtdb_tx::transact::{OriginalClosureRequest, OriginalNativeReadiness};
use rtdb_types::rtdb_v1::Basis;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CustodyCarrierAuthority, epoch_retirement::has_retirement_presenter};

mod admission;
pub(super) use admission::confirms_survivor_readiness;

const ENROLLMENT_DOMAIN: &[u8] = b"bijection.owned.closure-local-enrollment.v1\0";

/// A separate seal of the caller's locally authenticated Original
/// publication fingerprints in strictly increasing byte order.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeEnrollmentSeal {
    pub count: u64,
    pub sha256: [u8; 32],
}

impl DerivativeEnrollmentSeal {
    pub(super) fn is_canonical(self) -> bool {
        let empty: [u8; 32] = Sha256::digest(ENROLLMENT_DOMAIN).into();
        self.sha256 != [0; 32] && ((self.count == 0) == (self.sha256 == empty))
    }
}

/// The mounted Original must attest the independent frozen inventory and
/// each exclusion and survivor selection at `native.coverage.observed_at`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureSurvivorRequest {
    pub authority: CustodyCarrierAuthority,
    pub presenter_written: [u8; Basis::WIDTH],
    pub close: OriginalClosureRequest,
    pub partition: [u8; 16],
    pub native: OriginalNativeReadiness,
    pub local_enrollment: DerivativeEnrollmentSeal,
}

impl ClosureSurvivorRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        self.authority == authority
            && self.close.original() == authority.incarnation
            && has_retirement_presenter(authority, &self.presenter_written)
            && self.local_enrollment.is_canonical()
            && !self.native.routes.is_empty()
            && self.native.routes.iter().all(|route| route.partition == self.partition)
    }
}

/// Signed by the commissioned Original provider through the existing
/// challenge-bound observation transport. This is a serving assertion.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureSurvivorAttestation {
    pub request: ClosureSurvivorRequest,
    pub generation_count: u64,
    pub inventory_sha256: [u8; 32],
    pub disposition_sha256: [u8; 32],
}

impl ClosureSurvivorAttestation {
    pub(super) fn matches(&self, request: &ClosureSurvivorRequest) -> bool {
        self.request == *request
            && self.generation_count >= request.local_enrollment.count
            && self.inventory_sha256 != [0; 32]
            && self.disposition_sha256 != [0; 32]
    }
}

#[test]
fn the_signed_reply_cannot_substitute_the_native_cut_or_local_enrollment() {
    use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, NativeClosureCoverage};

    let original = [1; 16];
    let authority = CustodyCarrierAuthority {
        incarnation: original,
        installation: [2; 16],
        source_history: [3; 32],
        registry: [4; 32],
        original_writer: [5; 32],
    };
    let source = ClosureRoute {
        partition: [6; 16],
        world: [0; 16],
        relation: [7; 16],
    };
    let close = OriginalClosureRequest::Epoch(EpochCloseRetirementRequest {
        original,
        source,
        family_token: [8; 32],
        epoch: 1,
        close_micros: 10,
        close_version: 2,
        close_ordinal: 1 << 63,
        hold_window_micros: 120_000_000,
        at: 2,
        retire_ns: 150_000_000_000,
    });
    let request = ClosureSurvivorRequest {
        authority,
        presenter_written: Basis::new(original, 1).to_bytes(),
        close,
        partition: source.partition,
        native: OriginalNativeReadiness {
            routes: vec![source],
            policy_sha256: [9; 32],
            routes_sha256: [10; 32],
            coverage: NativeClosureCoverage {
                observed_at: 4,
                commitment: [11; 32],
            },
        },
        local_enrollment: DerivativeEnrollmentSeal {
            count: 1,
            sha256: [12; 32],
        },
    };
    let mut reply = ClosureSurvivorAttestation {
        request: request.clone(),
        generation_count: 1,
        inventory_sha256: [13; 32],
        disposition_sha256: [14; 32],
    };
    assert!(request.matches_presenter(authority));
    assert!(reply.matches(&request));
    reply.request.native.coverage.observed_at += 1;
    assert!(!reply.matches(&request));
    reply.request = request.clone();
    reply.request.local_enrollment.sha256[0] ^= 1;
    assert!(!reply.matches(&request));
    reply.request = request.clone();
    reply.request.partition[0] ^= 1;
    assert!(!reply.matches(&request));
    assert!(!reply.request.matches_presenter(authority));
    reply.request = request.clone();
    reply.generation_count = 0;
    assert!(!reply.matches(&request));
}
