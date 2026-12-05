use rtdb_tx::transact::{EpochPredecessorRoster, OriginalClosureRequest};
use super::{ClosureProposal, ClosureReadiness};
use rtdb_value::position::WireBasis as Basis;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CustodyCarrierAuthority, epoch_retirement::has_retirement_presenter};

mod admission;
pub use admission::confirms_survivor_readiness;
use admission::confirms_predecessor_census;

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
    pub fn is_canonical(self) -> bool {
        let empty: [u8; 32] = Sha256::digest(ENROLLMENT_DOMAIN).into();
        self.sha256 != [0; 32] && ((self.count == 0) == (self.sha256 == empty))
    }
}

/// Local evidence for the elected predecessors in the selected label.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorEnrollmentSeal {
    pub roster: EpochPredecessorRoster,
    pub publications: u64,
    pub sha256: [u8; 32],
}

/// The commissioned provider's independently authenticated serving census
/// over each predecessor's physical retirement cut in the selected label.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorSurvivorCensus {
    pub roster: EpochPredecessorRoster,
    pub generation_count: u64,
    pub inventory_sha256: [u8; 32],
    pub disposition_sha256: [u8; 32],
}

/// The mounted Original must attest the independent frozen inventory and
/// each exclusion and survivor selection at `native.coverage.observed_at`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureSurvivorRequest {
    pub authority: CustodyCarrierAuthority,
    pub presenter_written: [u8; Basis::WIDTH],
    pub store_generation: u64,
    pub close: ClosureProposal,
    pub partition: [u8; 16],
    pub native: ClosureReadiness,
    pub local_enrollment: DerivativeEnrollmentSeal,
    pub predecessor_enrollment: Option<PredecessorEnrollmentSeal>,
}

impl ClosureSurvivorRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        let expected = self.native.0.coverage.predecessors;
        let cohort = match self.predecessor_enrollment {
            None => expected == EpochPredecessorRoster::empty(authority.database_id),
            Some(enrollment) => matches!(&self.close.0, OriginalClosureRequest::Epoch(_))
                && expected.histories > 0 && enrollment.roster == expected && enrollment.sha256 != [0; 32],
        };
        self.authority == authority
            && self.close.original() == authority.database_id
            && has_retirement_presenter(authority, &self.presenter_written)
            && u64::from_be_bytes(self.presenter_written[16..].try_into().expect("fixed Basis position"))
                <= self.native.0.coverage.observed_at
            && (1..=self.native.0.coverage.observed_at).contains(&self.store_generation)
            && self.local_enrollment.is_canonical()
            && !self.native.0.routes.is_empty()
            && self.native.0.routes.iter().all(|route| route.partition == self.partition)
            && cohort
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
    pub predecessors: Option<PredecessorSurvivorCensus>,
}

impl ClosureSurvivorAttestation {
    pub fn matches(&self, request: &ClosureSurvivorRequest) -> bool {
        let exact_predecessors = self.predecessors.as_ref().zip(request.predecessor_enrollment)
            .is_some_and(|(census, enrollment)| census.roster == enrollment.roster
                && census.generation_count >= enrollment.publications
                && census.inventory_sha256 != [0; 32] && census.disposition_sha256 != [0; 32]);
        self.request == *request
            && self.generation_count >= request.local_enrollment.count
            && self.inventory_sha256 != [0; 32]
            && self.disposition_sha256 != [0; 32]
            && confirms_predecessor_census(request.native.0.coverage.predecessors.histories,
                self.predecessors.as_ref().map(|census| census.roster.histories), exact_predecessors)
    }
}

#[test]
fn the_signed_reply_cannot_substitute_the_native_cut_or_local_enrollment() {
    use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, NativeClosureCoverage, OriginalNativeReadiness};

    let original = [1; 16];
    let authority = CustodyCarrierAuthority {
        database_id: original,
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
        store_generation: 1,
        close: ClosureProposal(close),
        partition: source.partition,
        native: ClosureReadiness(OriginalNativeReadiness {
            routes: vec![source],
            policy_sha256: [9; 32],
            routes_sha256: [10; 32],
            coverage: NativeClosureCoverage {
                observed_at: 4,
                commitment: [11; 32],
                predecessors: EpochPredecessorRoster::empty(original),
            },
        }),
        local_enrollment: DerivativeEnrollmentSeal {
            count: 1,
            sha256: [12; 32],
        },
        predecessor_enrollment: None,
    };
    let mut reply = ClosureSurvivorAttestation {
        request: request.clone(),
        generation_count: 1,
        inventory_sha256: [13; 32],
        disposition_sha256: [14; 32],
        predecessors: None,
    };
    assert!(request.matches_presenter(authority));
    assert!(reply.matches(&request));
    reply.request.store_generation = 2;
    assert!(!reply.matches(&request));
    reply.request = request.clone();
    reply.request.native.0.coverage.observed_at += 1;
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

    let mut request = request;
    let roster = EpochPredecessorRoster { histories: 2, sha256: [15; 32] };
    request.native.0.coverage.predecessors = roster;
    assert!(!request.matches_presenter(authority));
    request.predecessor_enrollment = Some(PredecessorEnrollmentSeal { roster, publications: 3, sha256: [16; 32] });
    assert!(request.matches_presenter(authority));
    reply.request = request.clone();
    reply.generation_count = 1;
    assert!(!reply.matches(&request));
    reply.predecessors = Some(PredecessorSurvivorCensus {
        roster, generation_count: 3, inventory_sha256: [17; 32], disposition_sha256: [18; 32],
    });
    assert!(reply.matches(&request));
    reply.predecessors.as_mut().unwrap().roster.sha256[0] ^= 1;
    assert!(!reply.matches(&request));
    reply.predecessors.as_mut().unwrap().roster = roster;
    reply.predecessors.as_mut().unwrap().generation_count = 2;
    assert!(!reply.matches(&request));
}
