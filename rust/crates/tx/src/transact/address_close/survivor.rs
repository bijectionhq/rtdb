use rtdb_index::branches::{BranchIndex, store::StoreStamp};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};

use super::{
    ClosureRoute, EpochCloseRetirementRequest, FactCloseFollowup, FactCloseRetirementRequest, NativeClosureCoverage,
    OriginalEpochClose, OriginalFactClose,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OriginalClosureRequest {
    Epoch(EpochCloseRetirementRequest),
    Fact(FactCloseRetirementRequest),
    FactFollowup(FactCloseFollowup),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OriginalNativeReadiness {
    pub routes: Vec<ClosureRoute>,
    pub policy_sha256: [u8; 32],
    pub routes_sha256: [u8; 32],
    pub coverage: NativeClosureCoverage,
}

impl OriginalClosureRequest {
    pub fn original(&self) -> [u8; 16] {
        match self {
            Self::Epoch(close) => close.original,
            Self::Fact(close) => close.original,
            Self::FactFollowup(close) => close.first.original,
        }
    }

    pub fn source(&self) -> ClosureRoute {
        match self {
            Self::Epoch(close) => close.source,
            Self::Fact(close) => close.source,
            Self::FactFollowup(close) => close.first.source,
        }
    }

    pub fn checked_at(&self) -> u64 {
        match self {
            Self::Epoch(close) => close.at,
            Self::Fact(close) => close.at,
            Self::FactFollowup(close) => close.first.at,
        }
    }

    pub(super) fn position(&self) -> (StoreStamp, u64) {
        match self {
            Self::Epoch(close) => (
                StoreStamp {
                    micros: close.close_micros,
                    version: close.close_version,
                },
                close.close_ordinal,
            ),
            Self::Fact(close) => (
                StoreStamp {
                    micros: close.first_micros,
                    version: close.first_version,
                },
                close.first_ordinal,
            ),
            Self::FactFollowup(close) => (
                StoreStamp { micros: close.close_micros, version: close.close_version },
                close.close_ordinal,
            ),
        }
    }

    /// Full-roster settlement is local to one timing domain. Every named
    /// route and the settled custody fence must be present at this cut.
    pub fn native_readiness(
        &self,
        index: &BranchIndex,
        observed_at: u64,
    ) -> Result<Option<OriginalNativeReadiness>> {
        if self.checked_at() > observed_at {
            return Ok(None);
        }
        let readiness = match self {
            Self::Epoch(request) => {
                let Some(close) = OriginalEpochClose::authenticate(index, request.clone())? else {
                    return Ok(None);
                };
                if !one_partition(request.source, close.routes()) {
                    return Ok(None);
                }
                close
                    .native_coverage_at(index, observed_at)?
                    .map(|coverage| OriginalNativeReadiness {
                        routes: close.routes().to_vec(),
                        policy_sha256: close.policy_sha256(),
                        routes_sha256: close.routes_sha256(),
                        coverage,
                    })
            }
            Self::Fact(request) => {
                let Some(close) = OriginalFactClose::authenticate(index, request.clone())? else {
                    return Ok(None);
                };
                if !one_partition(request.source, close.routes()) {
                    return Ok(None);
                }
                close
                    .native_coverage_at(index, observed_at)?
                    .map(|coverage| OriginalNativeReadiness {
                        routes: close.routes().to_vec(),
                        policy_sha256: close.policy_sha256(),
                        routes_sha256: close.routes_sha256(),
                        coverage,
                    })
            }
            Self::FactFollowup(request) => request.native_readiness(index, observed_at)?,
        };
        Ok(readiness)
    }
}

pub(super) fn one_partition(source: ClosureRoute, routes: &[ClosureRoute]) -> bool {
    routes
        .iter()
        .all(|route| route.partition == source.partition)
}

#[test]
fn one_timing_domain_cannot_wait_on_another_partitions_full_roster() {
    let source = ClosureRoute {
        partition: [1; 16],
        world: [0; 16],
        relation: [2; 16],
    };
    let local = ClosureRoute {
        relation: [3; 16],
        ..source
    };
    let remote = ClosureRoute {
        partition: [4; 16],
        ..local
    };
    assert!(one_partition(source, &[source, local]));
    assert!(!one_partition(source, &[source, local, remote]));
}
