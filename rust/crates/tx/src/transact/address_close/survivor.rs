use rtdb_fold_persisted::store::StoreStamp;

use crate::transact::state::View;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::{
    ClosureRoute, EpochCloseRetirementRequest, FactCloseFollowup, FactCloseRetirementRequest, NativeClosureCoverage,
    OriginalEpochClose, OriginalFactClose, retirement::CloseQueues,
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

    /// Settlement needs every route written in the selected partition and
    /// the Original custody fence at the same observed cut.
    pub(crate) fn native_readiness(
        &self,
        index: &View<'_>,
        observed_at: u64,
        partition: [u8; 16],
    ) -> Result<Option<OriginalNativeReadiness>> {
        if self.checked_at() > observed_at {
            return Ok(None);
        }
        let queues = CloseQueues::Partition(partition);
        let readiness = match self {
            Self::Epoch(request) => {
                let Some(close) = OriginalEpochClose::authenticate_scoped(index, request.clone(), queues)? else {
                    return Ok(None);
                };
                let routes = partition_routes(close.routes(), partition);
                close
                    .native_partition_coverage(index, observed_at, partition, &routes)?
                    .map(|coverage| OriginalNativeReadiness {
                        routes,
                        policy_sha256: close.policy_sha256(),
                        routes_sha256: close.routes_sha256(),
                        coverage,
                    })
            }
            Self::Fact(request) => {
                let Some(close) = OriginalFactClose::authenticate_scoped(index, request.clone(), queues)? else {
                    return Ok(None);
                };
                let routes = partition_routes(close.routes(), partition);
                close
                    .native_partition_coverage(index, observed_at, partition, &routes)?
                    .map(|coverage| OriginalNativeReadiness {
                        routes,
                        policy_sha256: close.policy_sha256(),
                        routes_sha256: close.routes_sha256(),
                        coverage,
                    })
            }
            Self::FactFollowup(request) => request.native_readiness(index, observed_at, partition)?,
        };
        Ok(readiness)
    }
}

pub(super) fn partition_routes(routes: &[ClosureRoute], partition: [u8; 16]) -> Vec<ClosureRoute> {
    routes.iter().copied().filter(|route| route.partition == partition).collect()
}
