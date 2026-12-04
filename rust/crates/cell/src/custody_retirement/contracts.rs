use serde::{Deserialize, Serialize};

use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, FactCloseRetirementRequest, NativeClosureCoverage,
    OriginalClosureRequest, OriginalEpochClose, OriginalFactClose, OriginalNativeReadiness};

#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct FactRetirementProposal(pub(crate) FactCloseRetirementRequest);

impl FactRetirementProposal {
    pub fn original(&self) -> [u8; 16] { self.0.original }
}

#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct EpochRetirementProposal(pub(crate) EpochCloseRetirementRequest);

impl EpochRetirementProposal {
    pub fn original(&self) -> [u8; 16] { self.0.original }
}

#[derive(Deserialize)]
#[serde(transparent)]
pub struct RetirementRoutes(pub(crate) Vec<ClosureRoute>);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClosureProposal(pub(crate) OriginalClosureRequest);

impl ClosureProposal {
    pub fn original(&self) -> [u8; 16] { self.0.original() }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClosureReadiness(pub(crate) OriginalNativeReadiness);

pub struct AuthenticatedFactClose(pub(crate) OriginalFactClose);
pub struct AuthenticatedEpochClose(pub(crate) OriginalEpochClose);
pub struct NativeCoverage(pub(crate) NativeClosureCoverage);
