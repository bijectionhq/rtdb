//! What the read calls of the operator service reach.

use std::sync::Arc;

use rtdb_adapter_api::evidence::recovery_certificate::CellCoverageRead;
use rtdb_cell::{
    control::ControlPlane,
    lifecycle::region_recovery::{OperatorRecovery, SurvivingCertificate, SurvivingCertificateRequest},
};
use rtdb_cell_records::{fences::census::CensusPage, records::StoreAdmissionRecord};
use rtdb_domain::cell_account::{AccountId, CellAccount, CellAccountPage};
use rtdb_keys::family_head::recovery::CertificateReadRefusal;
use rtdb_trust::operator::OperatorActor;
use rtdb_value::{coord::DatabaseId, error::Result};

use super::{cell_operator::CellOperatorService, grant_roots::{GrantRootAdmin, GrantRootReads}};

/// The control plane, the recovery service and the grant roots as a call that changes nothing sees them.
/// Its holder can give none of them an order.
pub(super) struct OperatorReads<'a> {
    plane: &'a ControlPlane,
    home: Option<&'a AccountId>,
    recovery: &'a OperatorRecovery,
    roots: &'a dyn GrantRootReads,
}

impl<'a> OperatorReads<'a> {
    pub fn of(service: &'a CellOperatorService, roots: &'a Arc<dyn GrantRootAdmin>) -> Self {
        Self { plane: service.plane.as_ref(), home: service.home.as_ref(), recovery: &service.recovery, roots: roots.as_ref() }
    }

    pub fn cell(&self) -> &'a str { self.plane.desk().cell().as_str() }

    /// The account that owns the cell, where the cell manages AWS cell accounts.
    pub fn home(&self) -> Option<&'a AccountId> { self.home }

    pub fn grant_roots(&self) -> &'a dyn GrantRootReads { self.roots }

    pub async fn account(&self, home: &AccountId, account: &AccountId) -> Result<Option<CellAccount>> {
        self.plane.desk().get_cell_account(home, account).await
    }

    pub async fn accounts(&self, home: &AccountId, after: Option<&AccountId>, limit: u32) -> Result<CellAccountPage> {
        self.plane.desk().list_cell_accounts(home, after, limit).await
    }

    pub async fn store_admission(&self) -> Result<Option<StoreAdmissionRecord>> { self.plane.store_admission().await }

    /// One page of a census. Control authorizes `operator` for the lineage of the rebuild that the census names.
    pub async fn fence_rebuild(
        &self, operator: OperatorActor, rebuild: uuid::Uuid, after: Option<DatabaseId>, limit: usize,
    ) -> Result<CensusPage> {
        self.plane.read_fence_rebuild(operator, rebuild, after, limit).await
    }

    /// The certified cuts of other cells. Refused while recovery is disabled.
    pub fn coverage(&self) -> Result<&'a dyn CellCoverageRead> {
        let port = self.recovery.service()?;
        Ok(port)
    }

    pub async fn surviving_certificate(
        &self, request: SurvivingCertificateRequest,
    ) -> std::result::Result<SurvivingCertificate, CertificateReadRefusal> {
        match self.recovery.service() {
            Ok(port) => port.read_surviving_certificate(request).await,
            Err(error) => Err(error.into()),
        }
    }
}
