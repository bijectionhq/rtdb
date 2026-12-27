//! What the read calls of the operator service reach.

use std::sync::Arc;

use rtdb_cell::control::ControlPlane;
use rtdb_cell_records::records::StoreAdmissionRecord;
use rtdb_domain::cell_account::{AccountId, CellAccount, CellAccountPage};
use rtdb_value::error::Result;

use super::{cell_operator::CellOperatorService, grant_roots::{GrantRootAdmin, GrantRootReads}};

/// The control plane and the grant roots as a call that changes nothing sees them.
/// Its holder can give neither of them an order.
pub(super) struct OperatorReads<'a> {
    plane: &'a ControlPlane,
    home: Option<&'a AccountId>,
    roots: &'a dyn GrantRootReads,
}

impl<'a> OperatorReads<'a> {
    pub fn of(service: &'a CellOperatorService, roots: &'a Arc<dyn GrantRootAdmin>) -> Self {
        Self { plane: service.plane.as_ref(), home: service.home.as_ref(), roots: roots.as_ref() }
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
}
