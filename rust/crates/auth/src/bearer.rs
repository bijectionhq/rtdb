use std::sync::Arc;

use crate::{Authenticator, Principal, TrustRootLookup};
use logkeeper_effects::WallTime;
use rtdb_value::error::Result;

/// Verifies signed database credentials under one node's authenticator and the cell's trust roots.
#[derive(Clone)]
pub struct BearerAdmission {
    authenticator: Arc<Authenticator>,
    roots: Arc<dyn TrustRootLookup>,
}

impl BearerAdmission {
    pub fn new(authenticator: Arc<Authenticator>, roots: Arc<dyn TrustRootLookup>) -> Self {
        Self { authenticator, roots }
    }

    /// Reads the listener's own pool roots for a separately authenticated member read.
    pub async fn member_grant_roots(
        &self, raw: &[u8],
    ) -> Result<(rtdb_trust::capability::DatabaseToken, Arc<rtdb_trust::trust_roots::TrustRootFreshness>)> {
        let chain = rtdb_trust::capability::DatabaseToken::decode_cbor(raw)?;
        let versions = rtdb_trust::capability::RootVersions::default();
        let roots = self.roots.roots_for(chain.cell().as_str(), versions).await?;
        Ok((chain, roots))
    }

    pub async fn admit(&self, token: &[u8], now: WallTime) -> Result<Arc<Principal>> {
        self.authenticator.admit_bearer(token, self.roots.as_ref(), now).await
    }
}
