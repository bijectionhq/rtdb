use std::sync::Arc;

use crate::{Authenticator, Principal, PolicyLookup};
use bijection_effects::WallTime;
use rtdb_value::error::Result;

/// Verifies signed database credentials under one node's authenticator and the cell's trust roots.
#[derive(Clone)]
pub struct BearerAdmission {
    authenticator: Arc<Authenticator>,
    roots: Arc<dyn PolicyLookup>,
}

impl BearerAdmission {
    pub fn new(authenticator: Arc<Authenticator>, roots: Arc<dyn PolicyLookup>) -> Self {
        Self { authenticator, roots }
    }

    pub async fn admit(&self, token: &[u8], now: WallTime) -> Result<Arc<Principal>> {
        self.authenticator.admit_bearer(token, self.roots.as_ref(), now).await
    }
}
