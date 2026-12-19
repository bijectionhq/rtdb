//! GCS leaf credential port (Pass L §3.5, Decision 36r).
//!
//! The GCS adapter holds no identity logic, reads no environment, runs no process, and contacts no metadata server.
//! Deployment assembly supplies the rotating access token.

use async_trait::async_trait;
use logkeeper_contract::effects::WallTime;
use rtdb_value::error::Result;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Resolved GCS bearer credentials handed to the GCS leaf through [`GcsCredentialPort`].
#[derive(Clone, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct GcsCredential {
    pub bearer_token: String,
    pub user_project: Option<String>,
    #[zeroize(skip)]
    pub expires_at: Option<WallTime>,
}

impl std::fmt::Debug for GcsCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcsCredential")
            .field("bearer_token", &"[redacted]")
            .field("user_project", &self.user_project)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Passive credential port consumed by `rtdb-gcs`.
#[async_trait]
pub trait GcsCredentialPort: Send + Sync {
    async fn credential(&self) -> Result<GcsCredential>;
}
