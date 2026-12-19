//! Azure Blob leaf credential port (Pass L §3.5, Decision 36r).
//!
//! The Azure adapter holds no identity logic, reads no environment, runs no process, and contacts no IMDS.
//! Deployment assembly supplies the rotating access token.

use async_trait::async_trait;
use logkeeper_contract::effects::WallTime;
use rtdb_value::error::Result;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Authentication material accepted by Azure Blob Storage.
#[derive(Clone, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub enum AzureAuth {
    SharedKey { account: String, key: String },
    BearerToken(String),
}

impl std::fmt::Debug for AzureAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SharedKey { account, .. } => {
                f.debug_struct("SharedKey").field("account", account).field("key", &"[redacted]").finish()
            }
            Self::BearerToken(_) => f.write_str("BearerToken([redacted])"),
        }
    }
}

/// Resolved Azure credentials handed to the Azure leaf through [`AzureCredentialPort`].
#[derive(Clone, Debug, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct AzureCredential {
    pub auth: AzureAuth,
    #[zeroize(skip)]
    pub expires_at: Option<WallTime>,
}

/// Passive credential port consumed by `rtdb-azure`.
#[async_trait]
pub trait AzureCredentialPort: Send + Sync {
    async fn credential(&self) -> Result<AzureCredential>;
}
