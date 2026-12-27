//! S3 leaf credential port (Pass L §3.5, Decision 36r).
//!
//! The S3 adapter holds no identity logic, reads no environment, runs no process, and contacts no IMDS.
//! [`crate::aws_credentials`] implements it over a provider that the process bound, or over a developer's token file.

use async_trait::async_trait;
use logkeeper_effects::WallTime;
use rtdb_value::error::Result;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Resolved S3 credentials handed to the S3 leaf through [`S3CredentialPort`].
#[derive(Clone, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct S3Credential {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    #[zeroize(skip)]
    pub expires_at: Option<WallTime>,
}

impl std::fmt::Debug for S3Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Credential")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[redacted]")
            .field("has_session_token", &self.session_token.is_some())
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Passive credential port consumed by `rtdb-s3`.
#[async_trait]
pub trait S3CredentialPort: Send + Sync {
    async fn credential(&self) -> Result<S3Credential>;
}
