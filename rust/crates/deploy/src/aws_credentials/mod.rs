//! AWS credential sources for the S3 provider, refreshed using the injected wall clock.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod credential_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod life_step;
mod refresh;

#[cfg(test)]
mod tests;

use std::{num::NonZeroU64, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use bijection_effects::{WallClock, WallTime};
use rtdb_s3::credential_port::{S3Credential, S3CredentialPort};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;
use zeroize::Zeroizing;

use refresh::Refreshing;

const REFRESH_MARGIN: Duration = Duration::from_secs(60);

/// Production AWS credential source over the process's explicitly bound provider (`rtdb_identity_aws::network::Aws`),
/// refreshed via a Monitor Object driven by the injected [`WallClock`]. It never selects a provider itself.
pub struct AwsBoundCredentials {
    provider: SharedCredentialsProvider,
    cache: Refreshing<S3Credential>,
}

impl AwsBoundCredentials {
    pub fn from_provider(provider: SharedCredentialsProvider, wall: Arc<dyn WallClock>) -> Self {
        Self { provider, cache: Refreshing::new(wall, REFRESH_MARGIN) }
    }
}

#[async_trait]
impl S3CredentialPort for AwsBoundCredentials {
    async fn credential(&self) -> Result<S3Credential> {
        self.cache
            .get_or_refresh(|| async {
                let creds = self.provider.provide_credentials().await.map_err(|error| {
                    Anomaly::from_code(crate::errors::AWS_CREDENTIALS, format!("AWS credential provider failed: {error}"))
                })?;
                let expiry = creds.expiry().map(|time| WallTime::from_system_time(time).as_micros());
                let (end, lifetime) = credential_step::expose(credential_step::provider_lifetime(expiry));
                Ok((
                    S3Credential {
                        access_key_id: creds.access_key_id().to_owned(),
                        secret_access_key: creds.secret_access_key().to_owned(),
                        session_token: creds.session_token().map(str::to_owned),
                        expires_at: end.map(WallTime::from_micros),
                    },
                    lifetime,
                ))
            })
            .await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AwsTokenFilePayload {
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    session_token: Option<String>,
    #[serde(default)]
    expires_at_unix_secs: Option<u64>,
}

/// Developer token-file credential source for AWS (Pass L §3.5).
pub struct AwsTokenFileSource {
    path: PathBuf,
    wall: Arc<dyn WallClock>,
    ttl_micros: u64,
    cache: Refreshing<S3Credential>,
}

impl AwsTokenFileSource {
    /// `ttl_secs` bounds reuse of files that omit an absolute expiration.
    pub fn new(path: PathBuf, wall: Arc<dyn WallClock>, ttl_secs: NonZeroU64) -> Self {
        let ttl_micros = credential_step::ttl_micros(ttl_secs.get());
        Self { path, ttl_micros, cache: Refreshing::new(Arc::clone(&wall), REFRESH_MARGIN), wall }
    }
}

#[async_trait]
impl S3CredentialPort for AwsTokenFileSource {
    async fn credential(&self) -> Result<S3Credential> {
        self.cache
            .get_or_refresh(|| async {
                let raw = Zeroizing::new(tokio::fs::read_to_string(&self.path).await.map_err(|error| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE_UNREADABLE, format!("Failed to read AWS token file {}: {error}", self.path.display()))
                })?);
                let payload: AwsTokenFilePayload = serde_json::from_str(&raw).map_err(|error| {
                    // The error's own text can quote a value of the file.
                    Anomaly::from_code(crate::errors::TOKEN_FILE,
                        format!("Invalid AWS token file JSON at line {} column {}", error.line(), error.column()))
                })?;
                if !credential_step::valid_keys(payload.access_key_id.len(), payload.secret_access_key.len()) {
                    return Err(Anomaly::from_code(crate::errors::TOKEN_FILE, "AWS token file must contain non-empty access_key_id and secret_access_key"));
                }
                let (end, lifetime) = credential_step::file_window(
                    payload.expires_at_unix_secs, self.wall.now().as_micros(), self.ttl_micros,
                ).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE, "AWS token file expiration must be live and within the clock range")
                })?;
                Ok((
                    S3Credential {
                        access_key_id: payload.access_key_id,
                        secret_access_key: payload.secret_access_key,
                        session_token: payload.session_token,
                        expires_at: end.map(WallTime::from_micros),
                    },
                    lifetime,
                ))
            })
            .await
    }
}
