//! AWS credential sources for the S3 provider, refreshed using the injected wall clock.

mod refresh;

#[cfg(test)]
mod tests;

use std::{num::NonZeroU64, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use rtdb_effects::{WallClock, WallTime};
use rtdb_s3::credential_port::{S3Credential, S3CredentialPort};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

use refresh::{CredentialLifetime, Refreshing};

const REFRESH_MARGIN: Duration = Duration::from_secs(60);

/// Production AWS credential source over the AWS default chain, refreshed via a Monitor Object
/// driven by the injected [`WallClock`].
pub struct AwsDefaultChainSource {
    provider: SharedCredentialsProvider,
    cache: Refreshing<S3Credential>,
}

impl AwsDefaultChainSource {
    pub fn from_provider(provider: SharedCredentialsProvider, wall: Arc<dyn WallClock>) -> Self {
        Self { provider, cache: Refreshing::new(wall, REFRESH_MARGIN) }
    }

    pub fn from_sdk_config(config: &aws_config::SdkConfig, wall: Arc<dyn WallClock>) -> Result<Self> {
        let provider = config.credentials_provider().ok_or_else(|| {
            Anomaly::from_code(crate::errors::AWS_CREDENTIALS, "AWS default credential chain yielded no provider")
        })?;
        Ok(Self::from_provider(provider, wall))
    }
}

#[async_trait]
impl S3CredentialPort for AwsDefaultChainSource {
    async fn credential(&self) -> Result<S3Credential> {
        self.cache
            .get_or_refresh(|| async {
                let creds = self.provider.provide_credentials().await.map_err(|error| {
                    Anomaly::from_code(crate::errors::AWS_CREDENTIALS, format!("AWS credential provider failed: {error}"))
                })?;
                let expires_at = creds.expiry().map(WallTime::from_system_time);
                Ok((
                    S3Credential {
                        access_key_id: creds.access_key_id().to_owned(),
                        secret_access_key: creds.secret_access_key().to_owned(),
                        session_token: creds.session_token().map(str::to_owned),
                        expires_at,
                    },
                    expires_at.into(),
                ))
            })
            .await
    }
}

/// Static AWS credentials supplied explicitly by host configuration.
pub struct StaticAwsCredentials {
    credential: S3Credential,
}

impl StaticAwsCredentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self {
            credential: S3Credential {
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
                session_token,
                expires_at: None,
            },
        }
    }
}

#[async_trait]
impl S3CredentialPort for StaticAwsCredentials {
    async fn credential(&self) -> Result<S3Credential> {
        Ok(self.credential.clone())
    }
}

#[derive(Deserialize)]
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
    ttl: Duration,
    cache: Refreshing<S3Credential>,
}

impl AwsTokenFileSource {
    /// `ttl_secs` bounds reuse of files that omit an absolute expiration.
    pub fn new(path: PathBuf, wall: Arc<dyn WallClock>, ttl_secs: NonZeroU64) -> Self {
        let ttl = Duration::from_secs(ttl_secs.get());
        Self { path, ttl, cache: Refreshing::new(Arc::clone(&wall), REFRESH_MARGIN), wall }
    }
}

#[async_trait]
impl S3CredentialPort for AwsTokenFileSource {
    async fn credential(&self) -> Result<S3Credential> {
        self.cache
            .get_or_refresh(|| async {
                let raw = tokio::fs::read_to_string(&self.path).await.map_err(|error| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE_UNREADABLE, format!("Failed to read AWS token file {}: {error}", self.path.display()))
                })?;
                let payload: AwsTokenFilePayload = serde_json::from_str(&raw).map_err(|error| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE, format!("Invalid AWS token file JSON: {error}"))
                })?;
                if payload.access_key_id.is_empty() || payload.secret_access_key.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::TOKEN_FILE, "AWS token file must contain non-empty access_key_id and secret_access_key"));
                }
                let now = self.wall.now();
                let expires_at = match payload.expires_at_unix_secs {
                    Some(secs) => i64::try_from(secs).ok().and_then(WallTime::from_secs),
                    None => now.checked_add(self.ttl),
                }.filter(|expiry| now < *expiry).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE, "AWS token file expiration must be live and within the clock range")
                })?;
                let lifetime = if payload.expires_at_unix_secs.is_some() {
                    CredentialLifetime::ExpiresAt(expires_at)
                } else {
                    CredentialLifetime::ReadAgainAt(expires_at)
                };
                Ok((
                    S3Credential {
                        access_key_id: payload.access_key_id,
                        secret_access_key: payload.secret_access_key,
                        session_token: payload.session_token,
                        expires_at: Some(expires_at),
                    },
                    lifetime,
                ))
            })
            .await
    }
}
