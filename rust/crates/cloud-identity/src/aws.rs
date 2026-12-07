use std::{path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use rtdb_effects::{WallClock, WallTime};
use rtdb_s3::credential_port::{S3Credential, S3CredentialPort};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::Deserialize;

use crate::refresh::Refreshing;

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

    pub async fn from_env_chain(wall: Arc<dyn WallClock>) -> Result<Self> {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        let provider = config.credentials_provider().ok_or_else(|| {
            Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.cloud-identity/aws-credentials",
                "AWS default credential chain yielded no provider",
            )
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
                    Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.cloud-identity/aws-credentials",
                        format!("AWS credential provider failed: {error}"),
                    )
                })?;
                let expires_at = creds.expiry().map(WallTime::from_system_time);
                Ok((
                    S3Credential {
                        access_key_id: creds.access_key_id().to_owned(),
                        secret_access_key: creds.secret_access_key().to_owned(),
                        session_token: creds.session_token().map(str::to_owned),
                        expires_at,
                    },
                    expires_at,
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
    cache: Refreshing<S3Credential>,
}

impl AwsTokenFileSource {
    pub fn new(path: PathBuf, wall: Arc<dyn WallClock>) -> Self {
        Self { path, cache: Refreshing::new(wall, REFRESH_MARGIN) }
    }
}

#[async_trait]
impl S3CredentialPort for AwsTokenFileSource {
    async fn credential(&self) -> Result<S3Credential> {
        self.cache
            .get_or_refresh(|| async {
                let raw = tokio::fs::read_to_string(&self.path).await.map_err(|error| {
                    Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.cloud-identity/token-file",
                        format!("Failed to read AWS token file {}: {error}", self.path.display()),
                    )
                })?;
                let payload: AwsTokenFilePayload = serde_json::from_str(&raw).map_err(|error| {
                    Anomaly::incorrect(
                        "rtdb.cloud-identity/token-file",
                        format!("Invalid AWS token file JSON: {error}"),
                    )
                })?;
                if payload.access_key_id.is_empty() || payload.secret_access_key.is_empty() {
                    return Err(Anomaly::incorrect(
                        "rtdb.cloud-identity/token-file",
                        "AWS token file must contain non-empty access_key_id and secret_access_key",
                    ));
                }
                let expires_at = payload
                    .expires_at_unix_secs
                    .map(|secs| WallTime::from_unix_micros(secs.saturating_mul(1_000_000) as i64));
                Ok((
                    S3Credential {
                        access_key_id: payload.access_key_id,
                        secret_access_key: payload.secret_access_key,
                        session_token: payload.session_token,
                        expires_at,
                    },
                    expires_at,
                ))
            })
            .await
    }
}
