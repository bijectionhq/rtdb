//! AWS credential sources for the S3 provider, refreshed using the injected wall clock.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_step;

#[cfg(test)]
mod tests;

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use logkeeper_effects::{WallClock, WallTime};
use rtdb_s3::credential_port::{S3Credential, S3CredentialPort};
use rtdb_value::error::{Anomaly, Result};
use rtdb_outbound::refresh::{CredentialLifetime, Refreshing};

fn refresh_margin() -> Duration {
    Duration::from_secs(source_step::refresh_margin_secs())
}

fn credential_pair(
    issued: source_step::Issued<String, CredentialLifetime>,
) -> (S3Credential, CredentialLifetime) {
    let source_step::Keys { access_key_id, secret_access_key, session_token } = issued.keys;
    let expires_at = issued.expires_at.map(WallTime::from_micros);
    (S3Credential { access_key_id, secret_access_key, session_token, expires_at }, issued.lifetime)
}

/// Production AWS credential source over the process's explicitly bound provider (`rtdb_identity_aws::network::Aws`),
/// refreshed via a Monitor Object driven by the injected [`WallClock`]. It never selects a provider itself.
pub struct AwsBoundCredentials {
    provider: SharedCredentialsProvider,
    cache: Refreshing<S3Credential>,
}

impl AwsBoundCredentials {
    pub fn from_provider(provider: SharedCredentialsProvider, wall: Arc<dyn WallClock>) -> Self {
        Self { provider, cache: Refreshing::new(wall, refresh_margin()) }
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
                let window = (expiry, CredentialLifetime::from(expiry.map(WallTime::from_micros)));
                Ok(credential_pair(source_step::provider_issue(
                    creds.access_key_id().to_owned(), creds.secret_access_key().to_owned(),
                    creds.session_token().map(str::to_owned), window,
                )))
            })
            .await
    }
}
