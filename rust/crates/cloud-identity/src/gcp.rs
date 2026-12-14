use std::{num::NonZeroU64, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_effects::{WallClock, WallTime};
use rtdb_gcs::credential_port::{GcsCredential, GcsCredentialPort};
use rtdb_identity::network::GoogleMetadata;
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

use crate::refresh::Refreshing;

/// Credentials for the managed service account, refreshed through the bound metadata port.
pub struct GcpMetadataSource {
    metadata: GoogleMetadata,
    wall: Arc<dyn WallClock>,
    cache: Refreshing<GcsCredential>,
}

impl GcpMetadataSource {
    pub fn new(metadata: GoogleMetadata, wall: Arc<dyn WallClock>) -> Self {
        Self {
            metadata,
            cache: Refreshing::new(Arc::clone(&wall), Duration::from_secs(30)),
            wall,
        }
    }
}

#[derive(Deserialize)]
struct MetadataToken {
    access_token: String,
    expires_in: NonZeroU64,
    token_type: String,
}

#[async_trait]
impl GcsCredentialPort for GcpMetadataSource {
    async fn credential(&self) -> Result<GcsCredential> {
        self.cache
            .get_or_refresh(|| async {
                let requested_at = self.wall.now();
                let response = self.metadata.token_response()
                    .await
                    .map_err(|_| metadata_error("Google metadata token exchange failed"))?;
                let mut flavors = response.headers.iter()
                    .filter(|(name, _)| name.eq_ignore_ascii_case("metadata-flavor"))
                    .map(|(_, value)| value.as_str());
                if response.status != 200 || flavors.next() != Some("Google") || flavors.next().is_some() {
                    return Err(metadata_error("Google metadata did not confirm the token exchange"));
                }
                let token: MetadataToken = serde_json::from_slice(&response.body)
                    .map_err(|_| metadata_error("Google metadata returned an invalid token response"))?;
                if !token.token_type.eq_ignore_ascii_case("Bearer") || token.access_token.is_empty()
                    || token.access_token.bytes().any(|byte| !byte.is_ascii_graphic())
                {
                    return Err(metadata_error("Google metadata did not return a Bearer token"));
                }
                let received_at = self.wall.now();
                let expires_at = requested_at.checked_add(Duration::from_secs(token.expires_in.get()))
                    .filter(|expiry| requested_at <= received_at && received_at < *expiry)
                    .ok_or_else(|| metadata_error("Google metadata token has no live expiry"))?;
                let credential = GcsCredential {
                    bearer_token: token.access_token, user_project: None, expires_at: Some(expires_at),
                };
                Ok((credential, Some(expires_at)))
            })
            .await
    }
}

fn metadata_error(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::GCP_CREDENTIALS, message)
}

/// Static GCS bearer credentials supplied explicitly by host configuration.
pub struct StaticGcsCredentials {
    credential: GcsCredential,
}

impl StaticGcsCredentials {
    pub fn new(bearer_token: impl Into<String>, user_project: Option<String>) -> Self {
        Self {
            credential: GcsCredential {
                bearer_token: bearer_token.into(),
                user_project,
                expires_at: None,
            },
        }
    }
}

#[async_trait]
impl GcsCredentialPort for StaticGcsCredentials {
    async fn credential(&self) -> Result<GcsCredential> {
        Ok(self.credential.clone())
    }
}

/// Developer token-file credential source for GCS (Pass L §3.5).
pub struct GcpTokenFileSource {
    path: PathBuf,
    user_project: Option<String>,
    wall: Arc<dyn WallClock>,
    ttl: Duration,
    cache: Refreshing<GcsCredential>,
}

impl GcpTokenFileSource {
    pub fn new(
        path: PathBuf,
        user_project: Option<String>,
        wall: Arc<dyn WallClock>,
        ttl: Duration,
    ) -> Self {
        Self {
            path,
            user_project,
            cache: Refreshing::new(Arc::clone(&wall), Duration::from_secs(5)),
            wall,
            ttl,
        }
    }
}

#[async_trait]
impl GcsCredentialPort for GcpTokenFileSource {
    async fn credential(&self) -> Result<GcsCredential> {
        self.cache
            .get_or_refresh(|| async {
                let raw = tokio::fs::read_to_string(&self.path).await.map_err(|error| {
                    Anomaly::from_code(crate::errors::TOKEN_FILE_UNREADABLE, format!("Failed to read GCP token file {}: {error}", self.path.display()))
                })?;
                let token = raw.trim();
                if token.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::TOKEN_FILE, "GCP token file is empty"));
                }
                let expires_at = Some(self.wall.now().saturating_add(self.ttl));
                Ok((
                    GcsCredential {
                        bearer_token: token.to_owned(),
                        user_project: self.user_project.clone(),
                        expires_at,
                    },
                    expires_at,
                ))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_identity::network::{GoogleCredentials, GoogleStorage, bind};
    use rtdb_net::{MemoryNetwork, Network};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[test]
    fn managed_google_refresh_uses_only_the_bound_metadata_target() {
        let effects = DeterministicEffects::new(Seed(81), FaultPlan::empty()).unwrap();
        let wall = Arc::clone(effects.effects().wall());
        let network: Arc<dyn Network> =
            Arc::new(MemoryNetwork::new(Arc::clone(effects.effects().monotonic())));
        effects.block_on(async move {
            let mut metadata = network.bind("169.254.169.254:80".parse().unwrap()).await.unwrap();
            let ports = bind(
                GoogleStorage::<()> {
                    object_origin: "http://objects.example:8080".into(),
                    anchors: None,
                    credentials: GoogleCredentials::Managed(()),
                },
                &network,
                &MemoryBudget::new(1 << 20),
            ).unwrap();
            assert!(ports.objects.admit_origin("http://metadata.google.internal").is_err());
            assert!(ports.objects.admit_origin("http://objects.example:8081").is_err());
            let GoogleCredentials::Managed(credential_port) = ports.credentials else {
                panic!("metadata was selected");
            };
            let source = GcpMetadataSource::new(credential_port, wall);
            let serve = async {
                for (token, ttl, flavor) in [("first", 10, "Google"), ("second", 3600, "Google")] {
                    let mut stream = BufReader::new(metadata.accept().await.unwrap());
                    let mut request = String::new();
                    loop {
                        assert_ne!(stream.read_line(&mut request).await.unwrap(), 0);
                        if request.ends_with("\r\n\r\n") { break; }
                    }
                    assert!(request.starts_with("GET /computeMetadata/v1/instance/service-accounts/default/token HTTP/1.1\r\n"));
                    assert!(request.to_ascii_lowercase().contains("\r\nmetadata-flavor: google\r\n"));
                    assert!(!request.to_ascii_lowercase().contains("\r\nauthorization:"));
                    let body = format!(r#"{{"access_token":"{token}","expires_in":{ttl},"token_type":"Bearer"}}"#);
                    stream.get_mut().write_all(format!(
                        "HTTP/1.1 200 OK\r\nMetadata-Flavor: {flavor}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    ).as_bytes()).await.unwrap();
                }
            };
            let obtain = async {
                assert_eq!(source.credential().await.unwrap().bearer_token, "first");
                assert_eq!(source.credential().await.unwrap().bearer_token, "second");
                assert_eq!(source.credential().await.unwrap().bearer_token, "second");
            };
            tokio::join!(serve, obtain);
        });
    }
}
