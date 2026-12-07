use std::{path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use google_cloud_auth::credentials::{Builder, CacheableResource, Credentials};
use rtdb_effects::{WallClock, WallTime};
use rtdb_gcs::credential_port::{GcsCredential, GcsCredentialPort};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::refresh::Refreshing;

/// Production GCP Application Default Credentials source (Pass L §3.5).
pub struct GcpAdcSource {
    credentials: Credentials,
    wall: Arc<dyn WallClock>,
    cache: Refreshing<GcsCredential>,
}

impl GcpAdcSource {
    pub fn from_credentials(credentials: Credentials, wall: Arc<dyn WallClock>) -> Self {
        Self {
            credentials,
            cache: Refreshing::new(Arc::clone(&wall), Duration::from_secs(30)),
            wall,
        }
    }

    pub fn default_adc(wall: Arc<dyn WallClock>) -> Result<Self> {
        let credentials = Builder::default().build().map_err(|error| {
            Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.cloud-identity/gcp-credentials",
                format!("Failed to initialize GCP Application Default Credentials: {error}"),
            )
        })?;
        Ok(Self::from_credentials(credentials, wall))
    }
}

#[async_trait]
impl GcsCredentialPort for GcpAdcSource {
    async fn credential(&self) -> Result<GcsCredential> {
        self.cache
            .get_or_refresh(|| async {
                let headers = match self
                    .credentials
                    .headers(http::Extensions::new())
                    .await
                    .map_err(|error| {
                        Anomaly::new(
                            AnomalyCategory::Unavailable,
                            "rtdb.cloud-identity/gcp-credentials",
                            format!("GCP ADC header fetch failed: {error}"),
                        )
                    })? {
                    CacheableResource::New { data, .. } => data,
                    CacheableResource::NotModified => {
                        return Err(Anomaly::new(
                            AnomalyCategory::Unavailable,
                            "rtdb.cloud-identity/gcp-credentials",
                            "GCP ADC omitted headers without cache tag",
                        ));
                    }
                };
                let bearer = headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .ok_or_else(|| {
                        Anomaly::new(
                            AnomalyCategory::Unavailable,
                            "rtdb.cloud-identity/gcp-credentials",
                            "GCP ADC did not return a Bearer token",
                        )
                    })?
                    .to_owned();
                let user_project = headers
                    .get("x-goog-user-project")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let expires_at = Some(self.wall.now().saturating_add(Duration::from_secs(300)));
                Ok((GcsCredential { bearer_token: bearer, user_project, expires_at }, expires_at))
            })
            .await
    }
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
                    Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.cloud-identity/token-file",
                        format!("Failed to read GCP token file {}: {error}", self.path.display()),
                    )
                })?;
                let token = raw.trim();
                if token.is_empty() {
                    return Err(Anomaly::incorrect(
                        "rtdb.cloud-identity/token-file",
                        "GCP token file is empty",
                    ));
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
