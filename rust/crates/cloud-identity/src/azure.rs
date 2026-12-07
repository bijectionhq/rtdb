use std::{path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use azure_core::credentials::TokenCredential;
use azure_identity::{
    ManagedIdentityCredential, ManagedIdentityCredentialOptions, UserAssignedId,
    WorkloadIdentityCredential, WorkloadIdentityCredentialOptions,
};
use rtdb_azure::credential_port::{AzureAuth, AzureCredential, AzureCredentialPort};
use rtdb_effects::{WallClock, WallTime};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::refresh::Refreshing;

const AZURE_STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const REFRESH_MARGIN: Duration = Duration::from_secs(60);

/// Production Azure managed identity credential source (no desktop, PowerShell, WS-Trust or CLI flows).
pub struct AzureManagedIdentitySource {
    credential: Arc<dyn TokenCredential>,
    cache: Refreshing<AzureCredential>,
}

impl AzureManagedIdentitySource {
    pub fn new(user_assigned_client_id: Option<String>, wall: Arc<dyn WallClock>) -> Result<Self> {
        let options = user_assigned_client_id.map(|client_id| ManagedIdentityCredentialOptions {
            user_assigned_id: Some(UserAssignedId::ClientId(client_id)),
            ..Default::default()
        });
        let credential = ManagedIdentityCredential::new(options).map_err(|error| {
            Anomaly::incorrect(
                "rtdb.cloud-identity/azure-credentials",
                format!("Failed to initialize Azure managed identity credential: {error}"),
            )
        })?;
        Ok(Self { credential, cache: Refreshing::new(wall, REFRESH_MARGIN) })
    }
}

#[async_trait]
impl AzureCredentialPort for AzureManagedIdentitySource {
    async fn credential(&self) -> Result<AzureCredential> {
        fetch_azure_token(&self.credential, &self.cache).await
    }
}

/// Production Azure workload identity federation source (Pass L §3.5).
pub struct AzureWorkloadFederationSource {
    credential: Arc<dyn TokenCredential>,
    cache: Refreshing<AzureCredential>,
}

impl AzureWorkloadFederationSource {
    pub fn new(
        tenant_id: Option<String>,
        client_id: Option<String>,
        token_file_path: Option<PathBuf>,
        wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let options = WorkloadIdentityCredentialOptions {
            tenant_id,
            client_id,
            token_file_path,
            ..Default::default()
        };
        let credential = WorkloadIdentityCredential::new(Some(options)).map_err(|error| {
            Anomaly::incorrect(
                "rtdb.cloud-identity/azure-credentials",
                format!("Failed to initialize Azure workload identity credential: {error}"),
            )
        })?;
        Ok(Self { credential, cache: Refreshing::new(wall, REFRESH_MARGIN) })
    }
}

#[async_trait]
impl AzureCredentialPort for AzureWorkloadFederationSource {
    async fn credential(&self) -> Result<AzureCredential> {
        fetch_azure_token(&self.credential, &self.cache).await
    }
}

async fn fetch_azure_token(
    credential: &Arc<dyn TokenCredential>,
    cache: &Refreshing<AzureCredential>,
) -> Result<AzureCredential> {
    cache
        .get_or_refresh(|| async {
            let token = credential
                .get_token(&[AZURE_STORAGE_SCOPE], None)
                .await
                .map_err(|error| {
                    Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.cloud-identity/azure-credentials",
                        format!("Azure token acquisition failed: {error}"),
                    )
                })?;
            let expires_at = Some(WallTime::from_unix_micros(
                token.expires_on.unix_timestamp().saturating_mul(1_000_000),
            ));
            Ok((
                AzureCredential {
                    auth: AzureAuth::BearerToken(token.token.secret().to_owned()),
                    expires_at,
                },
                expires_at,
            ))
        })
        .await
}

/// Static Azure credentials (storage account shared key or static bearer token).
pub struct StaticAzureCredentials {
    credential: AzureCredential,
}

impl StaticAzureCredentials {
    pub fn shared_key(account: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            credential: AzureCredential {
                auth: AzureAuth::SharedKey { account: account.into(), key: key.into() },
                expires_at: None,
            },
        }
    }

    pub fn bearer(token: impl Into<String>) -> Self {
        Self {
            credential: AzureCredential {
                auth: AzureAuth::BearerToken(token.into()),
                expires_at: None,
            },
        }
    }
}

#[async_trait]
impl AzureCredentialPort for StaticAzureCredentials {
    async fn credential(&self) -> Result<AzureCredential> {
        Ok(self.credential.clone())
    }
}

/// Developer token-file credential source for Azure Blob Storage (Pass L §3.5).
pub struct AzureTokenFileSource {
    path: PathBuf,
    wall: Arc<dyn WallClock>,
    ttl: Duration,
    cache: Refreshing<AzureCredential>,
}

impl AzureTokenFileSource {
    pub fn new(path: PathBuf, wall: Arc<dyn WallClock>, ttl: Duration) -> Self {
        Self {
            path,
            cache: Refreshing::new(Arc::clone(&wall), Duration::from_secs(5)),
            wall,
            ttl,
        }
    }
}

#[async_trait]
impl AzureCredentialPort for AzureTokenFileSource {
    async fn credential(&self) -> Result<AzureCredential> {
        self.cache
            .get_or_refresh(|| async {
                let raw = tokio::fs::read_to_string(&self.path).await.map_err(|error| {
                    Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.cloud-identity/token-file",
                        format!("Failed to read Azure token file {}: {error}", self.path.display()),
                    )
                })?;
                let token = raw.trim();
                if token.is_empty() {
                    return Err(Anomaly::incorrect(
                        "rtdb.cloud-identity/token-file",
                        "Azure token file is empty",
                    ));
                }
                let expires_at = Some(self.wall.now().saturating_add(self.ttl));
                Ok((
                    AzureCredential {
                        auth: AzureAuth::BearerToken(token.to_owned()),
                        expires_at,
                    },
                    expires_at,
                ))
            })
            .await
    }
}
