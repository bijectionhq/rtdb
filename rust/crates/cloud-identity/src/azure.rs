use std::{path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use azure_core::{
    cloud::CustomConfiguration,
    credentials::TokenCredential,
    error::ErrorKind,
    http::{AsyncRawResponse, Body, ClientOptions, HttpClient, Request, Transport,
        headers::{HeaderName, HeaderValue, Headers}},
};
use azure_identity::{
    ClientAssertionCredentialOptions, ManagedIdentityCredential, ManagedIdentityCredentialOptions, UserAssignedId,
    WorkloadIdentityCredential, WorkloadIdentityCredentialOptions,
};
use rtdb_azure::credential_port::{AzureAuth, AzureCredential, AzureCredentialPort};
use rtdb_effects::{WallClock, WallTime};
use rtdb_identity::network::AzureCredentialTransport;
use rtdb_value::error::{Anomaly, Kind, Result};

use crate::refresh::Refreshing;

const AZURE_STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const REFRESH_MARGIN: Duration = Duration::from_secs(60);

struct BoundTransport(AzureCredentialTransport);

impl std::fmt::Debug for BoundTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RTDB Azure credential transport")
    }
}

#[async_trait]
impl HttpClient for BoundTransport {
    async fn execute_request(&self, request: &Request) -> azure_core::Result<AsyncRawResponse> {
        let Body::Bytes(body) = request.body() else {
            return Err(azure_core::Error::with_message(ErrorKind::Other, "Azure credential HTTP requires a buffered request"));
        };
        let mut outgoing = http::Request::builder()
            .method(request.method().as_str())
            .uri(request.url().as_str());
        for (name, value) in request.headers().iter() {
            outgoing = outgoing.header(name.as_str(), value.as_str());
        }
        let outgoing = outgoing.body(body.clone()).map_err(|_| {
            azure_core::Error::with_message(ErrorKind::Other, "Invalid Azure credential request")
        })?;
        let response = self.0.send(outgoing).await.map_err(|error| {
            let kind = if matches!(error.code.kind, Kind::Unavailable(_)) { ErrorKind::Io } else { ErrorKind::Other };
            azure_core::Error::with_message(kind, error.to_string())
        })?;
        let headers = response.headers.into_iter().map(|(name, value)| {
            (HeaderName::from(name), HeaderValue::from(value))
        }).collect::<std::collections::HashMap<_, _>>();
        Ok(AsyncRawResponse::from_bytes(response.status.into(), Headers::from(headers), response.body))
    }
}

/// Production Azure managed identity credential source (no desktop, PowerShell, WS-Trust or CLI flows).
pub struct AzureManagedIdentitySource {
    credential: Arc<dyn TokenCredential>,
    cache: Refreshing<AzureCredential>,
}

impl AzureManagedIdentitySource {
    pub fn new(
        user_assigned_client_id: Option<String>,
        transport: AzureCredentialTransport,
        wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let options = ManagedIdentityCredentialOptions {
            user_assigned_id: user_assigned_client_id.map(UserAssignedId::ClientId),
            client_options: ClientOptions {
                transport: Some(Transport::new(Arc::new(BoundTransport(transport)))),
                ..Default::default()
            },
            ..Default::default()
        };
        let credential = ManagedIdentityCredential::new(Some(options)).map_err(|error| {
            Anomaly::from_code(crate::errors::AZURE_CREDENTIALS, format!("Failed to initialize Azure managed identity credential: {error}"))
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
        tenant_id: String,
        client_id: String,
        token_file_path: PathBuf,
        authority_host: String,
        transport: AzureCredentialTransport,
        wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let mut cloud = CustomConfiguration::default();
        cloud.authority_host = authority_host;
        let options = WorkloadIdentityCredentialOptions {
            tenant_id: Some(tenant_id),
            client_id: Some(client_id),
            token_file_path: Some(token_file_path),
            credential_options: ClientAssertionCredentialOptions {
                client_options: ClientOptions {
                    transport: Some(Transport::new(Arc::new(BoundTransport(transport)))),
                    cloud: Some(Arc::new(cloud.into())),
                    ..Default::default()
                },
            },
            ..Default::default()
        };
        let credential = WorkloadIdentityCredential::new(Some(options)).map_err(|error| {
            Anomaly::from_code(crate::errors::AZURE_CREDENTIALS, format!("Failed to initialize Azure workload identity credential: {error}"))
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
                    Anomaly::from_code(crate::errors::AZURE_TOKEN, format!("Azure token acquisition failed: {error}"))
                })?;
            let expires_at = Some(WallTime::from_micros(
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
                    Anomaly::from_code(crate::errors::TOKEN_FILE_UNREADABLE, format!("Failed to read Azure token file {}: {error}", self.path.display()))
                })?;
                let token = raw.trim();
                if token.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::TOKEN_FILE, "Azure token file is empty"));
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

#[cfg(test)]
mod tests {
    use super::*;
    use azure_core::http::{Method, Url};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_identity::network::{AzureCredentialEndpoint, AzureStorage, bind};
    use rtdb_net::{MemoryNetwork, Network};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[test]
    fn azure_sdk_transport_keeps_the_exact_managed_token_endpoint() {
        let effects = DeterministicEffects::new(Seed(82), FaultPlan::empty()).unwrap();
        let network: Arc<dyn Network> =
            Arc::new(MemoryNetwork::new(Arc::clone(effects.effects().monotonic())));
        effects.block_on(async move {
            let mut metadata = network.bind("169.254.129.5:8081".parse().unwrap()).await.unwrap();
            let ports = bind(
                AzureStorage {
                    object_origin: "http://objects.example:8080".into(),
                    object_anchors: None,
                    credential_endpoint: Some(AzureCredentialEndpoint::AppService {
                        url: "http://169.254.129.5:8081/token".into(), anchors: None,
                    }),
                },
                &network,
                &MemoryBudget::new(1 << 20),
            ).unwrap();
            assert!(ports.objects.admit_origin("http://169.254.129.5:8081/token").is_err());
            let transport = BoundTransport(ports.credential.unwrap());
            for url in [
                "http://169.254.129.5:8081/other",
                "http://169.254.129.5:8082/token",
                "http://objects.example:8080/token",
            ] {
                let request = Request::new(Url::parse(url).unwrap(), Method::Get);
                assert!(transport.execute_request(&request).await.is_err());
            }
            let mut request = Request::new(Url::parse("http://169.254.129.5:8081/token?resource=storage").unwrap(), Method::Get);
            request.insert_header(HeaderName::from_static("x-identity-header"), HeaderValue::from_static("fixture"));
            let serve = async {
                let mut stream = BufReader::new(metadata.accept().await.unwrap());
                let mut request = String::new();
                while !request.ends_with("\r\n\r\n") {
                    assert_ne!(stream.read_line(&mut request).await.unwrap(), 0);
                }
                assert!(request.starts_with("GET /token?resource=storage HTTP/1.1\r\n"));
                assert!(request.to_ascii_lowercase().contains("\r\nx-identity-header: fixture\r\n"));
                stream.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
            };
            let (response, ()) = tokio::join!(transport.execute_request(&request), serve);
            assert_eq!(response.unwrap().status(), azure_core::http::StatusCode::Ok);
        });
    }
}
