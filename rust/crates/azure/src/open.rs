use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use bijection_object_store::{Cloud, ObjectStore, VersionedObjects, azure::{Authorization, Azure}};
use bijection_effects::{Entropy, WallClock};
use rtdb_blob::{
    Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, StorageRoot, WHOLE_OBJECT_BYTES,
    provider::{Driver, Provider, Storage, versions::VersionDriver},
};
use rtdb_outbound::{HttpClient, Infrastructure};
use rtdb_storage_encoding::position::ObjectNamespace;
use url::Url;
use zeroize::Zeroizing;

use crate::{AzureConfig, connection::resolve_endpoint, credential_port::{AzureAuth, AzureCredentialPort}};

const TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone)]
pub struct AzurePorts {
    pub wall: Arc<dyn WallClock>,
    pub entropy: Arc<dyn Entropy>,
}

struct Container {
    client: bijection_outbound::HttpClient,
    credentials: Arc<dyn AzureCredentialPort>,
    url: Url,
    account: String,
    ports: AzurePorts,
}

fn refused(e: impl std::fmt::Display) -> Error { Error::probe_refused("azure", e.to_string()) }

impl Container {
    async fn authorization(&self) -> Result<Authorization> {
        let credential = self.credentials.credential().await.map_err(|e| Error::Unsent(e.to_string()))?;
        Ok(match &credential.auth {
            AzureAuth::BearerToken(token) => Authorization::Bearer(Zeroizing::new(token.clone())),
            AzureAuth::SharedKey { account, key } => {
                if account != &self.account { return Err(refused("Shared key belongs to a different account")); }
                let key = Zeroizing::new(STANDARD.decode(key).map_err(|_| refused("Invalid account key"))?);
                Authorization::SharedKey { account: account.clone(), key }
            }
        })
    }

    async fn cloud(&self, limit: usize) -> Result<Cloud<Azure>> {
        let driver = Azure::new(self.url.clone(), self.authorization().await?, self.ports.wall.clone(), self.ports.entropy.clone())
            .map_err(|e| Error::Unsent(format!("{e:?}")))?;
        Ok(Cloud::new(driver, self.client.clone(), TIMEOUT, limit))
    }
}

#[async_trait]
impl Driver for Container {
    async fn objects(&self) -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(self.cloud(WHOLE_OBJECT_BYTES).await?))
    }
}

#[async_trait]
impl VersionDriver for Container {
    async fn versions(&self) -> Result<Arc<dyn VersionedObjects>> {
        Ok(Arc::new(self.cloud(WHOLE_OBJECT_BYTES).await?))
    }
}

pub(super) async fn probe(
    config: &AzureConfig, http: HttpClient<Infrastructure>, credentials: Arc<dyn AzureCredentialPort>,
    io: Arc<IoRegion>, ports: AzurePorts,
) -> Result<Arc<Provider>> {
    let resolved = resolve_endpoint(config)?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let client = http.for_origin(resolved.endpoint.as_str()).map_err(refused)?;
    let namespace = NamespaceId::from_probe(format!("azure:{}:{}:{}", resolved.endpoint, resolved.account, config.container));
    let mut url = resolved.endpoint.clone();
    url.path_segments_mut().map_err(|_| refused("Invalid endpoint"))?.pop_if_empty().push(&config.container);
    let entropy = Arc::clone(&ports.entropy);
    let driver = Arc::new(Container { client, credentials, url, account: resolved.account, ports });
    let container = driver.clone();
    let meta = io.run_async(&ReadContext::foreground(), async move {
        container.cloud(1 << 20).await?.container_metadata().await.map_err(|e| refused(format!("{e:?}")))
    }).await?;
    if meta.has_immutability_policy != Some(false) || meta.has_legal_hold != Some(false) {
        return Err(refused("Container must report no immutability policy and no legal hold"));
    }
    let storage = match meta.versioning_enabled {
        Some(true) => Storage::Versioned {
            driver,
            namespace: ObjectNamespace { bucket: config.container.clone(), endpoint: Some(resolved.endpoint.to_string()), region: None },
        },
        Some(false) => Storage::Unversioned(driver),
        None => return Err(refused("Unknown container versioning state")),
    };
    Ok(Provider::remote(storage, prefix, io, entropy, namespace, "azure", "azure:no-immutability".into(), StageExpiry {
        observed: "azure:uncommitted-blocks:7d".into(), max_age: Duration::from_secs(7 * 86400),
    }))
}
