use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use bijection_object_store::{Cloud, ObjectStore, azure::{Authorization, Azure}};
use bijection_outbound::signing::{azure_date, azure_shared_key, bearer};
use bytes::Bytes;
use http::Request;
use bijection_effects::{Entropy, WallClock};
use rtdb_blob::{Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, StorageRoot, WHOLE_OBJECT_BYTES, provider::{Driver, Provider}};
use rtdb_outbound::{HttpClient, Infrastructure};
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

    async fn probe(&self) -> Result<()> {
        let mut url = self.url.clone();
        url.query_pairs_mut().append_pair("restype", "container");
        let mut request = Request::get(url.as_str()).header("x-ms-version", "2023-11-03")
            .body(Bytes::new()).map_err(refused)?;
        azure_date(&mut request, self.ports.wall.now()).map_err(refused)?;
        match self.authorization().await? {
            Authorization::Bearer(token) => bearer(&mut request, &token),
            Authorization::SharedKey { account, key } => azure_shared_key(&mut request, &account, &key),
        }.map_err(refused)?;
        let response = self.client.send(request, TIMEOUT, 1 << 20).await.map_err(refused)?;
        if !response.status().is_success() { return Err(refused(response.status())); }
        for name in ["x-ms-has-immutability-policy", "x-ms-versioning-enabled", "x-ms-has-legal-hold"] {
            if response.headers().get(name).is_some_and(|v| !v.as_bytes().eq_ignore_ascii_case(b"false")) {
                return Err(refused("Container requires physical version or retention operations"));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Driver for Container {
    async fn objects(&self) -> Result<Arc<dyn ObjectStore>> {
        let driver = Azure::new(self.url.clone(), self.authorization().await?, self.ports.wall.clone(), self.ports.entropy.clone())
            .map_err(|e| Error::Unsent(format!("{e:?}")))?;
        Ok(Arc::new(Cloud::new(driver, self.client.clone(), TIMEOUT, WHOLE_OBJECT_BYTES)))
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
    let mut url = resolved.endpoint;
    url.path_segments_mut().map_err(|_| refused("Invalid endpoint"))?.pop_if_empty().push(&config.container);
    let driver = Arc::new(Container { client, credentials, url, account: resolved.account, ports });
    let container = driver.clone();
    io.run_async(&ReadContext::foreground(), async move { container.probe().await }).await?;
    Provider::remote(driver, prefix, io, namespace, "azure", "azure:no-immutability".into(), StageExpiry {
        observed: "azure:uncommitted-blocks:7d".into(), max_age: Duration::from_secs(7 * 86400),
    })
}
