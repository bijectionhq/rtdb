//! Admission for the deployment's bearer-token buckets.
//! Refresh changes only the authorization of the already granted foundation pool.
use std::{path::Path, sync::Arc, time::Duration};

use bijection_object_store::{Cloud, RegisterError, azure::{Authorization, Azure}, gcs::Gcs};
use bijection_outbound::HttpClient;
use rtdb_unit_contract::{Error, Result, StorageRoot};
use rtdb_blob::{
    IoRegion, NamespaceId, ReadContext, StageExpiry, WHOLE_OBJECT_BYTES,
    provider::{Provider, Storage, versions::{History, Source, VersionedStore}},
};
use rtdb_effects::Effects;
use rtdb_net::TcpNetwork;
use rtdb_outbound::{InfrastructureEndpoint, TrustAnchors};
use rtdb_storage_encoding::position::ObjectNamespace;
use url::Url;
use zeroize::Zeroizing;

use super::object_token::ObjectToken;

const TIMEOUT: Duration = Duration::from_secs(120);
const METADATA_LIMIT: usize = 1 << 20;
const WEEK: Duration = Duration::from_secs(7 * 86400);

pub(super) struct Grant {
    origin: Url,
    client: HttpClient,
    token: ObjectToken,
}

impl Grant {
    pub(super) fn bind(origin: &str, ca: &str, token: &Path, effects: &Effects) -> rtdb_value::error::Result<Self> {
        let endpoint = InfrastructureEndpoint::new(origin, Some(TrustAnchors::from_pem(ca.as_bytes())?))?;
        let client = endpoint.bind(Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic()))))?;
        let origin = Url::parse(origin).map_err(|_| crate::deployment::invalid("Invalid object endpoint"))?;
        Ok(Self { origin, client, token: ObjectToken::new(token.to_owned(), effects.wall().clone()) })
    }

    async fn authorized<D: Send + 'static>(
        self, build: impl Fn(Zeroizing<String>) -> std::result::Result<D, RegisterError> + Send + Sync + 'static,
    ) -> Result<(Cloud<D>, Source)>
    where
        Cloud<D>: VersionedStore + 'static,
    {
        let grant = Arc::new(self);
        let build = Arc::new(build);
        let open = move |limit| {
            let (grant, build) = (grant.clone(), build.clone());
            async move {
                let token = grant.token.read().await.map_err(|e| Error::Unsent(e.to_string()))?;
                let driver = build(token).map_err(|e| Error::Unsent(format!("{e:?}")))?;
                Ok::<_, Error>(Cloud::new(driver, grant.client.clone(), TIMEOUT, limit))
            }
        };
        let probe = open(METADATA_LIMIT).await?;
        let source = Source::Bearer(Arc::new(move || {
            let next = open(WHOLE_OBJECT_BYTES);
            Box::pin(async move { Ok(Arc::new(next.await?) as Arc<dyn VersionedStore>) })
        }));
        Ok((probe, source))
    }
}

pub(super) async fn azure(
    grant: Grant, account: &str, container: &str, prefix: Option<&str>, io: Arc<IoRegion>, effects: &Effects,
) -> Result<Arc<Provider>> {
    let refused = |why: &str| Error::probe_refused("azure", why.to_owned());
    let prefix = StorageRoot::root().object_prefix(prefix)?;
    let namespace = NamespaceId::from_probe(format!("azure:{}:{account}:{container}", grant.origin));
    let endpoint = grant.origin.to_string();
    let mut url = grant.origin.clone();
    url.path_segments_mut().map_err(|_| refused("Invalid endpoint"))?.pop_if_empty().push(container);
    let (wall, entropy) = (effects.wall().clone(), effects.entropy().clone());
    let (meta, source) = io.run_async(&ReadContext::foreground(), async move {
        let (probe, source) = grant.authorized(move |token| {
            Azure::new(url.clone(), Authorization::Bearer(token), wall.clone(), entropy.clone())
        }).await?;
        let meta = probe.container_metadata().await.map_err(|e| refused(&format!("{e:?}")))?;
        Ok((meta, source))
    }).await?;
    if meta.has_immutability_policy != Some(false) || meta.has_legal_hold != Some(false) {
        return Err(refused("Container must report no immutability policy and no legal hold"));
    }
    let history = match meta.versioning_enabled {
        Some(true) => History::Versions(ObjectNamespace { bucket: container.into(), endpoint: Some(endpoint), region: None }),
        Some(false) => History::Current,
        None => return Err(refused("Unknown container versioning state")),
    };
    Ok(Provider::remote(Storage::Cloud(source, history), prefix, io, effects.entropy().clone(), namespace,
        "azure", "azure:no-immutability".into(), StageExpiry { observed: "azure:uncommitted-blocks:7d".into(), max_age: WEEK }))
}

pub(super) async fn gcs(
    grant: Grant, project: &str, bucket: &str, prefix: Option<&str>, payer: Option<String>, io: Arc<IoRegion>, effects: &Effects,
) -> Result<Arc<Provider>> {
    let refused = |why: &str| Error::probe_refused("gcs", why.to_owned());
    let prefix = StorageRoot::root().object_prefix(prefix)?;
    let endpoint = grant.origin.to_string();
    let (origin, name) = (grant.origin.clone(), bucket.to_owned());
    let billed = payer.is_some();
    let (meta, source) = io.run_async(&ReadContext::foreground(), async move {
        let (probe, source) = grant.authorized(move |token| {
            let driver = Gcs::new(origin.clone(), name.clone(), token)?;
            match &payer {
                Some(project) => driver.with_user_project(project.as_str()),
                None => Ok(driver),
            }
        }).await?;
        let meta = probe.bucket_metadata().await.map_err(|e| refused(&format!("{e:?}")))?;
        Ok((meta, source))
    }).await?;
    if meta.billing.as_ref().is_some_and(|billing| billing.requester_pays) && !billed {
        return Err(refused("Requester-pays bucket requires a billing project"));
    }
    if meta.object_retention.is_some() || meta.retention_policy.is_some()
        || meta.default_event_based_hold == Some(true)
        || meta.soft_delete_policy.as_ref().is_some_and(|p| p.retention_duration_seconds != "0")
    {
        return Err(refused("Bucket retains deleted objects or requires retention operations"));
    }
    let location = meta.location.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| refused("Missing bucket location"))?;
    let namespace = NamespaceId::from_probe(format!("gcs:{endpoint}:{project}:{location}:{bucket}"));
    let history = if meta.versioning.as_ref().is_some_and(|v| v.enabled) {
        History::Versions(ObjectNamespace { bucket: bucket.into(), endpoint: Some(endpoint), region: Some(location.into()) })
    } else {
        History::Generations
    };
    Ok(Provider::remote(Storage::Cloud(source, history), prefix, io, effects.entropy().clone(), namespace,
        "gcs", "gcs:no-object-retention".into(), StageExpiry { observed: "gcs:resumable:7d".into(), max_age: WEEK }))
}

#[cfg(test)]
mod tests;
