//! Storage namespaces and placement discovery for signed application deployments.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use rtdb_directory::{DeploymentRecord, Directory, MemberId, MemberRecord};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

pub(crate) async fn live_holdings(directory: &dyn Directory, members: &BTreeMap<MemberId, MemberRecord>, now_ms: i64) -> Result<Vec<DeploymentRecord>> {
    const CONCURRENT_HOLDER_QUERIES: usize = 8;
    let eligible: Vec<_> = members.values().filter(|member| member.may_hold(now_ms))
        .map(|member| member.id.clone()).collect();
    let mut eligible = eligible.into_iter();
    let mut queries = FuturesUnordered::<BoxFuture<'_, Result<Vec<DeploymentRecord>>>>::new();
    let mut deployments = BTreeMap::<String, DeploymentRecord>::new();
    loop {
        for member in eligible.by_ref().take(CONCURRENT_HOLDER_QUERIES - queries.len()) {
            queries.push(Box::pin(async move { directory.deployments_held_by(&member).await }));
        }
        let Some(found) = queries.next().await else { break };
        for record in found? {
            if deployments.get(&record.id).is_none_or(|stored| stored.version < record.version) {
                deployments.insert(record.id.clone(), record);
            }
        }
    }
    Ok(deployments.into_values().collect())
}

/// Where a cell keeps its deployments' objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum CellStorage {
    /// A directory every node of the cell can reach, such as a shared volume.
    Local { root: PathBuf },
    /// An S3 bucket (or one that speaks its protocol), the cell's objects under its configured prefix.
    S3 { config: rtdb_s3::S3Config },
    /// One logical replay and key namespace mounted over independent custody domains.
    Replicated { config: ProtectedStorage },
}

pub use rtdb_store::ProtectedStorage;

impl CellStorage {
    /// Opens the application object namespace for serving, installation, or recovery.
    pub(crate) async fn open(
        &self, io: Arc<rtdb_storage::IoRegion>, apple_sync: rtdb_storage::AppleSync,
    ) -> Result<Arc<dyn ObjectStore>> {
        match self {
            Self::Local { root } => Ok(Arc::new(
                rtdb_storage::LocalStore::open_in(root, io)?.with_apple_sync(apple_sync),
            )),
            Self::S3 { config } => {
                config.open(&ObjectKey::new("multi")?, &BTreeMap::new(), io).await
            }
            Self::Replicated { config } => config.open_replay(io, apple_sync).await,
        }
    }

    pub fn parse(spec: &str) -> rtdb_types::Result<Self> {
        if let Some(path) = spec.strip_prefix("replicas:") {
            return Ok(Self::Replicated { config: ProtectedStorage::read(std::path::Path::new(path))? });
        }
        let Some(location) = spec.strip_prefix("s3://") else { return Ok(CellStorage::Local { root: PathBuf::from(spec) }) };
        let (location, query) = location.split_once('?').unwrap_or((location, ""));
        let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
        let mut config = rtdb_s3::S3Config::new(bucket);
        config.prefix = (!prefix.trim_matches('/').is_empty()).then(|| prefix.trim_matches('/').to_owned());
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            match pair.split_once('=') {
                Some(("endpoint", endpoint)) => config.endpoint = Some(endpoint.to_owned()),
                Some(("region", region)) => config.region = Some(region.to_owned()),
                Some(("path_style", on)) => config.path_style_access_enabled = on == "true",
                _ => return Err(rtdb_types::Anomaly::incorrect("rtdb.multi/storage-spec", format!("Unknown S3 storage parameter {pair}"))),
            }
        }
        config.object_prefix(&ObjectKey::new("multi")?)?;
        Ok(CellStorage::S3 { config })
    }
}

pub(crate) fn require_storage_namespaces(record: &DeploymentRecord, namespaces: rtdb_directory::StorageNamespaces) -> Result<()> {
    match record.storage_namespaces {
        Some(stored) if stored == namespaces => Ok(()),
        Some(_) => Err(rtdb_types::Anomaly::incorrect("rtdb.multi/storage-binding-mismatch", format!("{} belongs to a different object or key namespace", record.name))),
        None => Err(rtdb_types::Anomaly::incorrect("rtdb.multi/storage-binding-missing", format!("{} has no storage binding", record.name))),
    }
}

pub(crate) fn ranked_read_replicas<'a>(record: &DeploymentRecord, members: &'a BTreeMap<MemberId, MemberRecord>, now: i64) -> Vec<&'a MemberRecord> {
    let holder = rtdb_directory::effective_holder(record, members, now);
    let nodes: Vec<_> = members.values().filter(|member| {
        holder != Some(&member.id) && record.may_place_on(member, now) && member.control_address.is_some()
            && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces))
    }).collect();
    rtdb_affinity::rank(&record.storage_identity(), &nodes, |member| member.id.as_str()).into_iter().copied().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn placement_reads_live_holdings_and_follows_holder_changes() {
        use rtdb_directory::{MemberPool, MemberRole, MemberState, MemoryDirectory};
        let directory = MemoryDirectory::new();
        let member = |id: &str, expires, pool| MemberRecord {
            assigned_writer: None, id: MemberId(id.into()), role: MemberRole::Node, address: String::new(), control_address: None,
            availability_zone: "test".into(), engine_version: "test".into(), lease_expires_at_ms: expires,
            state: MemberState::Eligible, drain_target_engine: None, pool, storage_namespaces: None, version: 1,
        };
        let members: BTreeMap<_, _> = [
            member("node", 20, MemberPool::General),
            member("isolated", 20, MemberPool::Isolation),
            member("expired", 5, MemberPool::General),
        ].into_iter().map(|member| (member.id.clone(), member)).collect();
        let mut active = DeploymentRecord::new("active", "acme", 0);
        active.holder = Some(MemberId("node".into()));
        let active = directory.create_deployment(active).await.unwrap();
        for holder in [None, Some("expired")] {
            let mut record = DeploymentRecord::new(holder.unwrap_or("parked"), "acme", 0);
            record.holder = holder.map(|id| MemberId(id.into()));
            directory.create_deployment(record).await.unwrap();
        }
        assert_eq!(live_holdings(directory.as_ref(), &members, 10).await.unwrap(), [active.clone()]);
        let mut moved = active.clone();
        moved.holder = Some(MemberId("isolated".into()));
        moved.epoch += 1;
        moved.lifecycle = rtdb_directory::Lifecycle::Quarantined;
        let moved = directory.replace_deployment(moved, active.version).await.applied().unwrap();
        assert!(directory.deployments_held_by(&MemberId("node".into())).await.unwrap().is_empty());
        assert_eq!(live_holdings(directory.as_ref(), &members, 10).await.unwrap(), [moved]);
    }

}
