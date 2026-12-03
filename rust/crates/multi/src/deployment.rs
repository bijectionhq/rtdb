//! Where a cell keeps its databases' objects: the storage domain's object namespace (SPEC §2 P2).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};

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
