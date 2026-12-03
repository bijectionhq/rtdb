//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_db::DomainStorage`, built by
//! `rtdb_server::multi::domain_storage`), which own objects, keys, install
//! and disposal. The control plane only says which log, at which epoch.

use std::sync::Arc;

use rtdb_db::{DomainStorage, MultiDatabase};
use rtdb_identity::{NodeIdentity, Role, admit_roles};
use rtdb_journal_logkeeper::{Epoch, Keepers, LogHandle};
use rtdb_server::config::NodeConfiguration;
use rtdb_types::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::agent::Residences;
use crate::peer::{Inc, stream};
use crate::worker::JobService;

/// A node's residences: databases over its own keepers handle, so every claim
/// and append carries the node's certificate.
pub async fn residences(configuration: &NodeConfiguration, identity: &NodeIdentity, keepers: &Keepers) -> Result<Arc<dyn Residences>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope()).await?;
    Ok(Arc::new(DomainResidences { storage, keepers: Some(keepers.clone()) }))
}

/// The restore drill's residences (SPEC §5.11 step 6): scratch installs only.
/// The reconciler has no keepers handle of its own, so its scratch installs
/// read the archive through storage and never reach a keeper.
pub async fn scratch_residences(configuration: &NodeConfiguration, identity: &NodeIdentity) -> Result<Arc<dyn Residences>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope()).await?;
    Ok(Arc::new(DomainResidences { storage, keepers: None }))
}

/// A worker's job service: compaction jobs from the pool's holders, over the
/// worker's verified listener. Only `node` certificates of the cell may send
/// jobs (OD-SP14).
pub async fn jobs(configuration: &NodeConfiguration, identity: &NodeIdentity) -> Result<Arc<dyn JobService>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope()).await?;
    Ok(Arc::new(Jobs { storage }))
}

struct DomainResidences {
    storage: DomainStorage,
    keepers: Option<Keepers>,
}

impl DomainResidences {
    fn log(&self, inc: Inc) -> Option<LogHandle> {
        self.keepers.as_ref().map(|keepers| keepers.log(stream(inc)))
    }
}

#[async_trait::async_trait]
impl Residences for DomainResidences {
    async fn residence(&self, inc: Inc, log: LogHandle, epoch: Epoch) -> Result<MultiDatabase> {
        self.storage.residence(inc.0, log, epoch).await
    }

    async fn scratch(&self, inc: Inc) -> Result<MultiDatabase> {
        self.storage.scratch(inc.0, self.log(inc)).await
    }

    async fn dispose(&self, inc: Inc) -> Result<()> {
        self.storage.dispose(inc.0, self.log(inc)).await
    }
}

struct Jobs {
    storage: DomainStorage,
}

#[async_trait::async_trait]
impl JobService for Jobs {
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()> {
        let tls = identity.server_config(admit_roles(identity.scope().cell, &[Role::Node]))?;
        self.storage.serve_jobs(listener, tls, cancellation).await
    }
}
