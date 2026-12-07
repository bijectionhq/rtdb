use std::fmt::Debug;
use std::sync::Arc;

use rtdb_auth::Principal;
use rtdb_native_api::deployment::DeploymentLifecycle;

use crate::protocol::{HeadsBackend, LifecycleBackend};

/// The cell-plane lifecycle route: hands each authenticated principal a backend forwarding to the
/// control plane, and serves `rtdb.admin.v1` CreateDeployment / DeleteDeployment.
pub trait AdapterLifecycleRoute: DeploymentLifecycle + Debug {
    fn bind(&self, principal: &Principal) -> Option<Box<dyn LifecycleBackend>>;
}

/// The cell-plane batched head read route: hands each authenticated principal a backend that
/// authorizes every database it answers as a read of that database.
pub trait AdapterHeadsRoute: Debug + Send + Sync {
    fn bind(&self, principal: Arc<Principal>, writer_epoch: Option<u64>) -> Box<dyn HeadsBackend>;
}
