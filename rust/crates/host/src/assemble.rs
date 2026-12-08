//! The one way to obtain a running process (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine once
//! and builds the log tier from the providers' keeper boundary. No caller chooses engine parts; [`Providers`] is the
//! only variation between production and test.

use rtdb_value::error::{Anomaly, Result};

use crate::driver::HostDriver;
use crate::handle::HostHandle;
use crate::providers::Providers;
use crate::spec::{ProcessSpec, Role};

/// The `Providers` variant does not match the `ProcessSpec`'s `Role`.
pub const ROLE_MISMATCH: &str = "rtdb.host/role-mismatch";

/// Assembles the process `spec` describes over `providers`. Run the returned driver to run the process.
pub async fn assemble(spec: ProcessSpec, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    match (spec.role, providers) {
        (Role::Node(sections), Providers::Node(providers)) => crate::process::start_node(sections, providers).await,
        (Role::Worker(sections), Providers::Worker(providers)) => crate::worker::start_worker(sections, providers).await,
        (Role::Ingress(sections), Providers::Ingress(providers)) => crate::process::start_ingress(sections, providers).await,
        (Role::Control(sections), Providers::Control(providers)) => crate::control::start_control(sections, providers).await,
        (role, providers) => Err(Anomaly::incorrect(
            ROLE_MISMATCH,
            format!("Process role {} does not match {} providers", role.name(), providers.role_name()),
        )),
    }
}
