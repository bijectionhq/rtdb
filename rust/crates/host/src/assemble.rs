//! The one way to obtain a running process (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine once
//! and builds the log tier from the providers' keeper boundary. No caller chooses engine parts; [`Providers`] is the
//! only variation between production and test.

use rtdb_identity::PoolRole;
use rtdb_value::error::{Anomaly, Result};

use crate::driver::HostDriver;
use crate::handle::HostHandle;
use crate::providers::Providers;
use crate::spec::{ProcessSpec, Role};

/// Assembles the process `spec` describes over `providers`. Run the returned driver to run the process.
pub async fn assemble(spec: ProcessSpec, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    certified_as(&spec.role, &providers)?;
    match (spec.role, providers) {
        (Role::Node(sections), Providers::Node(providers)) => crate::process::start_node(sections, providers).await,
        (Role::Worker(sections), Providers::Worker(providers)) => crate::worker::start_worker(sections, providers).await,
        (Role::Ingress(sections), Providers::Ingress(providers)) => crate::process::start_ingress(sections, providers).await,
        (Role::Control(sections), Providers::Control(providers)) => crate::control::start_control(sections, providers).await,
        (Role::Follower(sections), Providers::Follower(providers)) => crate::follower::start_follower(sections, providers).await,
        (role, providers) => Err(Anomaly::from_code(crate::errors::ROLE_MISMATCH, format!("Process role {} does not match {} providers", role.name(), providers.role_name()))),
    }
}

/// A process runs as what its certificate names it, never as what its configuration asks: a read follower's
/// certificate starts only a follower, and a member's only a node, worker or control process. The edge holds no
/// certificate.
fn certified_as(role: &Role, providers: &Providers) -> Result<()> {
    let certified = match providers {
        Providers::Node(providers) => providers.identity.role(),
        Providers::Worker(providers) => providers.identity.role(),
        Providers::Control(providers) => providers.identity.role(),
        Providers::Follower(providers) => providers.identity.role(),
        Providers::Ingress(_) => return Ok(()),
    };
    let follower = matches!(role, Role::Follower(_));
    if follower != (certified == PoolRole::Follower) {
        return Err(Anomaly::from_code(
            crate::errors::CERTIFICATE_ROLE,
            format!("A {} process cannot run under a {certified:?} certificate", role.name()),
        ));
    }
    Ok(())
}
