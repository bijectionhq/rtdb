//! The one way to obtain a running process (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine once
//! and builds the log tier from the providers' keeper boundary. No caller chooses engine parts; [`Providers`] is the
//! only variation between production and test.

use std::sync::Arc;

use rtdb_identity::ProcessKind;
use rtdb_value::error::{Anomaly, Result};

use crate::driver::HostDriver;
use crate::handle::HostHandle;
#[cfg(feature = "servers")]
use crate::health::{HealthConfig, HealthDriver};
use crate::providers::Providers;
use crate::spec::{ProcessSpec, Role};

/// Assembles the process `spec` describes over `providers`. Run the returned driver to run the process.
pub async fn assemble(spec: ProcessSpec, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    certified_as(&spec.role, &providers)?;
    match &spec.role {
        Role::Node(sections) => {
            sections.configuration.validate_client_auth()?;
            sections.configuration.require_bound_local_root_loopback(Some(sections.client))?;
            sections.configuration.require_bound_local_root_loopback(Some(sections.peer))?;
        }
        Role::Follower(sections) => {
            sections.configuration.validate_client_auth()?;
            sections.configuration.require_bound_local_root_loopback(Some(sections.peer))?;
        }
        _ => {}
    }
    match &spec.role {
        Role::Node(sections) => {
            sections.configuration.validate_analytical()?;
            let _ = sections.configuration.domain_storage.cold_tier.to_policy()?;
        }
        Role::Follower(sections) => {
            sections.configuration.validate_analytical()?;
            let _ = sections.configuration.domain_storage.cold_tier.to_policy()?;
        }
        Role::Worker(sections) => {
            let _ = sections.configuration.domain_storage.cold_tier.to_policy()?;
        }
        _ => {}
    }
    let mut supervision = HostDriver::supervise();
    #[cfg(feature = "servers")]
    if let Some(address) = spec.probe {
        let network = match &providers {
            Providers::Node(p) => &p.network,
            Providers::Worker(p) => &p.network,
            Providers::Ingress(p) => &p.network,
            Providers::Control(p) => &p.network,
            Providers::Follower(p) => &p.network,
        };
        let config = HealthConfig { address: address.into(), ..Default::default() };
        let memory = match &spec.role {
            Role::Node(s) => Arc::clone(&s.memory),
            Role::Worker(s) => Arc::clone(&s.memory),
            Role::Follower(s) => Arc::clone(&s.memory),
            Role::Control(_) | Role::Ingress(_) => config.connection_budget(),
        };
        supervision.driver.probe = Some(HealthDriver::bind(config, network.as_ref(), memory, &supervision.driver.cancellation()).await?);
    }
    #[cfg(not(feature = "servers"))]
    if spec.probe.is_some() {
        return Err(Anomaly::from_code(
            crate::errors::NOT_SERVING,
            "Health probe server requires the rtdb-host `servers` feature",
        ));
    }
    match (spec.role, providers) {
        (Role::Node(sections), Providers::Node(providers)) => crate::process::start_node(sections, providers, supervision).await,
        (Role::Worker(sections), Providers::Worker(providers)) => crate::worker::start_worker(sections, providers, supervision).await,
        #[cfg(feature = "servers")]
        (Role::Ingress(sections), Providers::Ingress(providers)) => crate::process::start_ingress(sections, providers, supervision).await,
        (Role::Control(sections), Providers::Control(providers)) => crate::control::start_control(sections, providers, supervision).await,
        #[cfg(feature = "servers")]
        (Role::Follower(sections), Providers::Follower(providers)) => crate::follower::start_follower(sections, providers, supervision).await,
        #[cfg(not(feature = "servers"))]
        (Role::Ingress(_), Providers::Ingress(_)) | (Role::Follower(_), Providers::Follower(_)) => {
            Err(Anomaly::from_code(
                crate::errors::NOT_SERVING,
                "Ingress and follower roles require the rtdb-host `servers` feature",
            ))
        }
        (role, providers) => Err(mismatched(&role, &providers)),
    }
}

fn mismatched(role: &Role, providers: &Providers) -> Anomaly {
    Anomaly::from_code(crate::errors::ROLE_MISMATCH, format!("Process role {} does not match {} providers", role.name(), providers.role_name()))
}

/// A process runs as what its certificate names it, never as what its configuration asks: a read follower's
/// certificate starts only a follower, an analytical reader's only a stateless analytical node (and such a node runs
/// under nothing else), and the dedicated ingress identity serves only client ingress.
fn certified_as(role: &Role, providers: &Providers) -> Result<()> {
    let identity = match providers {
        Providers::Node(providers) => &providers.identity,
        Providers::Worker(providers) => &providers.identity,
        Providers::Control(providers) => &providers.identity,
        Providers::Follower(providers) => &providers.identity,
        Providers::Ingress(providers) => &providers.identity,
    };
    let certified = identity.role();
    let process = match (role, providers) {
        (Role::Node(sections), Providers::Node(_)) if sections.configuration.is_stateless_analytical_reader() => ProcessKind::AnalyticalReader,
        (Role::Node(_), Providers::Node(_)) => ProcessKind::Node,
        (Role::Worker(_), Providers::Worker(_)) => ProcessKind::Worker,
        (Role::Follower(_), Providers::Follower(_)) => ProcessKind::Follower,
        (Role::Control(_), Providers::Control(_)) => ProcessKind::Control,
        (Role::Ingress(_), Providers::Ingress(_)) => ProcessKind::Ingress,
        (role, providers) => return Err(mismatched(role, providers)),
    };
    if !certified.runs(process) {
        return Err(Anomaly::from_code(
            crate::errors::CERTIFICATE_ROLE,
            format!("A {} process cannot run under a {certified:?} certificate", role.name()),
        ));
    }
    Ok(())
}
