//! The one way to obtain a running process (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine once
//! and builds the log tier from the providers' keeper boundary. No caller chooses engine parts; [`Providers`] is the
//! only variation between production and test.

#[cfg(feature = "servers")]
use std::sync::Arc;

use rtdb_identity::NodeIdentity;
use rtdb_identity_records::ProcessKind;
use rtdb_value::error::{Anomaly, Result};

use crate::driver::{HostDriver, Supervision};
use crate::handle::HostHandle;
#[cfg(feature = "servers")]
use crate::health::{HealthConfig, HealthDriver};
use crate::providers::Providers;
use crate::spec::{ProcessSpec, Role};

#[path = "assemble_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod assemble_step;

/// Assembles the process `spec` describes over `providers`. Run the returned driver to run the process.
pub async fn assemble(spec: ProcessSpec, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    certified_as(&spec.role, &providers)?;
    validate_listeners(&spec.role)?;
    validate_configuration(&spec.role)?;
    let supervision = HostDriver::supervise();
    let address = assemble_step::probe(spec.probe, cfg!(feature = "servers")).map_err(|()| {
        Anomaly::from_code(crate::errors::NOT_SERVING, "Health probe server requires the rtdb-host `servers` feature")
    })?;
    #[cfg(feature = "servers")]
    let supervision = bind_probe(supervision, address, &spec.role, &providers).await?;
    #[cfg(not(feature = "servers"))]
    let _ = address;
    start(spec.role, providers, supervision).await
}

fn validate_listeners(role: &Role) -> Result<()> {
    match role {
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
    Ok(())
}

fn validate_configuration(role: &Role) -> Result<()> {
    let checks = match role {
        Role::Node(s) => assemble_step::node(&s.configuration),
        Role::Follower(s) => assemble_step::follower(&s.configuration),
        Role::Worker(s) => assemble_step::worker(&s.configuration),
        Role::Ingress(_) | Role::Control(_) => assemble_step::Checks::Neither,
    };
    if let Some(config) = assemble_step::analytical(&checks) {
        config.validate_analytical()?;
    }
    if let Some(config) = assemble_step::cold_tier(checks) {
        config.domain_storage.cold_tier.to_policy()?;
    }
    Ok(())
}

#[cfg(feature = "servers")]
fn probe_network(providers: &Providers) -> &Arc<dyn rtdb_net::Network> {
    match providers {
        Providers::Node(p) => &p.network,
        Providers::Worker(p) => &p.network,
        Providers::Ingress(p) => &p.network,
        Providers::Control(p) => &p.network,
        Providers::Follower(p) => &p.network,
    }
}

#[cfg(feature = "servers")]
async fn bind_probe(
    mut supervision: Supervision, address: Option<std::net::SocketAddr>, role: &Role, providers: &Providers,
) -> Result<Supervision> {
    if let Some(address) = address {
        let config = HealthConfig { address: address.into(), ..Default::default() };
        let memory = match role {
            Role::Node(s) => Arc::clone(&s.memory),
            Role::Worker(s) => Arc::clone(&s.memory),
            Role::Follower(s) => Arc::clone(&s.memory),
            Role::Control(_) | Role::Ingress(_) => config.connection_budget(),
        };
        let network = probe_network(providers);
        supervision.driver.probe = Some(HealthDriver::bind(config, network.as_ref(), memory, &supervision.driver.cancellation()).await?);
    }
    Ok(supervision)
}

async fn start(role: Role, providers: Providers, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    match (role, providers) {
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
    let (process, supplied) = assemble_step::mismatch_names(role.name(), providers.role_name());
    Anomaly::from_code(crate::errors::ROLE_MISMATCH, format!("Process role {process} does not match {supplied} providers"))
}

fn identity_of(providers: &Providers) -> &NodeIdentity {
    match providers {
        Providers::Node(providers) => &providers.identity,
        Providers::Worker(providers) => &providers.identity,
        Providers::Control(providers) => &providers.identity,
        Providers::Follower(providers) => &providers.identity,
        Providers::Ingress(providers) => &providers.identity,
    }
}

fn started_as(role: &Role, providers: &Providers) -> Result<ProcessKind> {
    Ok(match (role, providers) {
        (Role::Node(sections), Providers::Node(_)) if sections.configuration.is_stateless_analytical_reader() => ProcessKind::AnalyticalReader,
        (Role::Node(_), Providers::Node(_)) => ProcessKind::Node,
        (Role::Worker(_), Providers::Worker(_)) => ProcessKind::Worker,
        (Role::Follower(_), Providers::Follower(_)) => ProcessKind::Follower,
        (Role::Control(_), Providers::Control(_)) => ProcessKind::Control,
        (Role::Ingress(_), Providers::Ingress(_)) => ProcessKind::Ingress,
        (role, providers) => return Err(mismatched(role, providers)),
    })
}

/// A process runs as what its certificate names it, never as what its configuration asks: a read follower's
/// certificate starts only a follower, an analytical reader's only a stateless analytical node (and such a node runs
/// under nothing else), and the dedicated ingress identity serves only client ingress.
fn certified_as(role: &Role, providers: &Providers) -> Result<()> {
    let identity = identity_of(providers);
    let certified = identity.role();
    let process = started_as(role, providers)?;
    if !certified.runs(process) {
        return Err(Anomaly::from_code(
            rtdb_cell_registers::errors::CERTIFICATE_ROLE,
            format!("A {} process cannot run under a {certified:?} certificate", role.name()),
        ));
    }
    Ok(())
}
