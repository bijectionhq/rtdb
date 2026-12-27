#[path = "control_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;

use std::{sync::Arc, time::Duration};

use rtdb_cell_registers::timing::ACT_TIMEOUT;
use rtdb_cell::control::{ControlHandler, ControlPlane};
use rtdb_cell_membership::membership::{
    MembershipClient,
    agent::{MembershipAgent, MembershipConfig, PresenceState, StatelessDrain},
};
use rtdb_cell::peer::{self, Dialer};
use rtdb_cell_registers::records::{ControlRecords, MemberRole};
use rtdb_cell_registers::registers::Registers;
#[cfg(feature = "servers")]
use rtdb_adapter_services::admin::grant_roots::{GrantRootAdmin, GrantRootReads};
use rtdb_net::listen::AcceptMetrics;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use rtdb_telemetry::metric_export::{MetricsExporter, Process, Role};
use rtdb_observe::registry::{MetricRegistration};
use rtdb_telemetry::metrics::{Registry};
use crate::providers::ControlProviders;
use crate::spec::ControlSections;
use control_step::{Presence, Readiness};

/// What the process's metric registry and its export may hold. The process has no other memory budget.
const TELEMETRY_BYTES: usize = 16 << 20;

/// Opens the process's metrics when a metric module is configured. They carry what this process alone finds, such as a
/// stopped fork attach that no pass can finish, and the totals of its listeners `doors` for as long as the
/// registrations are kept.
fn telemetry(
    modules: &[rtdb_telemetry::settings::ModuleSettings], process: Process, effects: &rtdb_effects::Effects, network: &Arc<dyn rtdb_net::Network>,
    doors: &[(&str, &Arc<AcceptMetrics>)],
) -> Result<Option<(MetricsExporter, Vec<MetricRegistration>)>> {
    if !control_step::exports(modules.len()) { return Ok(None); }
    let memory = rtdb_budget::memory::MemoryBudget::new(TELEMETRY_BYTES);
    let registry = Registry::new(&process.instance, memory, Arc::clone(effects.monotonic()))?;
    let doors = doors.iter().map(|(listener, accepts)| registry.register_accept(listener, Arc::clone(accepts))).collect::<Result<_>>()?;
    Ok(MetricsExporter::open(modules, #[cfg(feature = "cloudwatch")] None, registry, process, crate::meters::unexplained_changes(Default::default()), effects, network)?.map(|(_, exporter)| (exporter, doors)))
}

#[cfg(feature = "servers")]
struct RootAdmin(Arc<ControlPlane>);

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl GrantRootReads for RootAdmin {
    async fn for_pool(&self, pool: Pool) -> Result<rtdb_trust::capability::PoolRoots> {
        self.0.pool_grant_roots(pool).await
    }

    async fn current(&self) -> Result<rtdb_trust::capability::RootSet> {
        self.0.grant_root_set().await
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl GrantRootAdmin for RootAdmin {
    async fn rotate(&self, rotation: rtdb_trust::rotation::Rotation) -> Result<u64> {
        self.0.rotate_grant_root(rotation).await
    }

    async fn edit(&self, version: u64, transition: rtdb_trust::capability::RootTransition) -> Result<()> {
        self.0.edit_grant_root(version, transition).await
    }
}

fn presence(state: &PresenceState) -> Presence {
    match state {
        PresenceState::Starting => Presence::Starting,
        PresenceState::Active { .. } => Presence::Active,
        PresenceState::Lapsed { .. } => Presence::Lapsed,
        PresenceState::Displaced => Presence::Displaced,
    }
}

/// Assembles the operator API under the control pool's identity behind one [`HostDriver`] (Pass C §3.3, I05-36;
/// Pass O §3.1: wiring only).
pub(crate) async fn start_control(sections: ControlSections, providers: ControlProviders, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    let ControlSections {
        peer, operator, advertise_host, home_account, assignment_root, genesis_databases, modules, clock_bounds, legal_erasure_bound, configured_access,
    } = sections;
    let ControlProviders { effects, identity, certification, registers: store, heads, region_recovery, network } = providers;
    if !identity.scope().is_control() {
        return Err(Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_POOL, "The control process needs a certificate of the cell's control pool"));
    }
    let cell = Cell::new(identity.scope().cell.to_string());
    let records = ControlRecords::new(store.clone());
    let recovery_store = region_recovery.as_ref().map(|_| store.clone());
    records.require_versioned_terminal_evidence(&cell).await?;
    let listener = network.bind(peer.into()).await?;
    #[cfg(feature = "servers")]
    let operator_listener = network.bind(operator.into()).await?;
    #[cfg(feature = "servers")]
    let operator_bound = Some(operator_listener.local_addr());
    #[cfg(not(feature = "servers"))]
    let (operator_bound, _) = (None, operator);
    let bound = listener.local_addr();
    let addr = peer::advertised(&bound, advertise_host.as_deref())?;
    let peer_accepts = Arc::new(AcceptMetrics::default());
    #[cfg(feature = "servers")]
    let operator_accepts = Arc::new(AcceptMetrics::default());
    let doors = [
        ("peer", &peer_accepts),
        #[cfg(feature = "servers")]
        ("operator", &operator_accepts),
    ];
    let exporter = telemetry(&modules, crate::meters::process(Role::Control, &identity), &effects, &network, &doors)?;
    let peer_wall = Arc::clone(effects.wall());
    let dialer = Dialer::new(network.clone(), identity.clone(), ACT_TIMEOUT, Arc::clone(&peer_wall))?;
    let registers = Registers::new(store.clone());
    let membership_client = MembershipClient::new(network, identity.certified().subject(), identity.trust().clone(), &peer_wall)?;
    let node_id = identity.node().to_string();
    let member_agent = Arc::new(MembershipAgent::new(
        effects.entropy().as_ref(),
        Arc::clone(effects.monotonic()),
        Arc::clone(&peer_wall),
        Pool::new(rtdb_identity::CONTROL_POOL),
        NodeId::new(node_id.clone()),
        "control".into(),
        MemberRole::Control { addr },
        identity.role(),
        MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5))?,
        records,
        Arc::new(StatelessDrain),
    )?);
    let (plane, appender) = ControlPlane::new(
        store, heads, cell, dialer, member_agent.instance(), &effects, legal_erasure_bound, clock_bounds,
        home_account,
    )?;
    let active = match plane.open_authority_epoch().await? {
        rtdb_cell_registers::records::AuthorityEpoch::Active(incarnation) => {
            tracing::info!(%incarnation, "The cell's root authority epoch is active");
            true
        }
        rtdb_cell_registers::records::AuthorityEpoch::LegacyClosed => {
            tracing::warn!("The cell holds legacy authority without a closed cut; root authority stays closed");
            false
        }
    };
    // Round 28 items 6 and 8: the cell's first root is the deployment's assignment key, registered under this
    // process's own control-pool tenure before it serves; after genesis the set changes in-band or by operator edits.
    if let Some(root) = &assignment_root {
        let genesis = plane.genesis(root).await?;
        tracing::info!(?genesis, "The cell's assignment root genesis");
    }
    // The cell's configured access policy is an ordered revision of the grant-root stream, recorded only after the
    // assignment-root genesis so that recording it never makes genesis past. A node enforcing another policy refuses
    // configured-grant access until Control records its policy. A legacy cell has no stream, so its configured
    // access stays closed with the rest of its root authority.
    if active {
        plane.acquire_clock_policy().await?;
        let realm = rtdb_domain::names::CellName::try_from(identity.scope().cell.to_string())?;
        plane.record_configured_policy(configured_access.policy_digest(&realm)?).await?;
        plane.carry_terminal_revocations().await?;
    }
    let membership = Arc::clone(plane.membership());
    #[cfg(feature = "servers")]
    let admission = rtdb_identity::OperatorAdmission::new(identity.clone(), peer_wall.clone())?;
    let Supervision { mut driver, commands, lifecycle } = supervision;
    let cancellation = driver.cancellation();
    if let Some((exporter, registrations)) = exporter {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            let _registrations = registrations;
            exporter.run_until(cancellation).await;
            Ok(())
        });
    }
    {
        let plane = Arc::clone(&plane);
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            plane.run_balancer(cancellation).await;
            Ok(())
        });
    }
    {
        let plane = Arc::clone(&plane);
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            plane.run_reclamation(cancellation).await;
            Ok(())
        });
    }
    // A cell with legacy authority has no stream of grant roots to carry a revocation into.
    if active {
        let plane = Arc::clone(&plane);
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            plane.run_revocation_carry(cancellation).await;
            Ok(())
        });
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            appender.run(cancellation).await;
            Ok(())
        });
    }
    {
        let cancellation = cancellation.clone();
        let member_agent = Arc::clone(&member_agent);
        driver.spawn(member_agent.run(cancellation));
    }
    let handle_membership = Arc::clone(&membership);
    {
        let reader_entropy = effects.entropy().clone();
        let refresh_wall = Arc::clone(&peer_wall);
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            rtdb_cell_membership::membership::run_cell(&membership, &registers, &membership_client, refresh_wall.as_ref(), reader_entropy.as_ref(), cancellation).await
        });
    }
    #[cfg(feature = "servers")]
    {
        // A partner Cell's operator recovery: Control's own view, loss fence and birth records, and the designated
        // recovery node it dials to open the source and bear replacements.
        let region_recovery = match (region_recovery, recovery_store) {
            (Some(ports), Some(store)) => ports.commission(
                Arc::clone(&plane), rtdb_store::register::RegisterStore::new(store.clone()), ControlRecords::new(store),
                identity.clone(),
            )?,
            _ => rtdb_cell::lifecycle::region_recovery::OperatorRecovery::Disabled,
        };
        let accept = rtdb_net::listen::Listening::new(
            operator_listener, rtdb_net::listen::ListenerMode::Plain, rtdb_net::listen::AcceptConfig::default(), operator_accepts,
            Arc::clone(effects.monotonic()), cancellation.clone(),
        );
        driver.spawn(rtdb_adapter_services::admin::root_admin::serve_operator(
            Arc::new(RootAdmin(plane.clone())), Arc::clone(&plane), region_recovery,
            accept, admission, cancellation.clone(),
        ));
    }
    #[cfg(not(feature = "servers"))]
    let _ = (region_recovery, recovery_store);
    driver.spawn(peer::serve(listener, peer_accepts, effects.monotonic().clone(), identity, peer_wall, Arc::new(ControlHandler {
        plane: Arc::clone(&plane),
    }), cancellation));
    driver.hold(certification);
    let monotonic = Arc::clone(effects.monotonic());
    driver.ready_with(Box::pin(async move {
        plane.genesis_databases(&genesis_databases).await?;
        loop {
            match control_step::readiness(presence(&member_agent.state())) {
                Readiness::Ready => break,
                Readiness::Refused => return Err(Anomaly::from_code(crate::errors::NOT_SERVING, "The Control member identity is already in use")),
                Readiness::Wait => monotonic.sleep(Duration::from_millis(100)).await,
            }
        }
        Ok(Addresses { peer: Some(bound), operator: operator_bound, node: Some(node_id), ..Addresses::default() })
    }));
    Ok((HostHandle::new(commands, lifecycle, None).with_control_membership(handle_membership), driver))
}
