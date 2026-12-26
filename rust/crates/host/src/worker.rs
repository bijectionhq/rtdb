//! The worker process (`rtdb run` with a `worker` process section): a stateless compaction worker of one pool (SPEC §4.2). Writers send jobs to their pool's workers; a
//! worker reads P2, runs `merge_step`, creates P2 outputs and hands the result back for the writer to accept by
//! appending. Its task role may create and read, never delete (OD-SP14).
//!
//! This module owns the worker's place in the control plane: its member record under `member/<pool>/` with the
//! `worker` role, which writers dispatch jobs over (`databases::MemberWorkers`) and the zone's peers read for its disk
//! cache, refreshed with `expires_at`; and its verified peer listener, which serves the domain's jobs
//! (`crate::jobs::serve` over `rtdb_maintenance::jobs::DomainJobs`). A worker never collects: its role cannot delete, so the domain's nodes collect
//! (`disposal`).

use std::{sync::Arc, time::Duration};

use rtdb_cell_membership::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell_records::records::{ControlRecords, MemberRole};
use rtdb_cell_due::due_store::DueStore;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::zone_peers;
use rtdb_identity::network_caps::{self, JobServer, MemberContext};
use rtdb_net::{Network, listen::AcceptMetrics};
use rtdb_read_tiers::DiskCache;
use rtdb_store::register::NodeId;
use rtdb_value::error::Result;

use crate::config::NodeConfiguration;
use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use crate::metric_export::{MetricsExporter, Process, Role};
use crate::metrics::{MetricRegistration, Registry};
use crate::process::{PeerCache, join, worker_jobs};
use crate::providers::WorkerProviders;
use crate::spec::WorkerSections;

#[path = "worker_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod worker_step;

/// A worker's process telemetry: its registry with its disk cache's series and its rewrites' findings, published by the configured metric modules.
struct Telemetry {
    exporter: MetricsExporter,
    /// Counts what a rewrite here finds of the files that it reads.
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    registrations: Vec<MetricRegistration>,
}

/// Opens the worker's telemetry when a metric module is configured.
/// Without a module nothing would read its registry and none is built.
fn telemetry(
    configuration: &NodeConfiguration, process: Process, memory: &Arc<MemoryBudget>, disk: Option<&Arc<DiskCache>>,
    effects: &rtdb_effects::Effects, network: &Arc<dyn Network>, accepts: &Arc<AcceptMetrics>,
) -> Result<Option<Telemetry>> {
    if !worker_step::has_reader(configuration.modules.len()) {
        return Ok(None);
    }
    let registry = Registry::new(&process.instance, Arc::clone(memory), Arc::clone(effects.monotonic()))?;
    let mut registrations: Vec<MetricRegistration> = disk
        .map(|disk| crate::resources::register_disk_cache(&registry, Arc::clone(disk)))
        .transpose()?
        .into_iter()
        .collect();
    registrations.push(registry.register_accept("member", Arc::clone(accepts))?);
    let incidents = registry.register_incidents(
        [
            (rtdb_maintenance::ROWS_OUTSIDE_BOUNDS_TOTAL, rtdb_maintenance::errors::OUTSIDE_BOUNDS),
            (rtdb_maintenance::UNITS_MISSED_TOTAL, rtdb_maintenance::errors::UNITS_MISSED),
            (rtdb_maintenance::UNREAD_CELL_TOTAL, rtdb_maintenance::errors::UNREAD_CELL),
        ].into_iter().chain(rtdb_unit_store::damaged::METRICS),
    )?;
    let opened = MetricsExporter::open(
        &configuration.modules, configuration.cloudwatch.as_ref(), registry, process, effects, network,
    )?;
    Ok(opened.map(|(_, exporter)| Telemetry { exporter, incidents, registrations }))
}

/// Assembles a compaction worker under one [`HostDriver`], delegating membership presence to [`MembershipAgent`]
/// (Pass C §3.3, I05-37; Pass O §3.1).
pub(crate) async fn start_worker(sections: WorkerSections, providers: WorkerProviders, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    let WorkerSections { configuration, memory, peer, advertise_host, zone, member_ttl } = sections;
    let WorkerProviders { effects, identity, certification, registers: store, storage, network } = providers;
    let opened = storage.opened.clone();
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let job_endpoint = network_caps::bind(JobServer, &network, &MemberContext {
        identity: identity.clone(), wall: Arc::clone(effects.wall()),
    })?;
    let node_id = identity.node().to_string();
    let node = NodeId::new(node_id.clone());
    let registers = DueStore::on(
        rtdb_cell_records::registers::Registers::new(store.clone()), effects.entropy().clone(), Some(storage.database_secrets(&effects)),
    );
    let disk = match &configuration.disk_cache {
        Some(settings) => Some(DiskCache::open(
            &settings.path,
            worker_step::cache_bytes(settings.maximum_bytes),
            Arc::clone(&memory),
            Arc::clone(effects.monotonic()),
        )?),
        None => None,
    };
    let listener = match network.bind(peer.into()).await {
        Ok(listener) => listener,
        Err(error) => {
            if let Some(disk) = disk {
                disk.close_and_wait().await;
            }
            return Err(error);
        }
    };
    let accepts = Arc::new(AcceptMetrics::default());
    let telemetry = match telemetry(&configuration, Process::placed(Role::Worker, &identity), &memory, disk.as_ref(), &effects, &network, &accepts) {
        Ok(telemetry) => telemetry,
        Err(error) => {
            if let Some(disk) = disk {
                disk.close_and_wait().await;
            }
            return Err(error);
        }
    };
    let incidents = telemetry.as_ref().map(|telemetry| Arc::clone(&telemetry.incidents));
    crate::maintenance::warn_of_small_merges(&memory);
    let jobs = match worker_jobs(&configuration, storage, &memory, disk.as_ref(), &effects, incidents) {
        Ok(jobs) => jobs,
        Err(error) => {
            if let Some(disk) = disk {
                disk.close_and_wait().await;
            }
            return Err(error);
        }
    };
    let listening = listener.local_addr();
    let addr = rtdb_cell::peer::advertised(&listening, advertise_host.as_deref())?;
    let Supervision { mut driver, commands, lifecycle } = supervision;
    let cancellation = driver.cancellation();
    if let Some(Telemetry { exporter, registrations, .. }) = telemetry {
        driver.hold(registrations);
        let cancellation = cancellation.clone();
        driver.watch(exporter.run_until(cancellation));
    }
    let records = ControlRecords::new(store);
    let writers = crate::jobs::PoolWriters {
        records: records.clone(), cell: rtdb_cell::peer::own_cell(&identity.scope()), pool: pool.clone(), wall: Arc::clone(effects.wall()),
    };
    let mut routes = vec![crate::jobs::route(job_endpoint, jobs, writers, cancellation.clone())];
    let (mut cache, mut serves_cache) = (None, false);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path, effects.entropy().as_ref())?;
        cache = Some(lifetime.as_uuid().hyphenated().to_string());
        let peer = PeerCache {
            network: network.clone(),
            wall: Arc::clone(effects.wall()),
            identity: &identity,
            registers: registers.clone(),
            membership: None,
            zone: zone.clone(),
            settings: &configuration.peer_cache,
            cache: Arc::clone(opened),
            lifetime,
            memory: &memory,
        };
        if let Some(route) = join(peer, cancellation.clone(), &mut driver)? {
            serves_cache = true;
            routes.push(route);
        }
    }
    let agent = Arc::new(MembershipAgent::new(
        effects.entropy().as_ref(),
        Arc::clone(effects.monotonic()),
        Arc::clone(effects.wall()),
        pool,
        node,
        zone,
        MemberRole::Worker {
            addr,
            serves_cache,
            cache,
            schemas: crate::database_runtime::install().schemas()?.advertised(),
            draining: false,
        },
        identity.role(),
        MembershipConfig::new(member_ttl, Duration::from_secs(5))?,
        records,
        Arc::new(StatelessDrain),
    )?.with_opened(opened));
    {
        let (entering, cancellation) = (Arc::clone(&agent), cancellation.clone());
        driver.enter_with(async move { entering.enter(&cancellation).await });
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(agent.run(cancellation));
    }
    driver.spawn(network_caps::serve_member_routes(listener, accepts, routes, Arc::clone(effects.monotonic()), cancellation));
    if let Some(disk) = disk {
        driver.after_stop_with(Box::pin(async move {
            disk.close_and_wait().await;
        }));
    }
    driver.hold(certification);
    driver.ready_with(Box::pin(async move {
        Ok(Addresses { listen: Some(listening), node: Some(node_id), ..Addresses::default() })
    }));
    Ok((HostHandle::new(commands, lifecycle, None), driver))
}

#[cfg(test)]
mod tests {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    fn configuration() -> NodeConfiguration {
        NodeConfiguration::from_yaml_with_environment(
            "compactor: {threads: 0}\nauthn: !UserList {users: {}, rules: [], grants: {}}",
            &|_| None, false, std::time::UNIX_EPOCH,
        ).unwrap()
    }

    #[test]
    fn a_worker_without_metric_modules_builds_no_registry() {
        let det = DeterministicEffects::new(Seed(31), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 24);
            let network: Arc<dyn Network> = Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone()));
            let accepts = Arc::new(AcceptMetrics::default());
            assert!(telemetry(&configuration(), Process::fixture(Role::Worker, "worker-1"), &memory, None, &effects, &network, &accepts).unwrap().is_none());
            assert_eq!(memory.used_bytes(), 0);
        });
    }

    #[tokio::test]
    async fn a_worker_can_cancel_an_otlp_request_without_waiting_for_the_receiver() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let effects = rtdb_effects::system::effects();
        let memory = MemoryBudget::new(1 << 24);
        let network: Arc<dyn Network> = Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone()));
        let settings = format!("modules: [!Otlp {{endpoint: 'http://{}/v1/metrics'}}]", listener.local_addr().unwrap());
        let config = NodeConfiguration::from_engine(crate::config::yaml::parse_yaml(&settings).unwrap(), std::time::UNIX_EPOCH).unwrap();
        let accepts = Arc::new(AcceptMetrics::default());
        let Telemetry { exporter, .. } = telemetry(&config, Process::fixture(Role::Worker, "worker-1"), &memory, None, &effects, &network, &accepts).unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            let cancellation = tokio_util::sync::CancellationToken::new();
            let task = tokio::spawn(exporter.run_until(cancellation.clone()));
            let (_stream, _) = listener.accept().await.unwrap();
            cancellation.cancel();
            task.await.unwrap();
        }).await.unwrap();
    }

    #[cfg(not(feature = "cloudwatch"))]
    #[test]
    fn a_worker_whose_metric_module_cannot_open_releases_its_registry() {
        let det = DeterministicEffects::new(Seed(32), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 24);
            let network: Arc<dyn Network> = Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone()));
            let mut configuration = configuration();
            configuration.modules = vec![crate::config::ModuleSettings::CloudWatch { namespace: "rtdb.metrics".into() }];
            let accepts = Arc::new(AcceptMetrics::default());
            let result = telemetry(&configuration, Process::fixture(Role::Worker, "worker-1"), &memory, None, &effects, &network, &accepts);
            assert!(matches!(result, Err(error) if error.code.name == "rtdb.metrics/cloudwatch-not-compiled"));
            assert_eq!(memory.used_bytes(), 0);
        });
    }
}
