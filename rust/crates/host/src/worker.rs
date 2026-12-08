//! The worker process (`rtdb run` with a `worker` process section): a stateless compaction worker of one pool (SPEC §4.2). Writers send jobs to their pool's workers; a
//! worker reads P2, runs `merge_step`, creates P2 outputs and hands the result back for the writer to accept by
//! appending. Its task role may create and read, never delete (OD-SP14).
//!
//! This module owns the worker's place in the control plane: its member record under `member/<pool>/` with the
//! `worker` role, which writers dispatch jobs over (`databases::MemberWorkers`) and the zone's peers read for its disk
//! cache, refreshed with `expires_at`; and its verified peer listener, which serves the domain's jobs
//! (`crate::jobs::serve` over `rtdb_maintenance::jobs::DomainJobs`). A worker never collects: its role cannot delete, so the domain's nodes collect
//! (`agent::disposal`).

use std::{sync::Arc, time::Duration};

use rtdb_cell::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell::records::{ControlRecords, MemberRole};
use rtdb_cell::registers::Registers;
use rtdb_cell::zone_peers;
use rtdb_identity::PeerPolicy;
use rtdb_read_tiers::DiskCache;
use rtdb_store::register::NodeId;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;

use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use crate::process::{PeerCache, join, worker_domain_storage};
use crate::providers::WorkerProviders;
use crate::spec::WorkerSections;

/// A worker's disk cache size when the engine settings give only a path.
const DEFAULT_WORKER_CACHE_BYTES: u64 = 1 << 30;

/// Assembles a compaction worker under one [`HostDriver`], delegating membership presence to [`MembershipAgent`]
/// (Pass C §3.3, I05-37; Pass O §3.1).
pub(crate) async fn start_worker(sections: WorkerSections, providers: WorkerProviders) -> Result<(HostHandle, HostDriver)> {
    let WorkerSections { configuration, memory, listen, advertise_host, zone, peer_cache: peer_cache_bind, member_ttl } = sections;
    let WorkerProviders { effects, identity, certification, registers: store, storage, network: _network, observers: _observers } = providers;
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let node_id = identity.node().to_string();
    let node = NodeId::new(node_id.clone());
    let registers = Registers::new(Arc::clone(&store));
    let disk = match &configuration.disk_cache {
        Some(settings) => Some(DiskCache::open(
            &settings.path,
            settings.maximum_bytes.unwrap_or(DEFAULT_WORKER_CACHE_BYTES),
            Arc::clone(&memory),
            Arc::clone(effects.monotonic()),
        )?),
        None => None,
    };
    let domain_storage = match worker_domain_storage(&configuration, storage, &memory, disk.as_ref(), &effects) {
        Ok(storage) => storage,
        Err(error) => {
            if let Some(disk) = disk {
                disk.close_and_wait().await;
            }
            return Err(error);
        }
    };
    let jobs = Arc::clone(domain_storage.jobs());
    let listener = match TcpListener::bind(listen).await.map_err(io) {
        Ok(listener) => listener,
        Err(error) => {
            if let Some(disk) = disk {
                disk.close_and_wait().await;
            }
            return Err(error);
        }
    };
    let listening = listener.local_addr().map_err(io)?;
    let addr = rtdb_cell::peer::advertised(listening, advertise_host.as_deref())?;
    let Supervision { mut driver, commands, lifecycle } = HostDriver::supervise();
    let cancellation = driver.cancellation();
    let (mut cache, mut peer_cache) = (None, None);
    if let (Some(settings), Some(opened)) = (&configuration.disk_cache, &disk) {
        let lifetime = zone_peers::cache_lifetime(&settings.path)?;
        cache = Some(lifetime.hyphenated().to_string());
        if let Some(bind) = peer_cache_bind {
            let peer = PeerCache {
                wall: Arc::clone(effects.wall()),
                identity: &identity,
                registers: registers.clone(),
                membership: None,
                zone: zone.clone(),
                settings: &configuration.peer_cache,
                cache: Arc::clone(opened),
                lifetime,
                memory: &memory,
                bind,
                advertise_host: advertise_host.as_deref(),
            };
            peer_cache = join(peer, cancellation.clone(), driver.components()).await?;
        }
    }
    let agent = Arc::new(MembershipAgent::new(
        Arc::clone(effects.wall()),
        pool,
        node,
        zone,
        MemberRole::Worker {
            addr,
            peer_cache,
            cache,
            schemas: rtdb_fold_persisted::catalog::roots::host_inventory().advertised(),
            draining: false,
        },
        MembershipConfig::new(member_ttl, Duration::from_secs(5))?,
        ControlRecords::new(store),
        Arc::new(StatelessDrain),
    ));
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            let _ = agent.run(|| false, cancellation).await;
            Ok(())
        });
    }
    // Only `node` certificates of the worker's own pool may send jobs (OD-SP14).
    let tls = identity.server_config(PeerPolicy::Pool(identity.scope()))?;
    driver.spawn(async move { crate::jobs::serve(listener, tls, jobs.as_ref(), cancellation).await });
    if let Some(disk) = disk {
        driver.after_stop_with(Box::pin(async move {
            disk.close_and_wait().await;
        }));
    }
    driver.hold(certification);
    driver.ready_with(Box::pin(async move {
        Ok(Addresses { listen: vec![listening], node: Some(node_id), ..Addresses::default() })
    }));
    Ok((HostHandle::new(commands, lifecycle, None), driver))
}

fn io(error: std::io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/listener", error.to_string())
}
