//! In-process Multi and Flight fixture for the shared deterministic I/O scheduler.

use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    ops::Range,
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use anyhow::{Context as _, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use hyper_util::rt::TokioIo;
use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport, Secret};
use rtdb_crypt::LocalKms;
use rtdb_db::{Assigned, CheckpointTrimGate, MultiDatabase, MultiOptions, Role};
use rtdb_format::journal::ObjectId;
use rtdb_journal_logkeeper::{
    Epoch, Journal, JournalError, Lsn, StreamId, StreamJournal,
    testing::{
        self, KeeperId,
        dst::{Effect, Io, Owner},
    },
};
use rtdb_maintenance::CollectionObserver;
use rtdb_node::{
    ApplicationPlacement, Clock, Membership, MultiServing, NativeResources, Node, NodeOptions,
    NodeServices,
};
use rtdb_plan::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_storage::{Error as StorageError, MemoryStore, ObjectKey, ObjectStore, StoredObject};
use rtdb_types::{Anomaly, MemoryBudget, TableRef, Timestamp};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::{
    io::DuplexStream,
    sync::mpsc,
    task::JoinHandle,
    time::{self, Instant},
};
use tonic::{
    Status,
    body::Body,
    codegen::{Service, http},
    server::NamedService,
    transport::{Channel, Endpoint},
};
use uuid::Uuid;

use crate::{FlightConfig, ServerDriver, ServerHandle};

const PRINCIPALS: [&str; 4] = [
    "urn:logkeeper:client:rtdb-dst-holder",
    "urn:logkeeper:client:rtdb-dst-successor",
    "urn:logkeeper:client:rtdb-dst-observer",
    "urn:logkeeper:client:rtdb-dst-abandoned",
];
const DATABASE: &str = "xtdb";
const LEASE_MICROS: i64 = 60_000_000;
const DRIFT_MICROS: i64 = 1_000;
const UTC_ORIGIN_MICROS: i64 = 1_620_198_000_000_000;
const MEMORY: usize = 64 << 20;

/// The verified identity of the bytes chosen at one original journal position.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct JournalWitness {
    pub position: u64,
    pub writer_epoch: u64,
    pub payload_sha256: [u8; 32],
}

/// Runs the production Flight service and a placed Multi database on the caller's paused Tokio runtime.
/// Store clients use the `xtdb` database with Basic credentials `xtdb:secret`.
pub struct Fixture {
    io: Io,
    database: Uuid,
    stream: StreamId,
    clock: Arc<VirtualClock>,
    kms: Arc<LocalKms>,
    objects: Arc<ScheduledObjects>,
    keepers: testing::Cluster,
    ensemble: [KeeperId; 3],
    observer: StreamJournal,
    ordered_writer_grants: bool,
    residence: Option<Residence>,
    stale_residence: Option<Residence>,
    connections: Arc<AtomicU64>,
}

impl Fixture {
    pub async fn start(seed: u64, io: Io) -> Result<Self> {
        Self::start_with_grants(seed, io, false).await
    }

    pub async fn start_ordered(seed: u64, io: Io) -> Result<Self> {
        Self::start_with_grants(seed, io, true).await
    }

    async fn start_with_grants(seed: u64, io: Io, ordered_writer_grants: bool) -> Result<Self> {
        let clock = Arc::new(VirtualClock(Instant::now()));
        let kms = Arc::new(LocalKms::new({
            let clock = clock.clone();
            move || clock.now().0
        }));
        let objects = Arc::new(ScheduledObjects {
            io: io.clone(),
            store: MemoryStore::default(),
        });
        let keepers =
            testing::Cluster::scheduled(testing::Options::new(PRINCIPALS).seed(seed), io.clone())
                .await?;
        let writer = StreamJournal::for_cluster(&keepers, PRINCIPALS[0])?;
        let stream = writer.create(testing::genesis(&keepers, 1)).await?;
        let (_, ensemble) = keepers
            .journal(PRINCIPALS[2])?
            .verified_authority(stream)
            .await?;
        let observer = StreamJournal::for_cluster(&keepers, PRINCIPALS[2])?;
        let mut fixture = Self {
            io,
            database: Uuid::from_u128((0x5254_4442_4453_5401 << 64) | u128::from(seed)),
            stream,
            clock,
            kms,
            objects,
            keepers,
            ensemble,
            observer,
            ordered_writer_grants,
            residence: None,
            stale_residence: None,
            connections: Arc::new(AtomicU64::new(0)),
        };
        fixture.residence = Some(fixture.open(0, true, None).await?.context("Start the initial writer")?);
        Ok(fixture)
    }

    fn database(&self, node_ip: IpAddr, journal: Arc<StreamJournal>) -> Result<MultiDatabase> {
        let options = MultiOptions {
            database: self.database,
            stream: self.stream,
            node: node_ip,
            lease_micros: LEASE_MICROS,
            drift_micros: DRIFT_MICROS,
        };
        let clock = self.clock.clone();
        let multi = MultiDatabase::new(
            options,
            journal.clone(),
            self.objects.clone(),
            self.kms.clone(),
            Arc::new(move || clock.now()),
        )?
        .with_history_journal(journal)
        .with_checkpoint_effects(self.io.clone());
        Ok(if self.ordered_writer_grants { multi.with_ordered_writer_grants() } else { multi })
    }

    async fn open(&self, principal: usize, create: bool, settle: Option<Epoch>) -> Result<Option<Residence>> {
        let placement = u64::try_from(principal)? + 1;
        let node_ip = IpAddr::from([192, 0, 2, u8::try_from(placement)?]);
        let journal = Arc::new(StreamJournal::for_cluster(&self.keepers, PRINCIPALS[principal])?);
        if let Some(epoch) = settle {
            journal.seal(self.stream, epoch).await.context("Seal the unconfirmed journal tail")?;
        }
        let trim_gate = CheckpointTrimGate::default();
        let multi = self.database(node_ip, journal)?.with_checkpoint_trim_gate(trim_gate.clone());
        if create {
            multi.create().await?;
        }
        let multi =
            Arc::new(MultiServing::new(multi, MemoryBudget::new(MEMORY)).with_residence_gate());
        let assignment = Assigned {
            preferred: Some(node_ip),
            known: true,
        };
        let mut role = multi.tick_starting_writer(&assignment).await?;
        if role == Role::Follower && settle.is_some() {
            // An explicit test settlement may skip the epoch the legacy RTDB
            // candidate expects. Let the observed competing seal lapse.
            let expiry = u64::try_from(LEASE_MICROS + 2 * DRIFT_MICROS)?;
            time::advance(Duration::from_micros(expiry)).await;
            role = multi.tick_starting_writer(&assignment).await?;
        }
        let Role::Writer(epoch) = role else { return Ok(None); };
        Residence::start(
            self.database,
            placement,
            principal,
            epoch.0,
            multi,
            trim_gate,
            self.clock.clone(),
            assignment,
            self.io.clone(),
        )
        .await
        .map(Some)
    }

    /// Opens an independent HTTP/2 connection over an in-memory byte stream.
    pub async fn channel(&self) -> Result<Channel> {
        let residence = self
            .residence
            .as_ref()
            .context("RTDB residence is closed")?;
        let incoming = residence.incoming.clone();
        let io = self.io.clone();
        let connections = self.connections.clone();
        let placement = residence.placement;
        let connector = tower::service_fn(move |_| {
            let incoming = incoming.clone();
            let io = io.clone();
            let connection = connections.fetch_add(1, Ordering::Relaxed);
            async move {
                let endpoint = format!("flight/{placement}/{connection}");
                io.complete(Effect::new(Owner::Host, endpoint, "flight.connect"))
                    .await?;
                let (client, server) = tokio::io::duplex(128 << 10);
                incoming.send(server).await.map_err(|_| {
                    io::Error::new(io::ErrorKind::ConnectionRefused, "RTDB residence is closed")
                })?;
                Ok::<_, io::Error>(TokioIo::new(client))
            }
        });
        Ok(Endpoint::from_static("http://dst.invalid")
            .connect_with_connector(connector)
            .await?)
    }

    pub fn incarnation(&self) -> [u8; 16] {
        *self.database.as_bytes()
    }

    pub fn writer_epoch(&self) -> u64 {
        self.residence
            .as_ref()
            .expect("RTDB residence is open")
            .epoch
    }

    /// Publishes a Multi journal checkpoint and verifies that its covered prefix was trimmed.
    pub async fn checkpoint(&self) -> Result<()> {
        let before = self.checkpoint_state().await?;
        ensure!(
            self.request_checkpoint().await?,
            "RTDB did not publish a checkpoint"
        );
        let after = self.checkpoint_state().await?;
        ensure!(
            after.0 > before.0 && after.1,
            "The signed journal did not install the new checkpoint"
        );
        Ok(())
    }

    pub async fn checkpoint_state(&self) -> Result<(u64, bool)> {
        let (floor, checkpoint, _) = self.retained_prefix().await?;
        Ok((floor, checkpoint.is_some()))
    }

    pub async fn retained_prefix(&self) -> Result<(u64, Option<u64>, u64)> {
        let retained = self.observer.retained_prefix(self.stream).await?;
        Ok((
            retained.floor.0,
            retained.checkpoint.map(|at| at.0),
            retained.head.0,
        ))
    }

    pub async fn journal_head(&self) -> Result<u64> {
        Ok(self.observer.head(self.stream).await?.0)
    }

    pub async fn request_checkpoint(&self) -> Result<bool> {
        let residence = self
            .residence
            .as_ref()
            .context("RTDB residence is closed")?;
        self.io
            .complete(Effect::new(Owner::Rtdb, "multi", "checkpoint.request"))
            .await?;
        Ok(residence.multi.checkpoint_journal(1).await?.is_some())
    }

    pub async fn request_stale_checkpoint(&self) -> Result<bool> {
        let stale = self
            .stale_residence
            .as_ref()
            .context("No expired RTDB residence is mounted")?;
        self.io
            .complete(Effect::new(
                Owner::Rtdb,
                "multi/stale",
                "checkpoint.stale_request",
            ))
            .await?;
        Ok(stale.multi.checkpoint_journal(1).await?.is_some())
    }

    /// Starts a checkpoint on the current holder and pauses it right before its
    /// quorum `trim` RPC (after capture, manifest upload, and `append_checkpoint`).
    pub async fn pause_checkpoint_before_trim(&self) -> Result<HeldTrim> {
        let residence = self
            .residence
            .as_ref()
            .context("RTDB residence is closed")?;
        let (reached, release) = residence.trim_gate.arm();
        let multi = residence.multi.clone();
        let io = self.io.clone();
        let mut task = tokio::spawn(async move {
            io.complete(Effect::new(Owner::Rtdb, "multi", "checkpoint.request"))
                .await?;
            Ok(multi.checkpoint_journal(1).await?.is_some())
        });
        tokio::select! {
            biased;
            result = &mut task => {
                let outcome = result.context("checkpoint task panicked")??;
                anyhow::bail!("checkpoint finished before reaching trim gate: {outcome}");
            }
            ready = reached => {
                ready.context("checkpoint trim gate closed before pausing")?;
            }
        }
        Ok(HeldTrim {
            io: self.io.clone(),
            release: Some(release),
            task: Some(task),
        })
    }

    fn keeper(&self, slot: usize) -> Result<KeeperId> {
        self.ensemble
            .get(slot)
            .copied()
            .context("keeper slot is outside the stream's ensemble")
    }

    pub fn keeper_endpoint(&self, slot: usize) -> Result<String> {
        Ok(format!("{:032x}", self.keeper(slot)?.0))
    }

    pub async fn stop_keeper(&mut self, slot: usize) -> Result<()> {
        let keeper = self.keeper(slot)?;
        Ok(self.keepers.stop(keeper).await?)
    }

    pub async fn restart_keeper(&mut self, slot: usize) -> Result<()> {
        let keeper = self.keeper(slot)?;
        Ok(self.keepers.restart(keeper).await?)
    }

    pub async fn partition_writer(&self, slot: usize) -> Result<()> {
        let residence = self
            .residence
            .as_ref()
            .context("RTDB residence is closed")?;
        let principal = PRINCIPALS[residence.principal];
        let keeper = self.keeper(slot)?;
        self.io
            .complete(Effect::new(
                Owner::Logkeeper,
                format!("{principal}/{slot}"),
                "packet.partition",
            ))
            .await?;
        self.keepers.partition(principal, keeper);
        Ok(())
    }

    /// Force a split publication, then attempt cold startup while the old lease is live.
    pub async fn recover_split_checkpoint_while_lease_live(&mut self, absent: usize) -> Result<JournalWitness> {
        let publisher = self.keeper((absent + 1) % 3)?;
        let lagging = self.keeper((absent + 2) % 3)?;
        self.pause_writer_renewal().await?;
        let before = self.journal_head().await?;
        let residence = self.residence.as_ref().context("RTDB residence is closed")?;
        self.keepers.hold_publication(PRINCIPALS[residence.principal], lagging, self.stream, Lsn(before));
        ensure!(self.request_checkpoint().await.is_err(), "The checkpoint acknowledged across split publication");
        let (a_tail, a_head) = self.keepers.keeper_frontiers(publisher, self.stream).await?;
        let (b_tail, b_head) = self.keepers.keeper_frontiers(lagging, self.stream).await?;
        ensure!(
            a_head.0 > before && a_tail == a_head && b_tail == a_head && b_head.0 == before,
            "Expected split publication, found publisher {a_tail:?}/{a_head:?} and lagging voter {b_tail:?}/{b_head:?}",
        );
        self.check_live_lease().await?;
        ensure!(
            self.keepers.keeper_frontiers(lagging, self.stream).await? == (a_head, a_head),
            "The cold candidate did not finish publication while the lease was live",
        );
        self.witness(a_head.0).await
    }

    /// Leave a durable promise on one voter, restart it, and replay the
    /// certified cut in the ordinary cold startup path as a follower.
    pub async fn inspect_abandoned_promise(&mut self, absent: usize) -> Result<JournalWitness> {
        self.pause_writer_renewal().await?;
        let epoch = self.writer_epoch();
        let survivor = (absent + 1) % 3;
        let settled = time::timeout(Duration::from_secs(8), async {
            loop {
                if let Ok(cut) = self.observer.historical_published_cut(self.stream).await {
                    break cut;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        }).await.context("The surviving keepers never agreed on published history")?;
        let through = settled.prefix.head;
        let physical = settled.highest_observed_promise.context("The holder's promise was absent")?;
        let promised = Epoch(physical.0.checked_add(1).context("The recovery ballot overflowed")?);
        let before = self.witness(through.0).await?;
        self.keepers.prepare_recovery_ballot(PRINCIPALS[3], self.keeper(survivor)?, self.stream, promised, 0x4321).await?;
        self.stop_keeper(survivor).await?;
        self.restart_keeper(survivor).await?;
        ensure!(self.observer.head(self.stream).await == Err(JournalError::Unavailable),
            "The abandoned promise did not disrupt the fresh head");
        let cut = self.observer.historical_published_cut(self.stream).await?;
        ensure!(cut.highest_observed_promise == Some(promised) && cut.prefix.head == through,
            "The restarted quorum did not retain the expected promise and cut");
        let (_, leaf) = self.observer.read_historical_record(&cut.proof, through).await?;
        ensure!(leaf.writer_epoch == Epoch(epoch) && leaf.payload_sha256 == before.payload_sha256,
            "Recovered historical evidence changed the application writer or payload");

        let principal = 1 - self.residence.as_ref().context("RTDB residence is closed")?.principal;
        let node = IpAddr::from([192, 0, 2, u8::try_from(principal + 1)?]);
        let journal = Arc::new(StreamJournal::for_cluster(&self.keepers, PRINCIPALS[principal])?);
        let multi = MultiServing::new(self.database(node, journal)?, MemoryBudget::new(MEMORY))
            .with_residence_gate();
        let assignment = Assigned { preferred: Some(node), known: true };
        ensure!(multi.tick_starting_writer(&assignment).await? == Role::Follower,
            "The cold candidate acquired writer authority from historical evidence");
        ensure!(multi.watch_applied().await.position() == through.0,
            "The cold candidate did not replay the verified cut");
        Ok(before)
    }

    /// Crashes the holder, expires its lease on virtual time, and mounts the recovered writer.
    pub async fn takeover(&mut self) -> Result<()> {
        self.replace_writer(false, None).await
    }

    /// Leaves the expired holder's Flight service available for a stale request.
    pub async fn takeover_with_expired_holder(&mut self) -> Result<()> {
        self.replace_writer(true, None).await
    }

    pub async fn pause_writer_renewal(&mut self) -> Result<()> {
        self.residence
            .as_mut()
            .context("RTDB residence is closed")?
            .stop_renewal()
            .await
    }

    /// Attempts the ordinary startup path while the previous lease is live.
    pub async fn check_live_lease(&self) -> Result<()> {
        let holder = self.residence.as_ref().context("RTDB residence is closed")?;
        ensure!(
            self.open(1 - holder.principal, false, None).await?.is_none(),
            "The candidate became the writer before the previous lease expired"
        );
        ensure!(
            self.observer.verified_writer_epoch(self.stream).await? == Epoch(holder.epoch),
            "The candidate sealed while the previous lease was live"
        );
        Ok(())
    }

    /// Explicitly seals the journal after the known holder's lease expires.
    pub async fn takeover_after_minority(&mut self) -> Result<()> {
        self.replace_writer(false, Some(1)).await
    }

    /// Take over through the normal RTDB admission path after the abandoned promise.
    pub async fn takeover_after_abandoned_promise(&mut self) -> Result<()> {
        self.replace_writer(false, (!self.ordered_writer_grants).then_some(2)).await
    }

    async fn replace_writer(&mut self, retain_holder: bool, settle_above: Option<u64>) -> Result<()> {
        let effect = if retain_holder {
            "residence.expire"
        } else {
            "residence.crash"
        };
        self.io
            .complete(Effect::new(Owner::Rtdb, "multi", effect))
            .await?;
        let mut old = self.residence.take().context("RTDB residence is closed")?;
        let epoch = old.epoch;
        let principal = old.principal;
        if retain_holder {
            ensure!(
                self.stale_residence.is_none(),
                "An expired holder is still mounted"
            );
            old.stop_renewal().await?;
            self.stale_residence = Some(old);
        } else {
            old.crash().await?;
        }
        let expiry = u64::try_from(LEASE_MICROS + 2 * DRIFT_MICROS)?;
        time::advance(Duration::from_micros(expiry)).await;
        let settle = if let Some(distance) = settle_above {
            self.io
                .complete(Effect::new(Owner::Rtdb, "multi", "residence.seal_suffix"))
                .await?;
            Some(Epoch(epoch.checked_add(distance).context("The writer epoch overflowed")?))
        } else {
            None
        };
        let next = self.open(1 - principal, false, settle).await?.context("The successor did not acquire the writer lease")?;
        ensure!(
            next.epoch > epoch,
            "RTDB takeover did not advance the writer epoch"
        );
        self.residence = Some(next);
        Ok(())
    }

    /// Verifies the original signed leaf even after its payload was trimmed.
    /// A retained payload must also hash to the value in the signed leaf.
    pub async fn witness(&self, position: u64) -> Result<JournalWitness> {
        // A newly created stream keeps zero position offset across ordinary checkpoints.
        let at = Lsn(position);
        let head = self.observer.head(self.stream).await?;
        let proof = self.observer.inclusion(self.stream, at, head).await?;
        let leaf = proof.verify(self.observer.anchor())?;
        ensure!(
            leaf.stream == self.stream && leaf.at == at,
            "the signed leaf identifies a different journal position"
        );
        match self.observer.read(self.stream, at, 1, Duration::ZERO).await {
            Ok(page) => {
                let [(observed, bytes)] = page.records.as_slice() else {
                    anyhow::bail!("the chosen journal payload is unavailable at {position}");
                };
                let digest: [u8; 32] = Sha256::digest(bytes).into();
                ensure!(
                    *observed == at && leaf.payload_sha256 == digest,
                    "the chosen journal payload differs from the signed leaf at {position}"
                );
            }
            // A checkpoint retires payloads below its floor. Their signed leaves remain.
            Err(JournalError::Trimmed { floor }) if floor > at => {}
            Err(error) => return Err(error.into()),
        }
        Ok(JournalWitness {
            position,
            writer_epoch: leaf.writer_epoch.0,
            payload_sha256: leaf.payload_sha256,
        })
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(stale) = self.stale_residence.take() {
            stale.crash().await?;
        }
        let result = if let Some(residence) = self.residence.take() {
            residence.stop().await
        } else {
            Ok(())
        };
        let keepers = self.keepers.shutdown().await;
        result?;
        Ok(keepers?)
    }
}

pub struct HeldTrim {
    io: Io,
    release: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<bool>>>,
}

impl HeldTrim {
    /// Resumes the suspended `trim` RPC and returns the checkpoint outcome.
    pub async fn release(mut self) -> Result<bool> {
        self.io
            .complete(Effect::new(
                Owner::Rtdb,
                "multi/stale",
                "checkpoint.stale_trim_release",
            ))
            .await?;
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
        self.task
            .take()
            .context("suspended checkpoint task missing")?
            .await
            .context("suspended checkpoint task panicked")?
    }
}

impl Drop for HeldTrim {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct Residence {
    placement: u64,
    principal: usize,
    epoch: u64,
    multi: Arc<MultiServing>,
    trim_gate: CheckpointTrimGate,
    node: Node,
    node_task: JoinHandle<rtdb_types::Result<()>>,
    flight: ServerHandle,
    flight_task: JoinHandle<rtdb_types::Result<()>>,
    renewal: Option<JoinHandle<Result<()>>>,
    incoming: mpsc::Sender<DuplexStream>,
}

impl Residence {
    async fn start(
        database: Uuid,
        placement: u64,
        principal: usize,
        epoch: u64,
        multi: Arc<MultiServing>,
        trim_gate: CheckpointTrimGate,
        clock: Arc<VirtualClock>,
        assignment: Assigned,
        io: Io,
    ) -> Result<Self> {
        let authenticator = Authenticator::open(
            AuthConfig::SingleRootUser {
                password: Some(Secret::new("secret")),
            },
            MemoryBudget::new(MEMORY),
            clock.clone(),
            Arc::new(NoHttp),
        )
        .await?;
        let services = NodeServices {
            clock: clock.clone(),
            resources: Arc::new(NativeResources::default().with_log_clock(Arc::new({
                let clock = clock.clone();
                move || Ok(clock.now())
            }))),
            ..NodeServices::local(
                authenticator.clone(),
                Arc::new(Observer),
                authenticator.clone(),
                Arc::new(Metrics),
            )
        };
        let options = NodeOptions {
            membership: Membership::Placed,
            default_v1_serving: true,
            execution_memory_bytes: MEMORY,
            cache_bytes: MEMORY / 4,
            compaction_threads: 0,
            artefact_threads: 0,
            automatic_compaction: false,
            automatic_gc: false,
            automatic_artefacts: false,
            ..NodeOptions::default()
        };
        let (node, driver) = Node::open(options, services).await?;
        let permit = node
            .try_reserve_placed_open()?
            .context("RTDB could not reserve a placed open")?;
        let config = FlightConfig {
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            store_only: true,
            ..FlightConfig::default()
        };
        let (flight, server) = ServerDriver::for_dst(config, node.clone(), authenticator, clock)?;
        let (incoming, connections) = mpsc::channel(16);
        let renewal = tokio::spawn({
            let multi = multi.clone();
            let io = io.clone();
            async move {
                loop {
                    let delay = multi
                        .next_deadline(&assignment)
                        .await
                        .context("The placed writer stopped scheduling lease renewal")?;
                    time::sleep(delay).await;
                    io.complete(Effect::new(
                        Owner::Rtdb,
                        format!("multi/{placement}"),
                        "lease.renew",
                    ))
                    .await?;
                    ensure!(
                        matches!(multi.tick(&assignment).await?, Role::Writer(current) if current.0 == epoch),
                        "RTDB residence {placement} lost writer epoch {epoch}"
                    );
                }
            }
        });
        let residence = Self {
            placement,
            principal,
            epoch,
            multi,
            trim_gate,
            node,
            flight,
            incoming,
            node_task: tokio::spawn(driver.run()),
            flight_task: tokio::spawn(server.run_dst(connections, io, placement)),
            renewal: Some(renewal),
        };
        residence
            .node
            .attach_multi(
                DATABASE.to_owned(),
                residence.multi.clone(),
                ApplicationPlacement {
                    installation: database,
                    directory_epoch: placement,
                },
                permit,
            )
            .await?;
        Ok(residence)
    }

    async fn crash(mut self) -> Result<()> {
        self.flight_task.abort();
        self.node_task.abort();
        for task in [&mut self.flight_task, &mut self.node_task] {
            match task.await {
                Ok(result) => result?,
                Err(error) if error.is_cancelled() => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.stop_renewal().await
    }

    async fn stop(mut self) -> Result<()> {
        let renewal = self.stop_renewal().await;
        self.flight.shutdown();
        let flight = (&mut self.flight_task).await;
        let multi = self.multi.close_residence().await;
        self.node.shutdown();
        let node = (&mut self.node_task).await;
        flight??;
        multi?;
        node??;
        renewal
    }

    async fn stop_renewal(&mut self) -> Result<()> {
        let Some(renewal) = self.renewal.take() else {
            return Ok(());
        };
        renewal.abort();
        match renewal.await {
            Ok(result) => result,
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for Residence {
    fn drop(&mut self) {
        if let Some(renewal) = &self.renewal {
            renewal.abort();
        }
        self.flight_task.abort();
        self.node_task.abort();
    }
}

struct VirtualClock(Instant);
impl Clock for VirtualClock {
    fn now(&self) -> Timestamp {
        Timestamp(UTC_ORIGIN_MICROS.saturating_add(self.monotonic_micros()))
    }

    fn monotonic_micros(&self) -> i64 {
        i64::try_from(self.0.elapsed().as_micros()).unwrap_or(i64::MAX)
    }
}

struct NoHttp;
#[async_trait]
impl HttpTransport for NoHttp {
    async fn request(&self, _: HttpRequest) -> rtdb_types::Result<HttpResponse> {
        Err(Anomaly::fault(
            "dst/http",
            "Unexpected external HTTP request",
        ))
    }
}

struct Observer;
impl CollectionObserver for Observer {
    fn table_failed(&self, _: Option<&TableRef>, error: &Anomaly) {
        panic!("Unexpected collection failure: {error}");
    }
}

struct Metrics;
impl CatalogMetrics for Metrics {
    fn metrics(&self) -> rtdb_types::Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

struct ScheduledObjects {
    io: Io,
    store: MemoryStore,
}

impl ScheduledObjects {
    async fn complete(&self, operation: &str, key: Option<&ObjectKey>) -> rtdb_storage::Result<()> {
        let endpoint = key.map_or("objects", |key| {
            let path = key.as_str();
            // An epoch's allocation sequence is stable while its encrypted digest varies by run.
            if path.parse::<ObjectId>().is_ok() {
                path.rsplit_once('/').expect("canonical object path").0
            } else {
                path
            }
        });
        self.io
            .complete(Effect::new(Owner::Rtdb, endpoint, operation))
            .await
            .map_err(|error| StorageError::Task(error.to_string()))
    }
}

#[async_trait]
impl ObjectStore for ScheduledObjects {
    fn permits_shared_read_cache(&self) -> bool {
        self.store.permits_shared_read_cache()
    }

    async fn search_staging_owner(
        &self,
    ) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        self.store.search_staging_owner().await
    }

    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> {
        self.complete("object.head", Some(key)).await?;
        self.store.head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        self.complete("object.get", Some(key)).await?;
        self.store.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
        self.complete("object.get_range", Some(key)).await?;
        self.store.get_range(key, range).await
    }

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> {
        self.complete("object.put", Some(key)).await?;
        self.store.put(key, bytes).await?;
        self.complete("object.put.reply", Some(key)).await
    }

    async fn put_file(&self, _: &ObjectKey, _: &Path) -> rtdb_storage::Result<()> {
        Err(StorageError::Task(
            "The DST object store accepts only in-memory publications".to_owned(),
        ))
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> {
        self.complete("object.list", directory).await?;
        self.store.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
        self.complete("object.delete", Some(key)).await?;
        self.store.delete(key).await
    }

    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> rtdb_storage::Result<bool> {
        self.complete("object.reclaim", Some(key)).await?;
        self.store.reclaim_unreachable_object(key).await
    }
}

/// Schedule Flight exchanges at request and response delivery. HTTP/2 control
/// frames and write fragmentation stay inside the socketless transport.
#[derive(Clone)]
pub(crate) struct ScheduledFlight<S> {
    inner: S,
    io: Io,
    placement: u64,
    request_sequence: Arc<AtomicU64>,
}

impl<S> ScheduledFlight<S> {
    pub(crate) fn new(inner: S, io: Io, placement: u64) -> Self {
        Self {
            inner,
            io,
            placement,
            request_sequence: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl<S: NamedService> NamedService for ScheduledFlight<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> Service<http::Request<B>> for ScheduledFlight<S>
where
    B: Send + 'static,
    S: Service<http::Request<B>, Response = http::Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let sequence = self.request_sequence.fetch_add(1, Ordering::Relaxed);
        let endpoint = format!(
            "flight/{}/{sequence}{}",
            self.placement,
            request.uri().path()
        );
        let io = self.io.clone();
        let replacement = self.inner.clone();
        let mut service = std::mem::replace(&mut self.inner, replacement);

        Box::pin(async move {
            if io
                .complete(Effect::new(Owner::Host, &endpoint, "flight.request"))
                .await
                .is_err()
            {
                return Ok(Status::unavailable("Scheduled Flight request loss").into_http());
            }
            let response = service.call(request).await?;
            if io
                .complete(Effect::new(Owner::Rtdb, endpoint, "flight.reply"))
                .await
                .is_err()
            {
                return Ok(Status::unavailable("Scheduled Flight reply loss").into_http());
            }
            Ok(response)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_journal_logkeeper::testing::dst::{Outcome, Quiescence, Scheduler};

    #[test]
    fn scheduled_flight_loses_requests_before_and_replies_after_service() {
        let quiescence = Quiescence::default();
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        quiescence.install(&mut runtime);
        runtime
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let (mut scheduler, io) = Scheduler::new(0, quiescence);
                let invoked = Arc::new(AtomicU64::new(0));
                let application = tower::service_fn({
                    let invoked = invoked.clone();
                    move |_: http::Request<()>| {
                        invoked.fetch_add(1, Ordering::Relaxed);
                        std::future::ready(Ok::<_, std::convert::Infallible>(http::Response::new(
                            Body::empty(),
                        )))
                    }
                });
                let mut service = ScheduledFlight::new(application, io, 1);
                let result = scheduler
                    .drive(
                        async {
                            let request =
                                || http::Request::builder().uri("/test").body(()).unwrap();
                            for expected in [
                                Some("Scheduled Flight request loss"),
                                Some("Scheduled Flight reply loss"),
                                None,
                            ] {
                                let response = service.call(request()).await.unwrap();
                                let status = Status::from_header_map(response.headers());
                                assert_eq!(status.as_ref().map(Status::message), expected);
                                if let Some(status) = status {
                                    assert_eq!(status.code(), tonic::Code::Unavailable);
                                }
                            }
                        },
                        None,
                        |effect| {
                            if (effect.owner == Owner::Host && effect.endpoint == "flight/1/0/test")
                                || (effect.owner == Owner::Rtdb
                                    && effect.endpoint == "flight/1/1/test")
                            {
                                Outcome::Lose
                            } else {
                                Outcome::Complete
                            }
                        },
                    )
                    .await;
                result.unwrap();
                assert_eq!(invoked.load(Ordering::Relaxed), 2);
            });
    }

    async fn connect_store(
        fixture: &Fixture,
    ) -> Result<(
        arrow_flight::flight_service_client::FlightServiceClient<Channel>,
        tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    )> {
        use arrow_flight::{HandshakeRequest, flight_service_client::FlightServiceClient};
        let mut client = FlightServiceClient::new(fixture.channel().await?);
        let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
        handshake.metadata_mut().insert(
            "authorization",
            tonic::metadata::MetadataValue::from_static("Basic eHRkYjpzZWNyZXQ="),
        );
        handshake.metadata_mut().insert(
            "x-xtdb-database",
            tonic::metadata::MetadataValue::from_static(DATABASE),
        );
        handshake.metadata_mut().insert(
            crate::STORE_RELEASE_HEADER,
            tonic::metadata::MetadataValue::from_static(crate::LINKED_STORE_RELEASE),
        );
        let accepted = client.handshake(handshake).await?;
        let bearer = accepted.metadata().get("authorization").unwrap().clone();
        let mut greeting = accepted.into_inner();
        while greeting.message().await?.is_some() {}
        Ok((client, bearer))
    }

    async fn store_append(
        client: &mut arrow_flight::flight_service_client::FlightServiceClient<Channel>,
        bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
        incarnation: [u8; 16],
        key_id: u8,
        key: &[u8],
        value: &[u8],
    ) -> Result<u64> {
        use arrow_flight::Action;
        use prost::Message as _;
        use crate::rtdb::store::v1 as store;

        let body = store::AppendRequest {
            incarnation: incarnation.to_vec(),
            key: vec![key_id; 32],
            writes: vec![store::Write {
                key: key.to_vec(),
                value: Some(value.to_vec()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut request = tonic::Request::new(Action {
            r#type: "rtdb.store.v1.Append".into(),
            body: body.encode_to_vec().into(),
        });
        request.metadata_mut().insert("authorization", bearer.clone());
        let mut response = client.do_action(request).await?.into_inner();
        let reply = store::AppendReply::decode(response.message().await?.unwrap().body)?;
        ensure!(response.message().await?.is_none());
        match reply.outcome {
            Some(store::append_reply::Outcome::Committed(stamp)) => Ok(stamp.version),
            other => anyhow::bail!("expected committed Store append, got {other:?}"),
        }
    }

    fn run_checkpoint_fault_cut(
        seed: u64,
        cut: &'static str,
        replay: Option<Vec<rtdb_journal_logkeeper::testing::dst::Decision>>,
    ) -> (
        Vec<rtdb_journal_logkeeper::testing::dst::Decision>,
        JournalWitness,
        JournalWitness,
        (u64, Option<u64>, u64),
    ) {
        std::thread::Builder::new()
            .name(format!("flight-dst-{cut}"))
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let is_replay = replay.is_some();
                let quiescence = Quiescence::default();
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                quiescence.install(&mut runtime);
                runtime
                    .enable_time()
                    .start_paused(true)
                    .build()
                    .unwrap()
                    .block_on(async {
                        let (mut scheduler, io) = Scheduler::new(seed, quiescence);
                        let arm_cut = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                        let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                        let arm_in_task = arm_cut.clone();
                        let fired_in_task = fired.clone();
                        let result = scheduler
                            .drive(
                                async move {
                                    let mut fixture = Fixture::start(seed, io).await?;
                                    let incarnation = fixture.incarnation();
                                    let (mut holder, holder_bearer) = connect_store(&fixture).await?;
                                    store_append(
                                        &mut holder,
                                        &holder_bearer,
                                        incarnation,
                                        1,
                                        b"dst/marker",
                                        b"base",
                                    )
                                    .await?;
                                    fixture.checkpoint().await?;

                                    let before_cut = store_append(
                                        &mut holder,
                                        &holder_bearer,
                                        incarnation,
                                        2,
                                        b"dst/before-cut",
                                        b"suffix-1",
                                    )
                                    .await?;
                                    let before_witness = fixture.witness(before_cut).await?;
                                    let (floor_before, _, head_before) = fixture.retained_prefix().await?;

                                    arm_in_task.store(true, Ordering::SeqCst);
                                    let interrupted = fixture.request_checkpoint().await;
                                    arm_in_task.store(false, Ordering::SeqCst);
                                    ensure!(
                                        is_replay || fired_in_task.load(Ordering::SeqCst),
                                        "checkpoint fault cut {cut} was not reached"
                                    );
                                    ensure!(
                                        interrupted.is_err(),
                                        "checkpoint succeeded across fault cut {cut}"
                                    );
                                    let (floor_after_cut, _, head_after_cut) =
                                        fixture.retained_prefix().await?;
                                    let committed = matches!(cut, "checkpoint.committed" | "checkpoint.trim");
                                    ensure!(
                                        (head_after_cut > head_before) == committed,
                                        "unexpected checkpoint record visibility at {cut}"
                                    );
                                    ensure!(
                                        floor_after_cut == floor_before,
                                        "floor advanced before trim completed at {cut}"
                                    );

                                    drop(holder);
                                    fixture.takeover_with_expired_holder().await?;
                                    let (mut successor, successor_bearer) = connect_store(&fixture).await?;
                                    let after_takeover = store_append(
                                        &mut successor,
                                        &successor_bearer,
                                        incarnation,
                                        3,
                                        b"dst/after-takeover",
                                        b"suffix-2",
                                    )
                                    .await?;
                                    let after_witness = fixture.witness(after_takeover).await?;
                                    let prefix_before_stale = fixture.retained_prefix().await?;

                                    let stale = fixture.request_stale_checkpoint().await;
                                    ensure!(
                                        !matches!(stale, Ok(true)),
                                        "expired holder published a checkpoint after takeover: {stale:?}"
                                    );
                                    let prefix_after_stale = fixture.retained_prefix().await?;
                                    ensure!(
                                        (prefix_after_stale.0, prefix_after_stale.1)
                                            == (prefix_before_stale.0, prefix_before_stale.1),
                                        "expired holder altered the signed checkpoint prefix"
                                    );

                                    fixture.checkpoint().await?;
                                    let final_prefix = fixture.retained_prefix().await?;
                                    ensure!(
                                        final_prefix.0 > floor_before && final_prefix.2 >= after_takeover,
                                        "successor checkpoint did not advance floor safely"
                                    );
                                    ensure!(
                                        fixture.witness(before_cut).await? == before_witness
                                            && fixture.witness(after_takeover).await? == after_witness,
                                        "signed witnesses changed across checkpoint recovery"
                                    );
                                    ensure!(
                                        store_append(
                                            &mut successor,
                                            &successor_bearer,
                                            incarnation,
                                            2,
                                            b"dst/before-cut",
                                            b"suffix-1",
                                        )
                                        .await?
                                            == before_cut
                                            && store_append(
                                                &mut successor,
                                                &successor_bearer,
                                                incarnation,
                                                3,
                                                b"dst/after-takeover",
                                                b"suffix-2",
                                            )
                                            .await?
                                                == after_takeover,
                                        "idempotent retries changed committed versions"
                                    );
                                    drop(successor);
                                    fixture.shutdown().await?;
                                    Ok::<_, anyhow::Error>((before_witness, after_witness, final_prefix))
                                },
                                replay.as_deref(),
                                move |effect| {
                                    if arm_cut.load(Ordering::SeqCst)
                                        && !fired.load(Ordering::SeqCst)
                                        && effect.owner == Owner::Rtdb
                                        && effect.operation == cut
                                    {
                                        fired.store(true, Ordering::SeqCst);
                                        Outcome::Lose
                                    } else {
                                        Outcome::Complete
                                    }
                                },
                            )
                            .await;
                        let (before_witness, after_witness, final_prefix) = result.unwrap().unwrap();
                        (
                            scheduler.trace().to_vec(),
                            before_witness,
                            after_witness,
                            final_prefix,
                        )
                    })
            })
            .unwrap()
            .join()
            .unwrap()
    }

    #[test]
    fn checkpoint_fault_cuts_preserve_committed_suffix_and_fence_stale_holder() {
        for (seed, cut) in [
            (1, "checkpoint.captured"),
            (2, "checkpoint.committed"),
            (3, "checkpoint.trim"),
        ] {
            let (tape, before, after, prefix) = run_checkpoint_fault_cut(seed, cut, None);
            if cut == "checkpoint.trim" {
                let (_, replayed_before, replayed_after, replayed_prefix) =
                    run_checkpoint_fault_cut(seed, cut, Some(tape));
                assert_eq!(
                    (replayed_before.position, replayed_before.writer_epoch),
                    (before.position, before.writer_epoch)
                );
                assert_eq!(
                    (replayed_after.position, replayed_after.writer_epoch),
                    (after.position, after.writer_epoch)
                );
                assert_eq!(replayed_prefix, prefix);
            }
        }
    }

    fn run_in_flight_stale_trim(
        seed: u64,
        replay: Option<Vec<rtdb_journal_logkeeper::testing::dst::Decision>>,
    ) -> (
        Vec<rtdb_journal_logkeeper::testing::dst::Decision>,
        JournalWitness,
        JournalWitness,
        (u64, Option<u64>, u64),
    ) {
        std::thread::Builder::new()
            .name("flight-dst-in-flight-stale-trim".to_owned())
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let quiescence = Quiescence::default();
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                quiescence.install(&mut runtime);
                runtime
                    .enable_time()
                    .start_paused(true)
                    .build()
                    .unwrap()
                    .block_on(async {
                        let (mut scheduler, io) = Scheduler::new(seed, quiescence);
                        let result = scheduler
                            .drive(
                                async move {
                                    let mut fixture = Fixture::start(seed, io).await?;
                                    let incarnation = fixture.incarnation();
                                    let (mut holder, holder_bearer) = connect_store(&fixture).await?;
                                    store_append(
                                        &mut holder,
                                        &holder_bearer,
                                        incarnation,
                                        11,
                                        b"dst/marker",
                                        b"base",
                                    )
                                    .await?;
                                    fixture.checkpoint().await?;

                                    let before_cut = store_append(
                                        &mut holder,
                                        &holder_bearer,
                                        incarnation,
                                        12,
                                        b"dst/before-cut",
                                        b"suffix-1",
                                    )
                                    .await?;
                                    let before_witness = fixture.witness(before_cut).await?;
                                    let (floor_before, _, head_before) = fixture.retained_prefix().await?;

                                    let held_trim = fixture.pause_checkpoint_before_trim().await?;
                                    let (floor_paused, _, head_paused) = fixture.retained_prefix().await?;
                                    ensure!(
                                        head_paused > head_before && floor_paused == floor_before,
                                        "checkpoint did not pause between append_checkpoint and stream.trim"
                                    );

                                    drop(holder);
                                    fixture.takeover_with_expired_holder().await?;
                                    let (mut successor, successor_bearer) = connect_store(&fixture).await?;
                                    let after_takeover = store_append(
                                        &mut successor,
                                        &successor_bearer,
                                        incarnation,
                                        13,
                                        b"dst/after-takeover",
                                        b"suffix-2",
                                    )
                                    .await?;
                                    let after_witness = fixture.witness(after_takeover).await?;
                                    let prefix_before_release = fixture.retained_prefix().await?;

                                    let stale = held_trim.release().await;
                                    ensure!(
                                        stale.is_err(),
                                        "in-flight stale trim RPC succeeded after takeover: {stale:?}"
                                    );
                                    let prefix_after_release = fixture.retained_prefix().await?;
                                    ensure!(
                                        (prefix_after_release.0, prefix_after_release.1)
                                            == (prefix_before_release.0, prefix_before_release.1),
                                        "in-flight stale trim RPC altered the signed checkpoint prefix"
                                    );

                                    fixture.checkpoint().await?;
                                    let final_prefix = fixture.retained_prefix().await?;
                                    ensure!(
                                        final_prefix.0 > floor_before && final_prefix.2 >= after_takeover,
                                        "successor checkpoint did not advance floor safely"
                                    );
                                    ensure!(
                                        fixture.witness(before_cut).await? == before_witness
                                            && fixture.witness(after_takeover).await? == after_witness,
                                        "signed witnesses changed across in-flight stale trim"
                                    );
                                    ensure!(
                                        store_append(
                                            &mut successor,
                                            &successor_bearer,
                                            incarnation,
                                            12,
                                            b"dst/before-cut",
                                            b"suffix-1",
                                        )
                                        .await?
                                            == before_cut
                                            && store_append(
                                                &mut successor,
                                                &successor_bearer,
                                                incarnation,
                                                13,
                                                b"dst/after-takeover",
                                                b"suffix-2",
                                            )
                                            .await?
                                                == after_takeover,
                                        "idempotent retries changed committed versions"
                                    );
                                    drop(successor);
                                    fixture.shutdown().await?;
                                    Ok::<_, anyhow::Error>((before_witness, after_witness, final_prefix))
                                },
                                replay.as_deref(),
                                |_| Outcome::Complete,
                            )
                            .await;
                        let (before_witness, after_witness, final_prefix) = result.unwrap().unwrap();
                        (
                            scheduler.trace().to_vec(),
                            before_witness,
                            after_witness,
                            final_prefix,
                        )
                    })
            })
            .unwrap()
            .join()
            .unwrap()
    }

    #[test]
    fn in_flight_stale_trim_rpc_is_fenced_after_takeover_and_replays() {
        let (tape, before, after, prefix) = run_in_flight_stale_trim(7, None);
        let (_, replayed_before, replayed_after, replayed_prefix) =
            run_in_flight_stale_trim(7, Some(tape));
        assert_eq!(
            (replayed_before.position, replayed_before.writer_epoch),
            (before.position, before.writer_epoch)
        );
        assert_eq!(
            (replayed_after.position, replayed_after.writer_epoch),
            (after.position, after.writer_epoch)
        );
        assert_eq!(replayed_prefix, prefix);
    }
}
