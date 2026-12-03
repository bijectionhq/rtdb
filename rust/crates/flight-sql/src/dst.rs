//! In-process Multi and Flight fixture for the shared deterministic I/O scheduler.

use std::{
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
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
use rtdb_format::journal::ObjectId;
use rtdb_journal_logkeeper::{
    Journal, JournalError, LogHandle, Lsn,
    testing::{
        Call, Fault, FaultJournal,
        dst::{Effect, Io, Owner},
    },
};
use rtdb_maintenance::CollectionObserver;
use rtdb_node::{
    ApplicationPlacement, Clock, Membership, MultiServing, NativeResources, Node, NodeOptions,
    NodeServices, SignedTime, StampSource, TestCell,
};
use rtdb_plan::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_storage::{Error as StorageError, ExpectedObject, MemoryStore, ObjectKey, ObjectStore, StoredObject};
use rtdb_types::{Anomaly, MemoryBudget, TableRef, Timestamp};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::{
    io::DuplexStream,
    sync::mpsc,
    task::JoinHandle,
    time::Instant,
};
use tonic::{
    Status,
    body::Body,
    codegen::{Service, http},
    server::NamedService,
    transport::{Channel, Endpoint},
};
use uuid::Uuid;

use crate::{DeploymentAdminAuthority, FlightConfig, ServerDriver, ServerHandle};

const DATABASE: &str = "xtdb";
/// The holder alternates between the cell's nodes 1 and 2; node 3 only observes the log.
const OBSERVER: u8 = 3;
const UTC_ORIGIN_MICROS: i64 = 1_620_198_000_000_000;
const STAMP_DRIFT_MICROS: i64 = 1;
const MEMORY: usize = 64 << 20;

/// The bytes chosen at one journal position.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct JournalWitness {
    pub position: u64,
    pub payload_sha256: [u8; 32],
}

/// Runs the production Flight service and a placed Multi database on the caller's paused Tokio runtime.
/// Store clients use the `xtdb` database with Basic credentials `xtdb:secret`.
pub struct Fixture {
    io: Io,
    database: Uuid,
    clock: Arc<VirtualClock>,
    cell: TestCell,
    log: LogHandle,
    observer: LogHandle,
    /// The last node to mount, which stays the holder while a successor fails to mount.
    holder: Holder,
    residence: Option<Residence>,
    connections: Arc<AtomicU64>,
    deployment_admin: Option<Arc<dyn DeploymentAdminAuthority>>,
}

#[derive(Clone, Copy)]
struct Holder {
    placement: u64,
    epoch: u64,
}

impl Fixture {
    pub async fn start(seed: u64, io: Io) -> Result<Self> {
        Self::start_with(seed, io, None).await
    }

    /// Like `start`, with each residence's Flight listener serving `rtdb.admin.v1` under `deployment_admin`.
    pub async fn start_administered(seed: u64, io: Io, deployment_admin: Arc<dyn DeploymentAdminAuthority>) -> Result<Self> {
        Self::start_with(seed, io, Some(deployment_admin)).await
    }

    async fn start_with(seed: u64, io: Io, deployment_admin: Option<Arc<dyn DeploymentAdminAuthority>>) -> Result<Self> {
        let clock = Arc::new(VirtualClock(Instant::now()));
        let objects = Arc::new(ScheduledObjects {
            io: io.clone(),
            store: MemoryStore::default(),
        });
        let stamps = Arc::new(VirtualStamps {
            clock: clock.clone(),
            drift_micros: STAMP_DRIFT_MICROS,
        });
        let cell = TestCell::over(
            objects,
            Arc::new({
                let clock = clock.clone();
                move || clock.now()
            }),
            stamps,
        );
        let database = Uuid::from_u128((0x5254_4442_4453_5401 << 64) | u128::from(seed));
        let log = cell.log(database).await;
        let observer = cell.log_on(OBSERVER, &log);
        let mut fixture = Self {
            io,
            database,
            clock,
            cell,
            log,
            observer,
            holder: Holder { placement: 1, epoch: 1 },
            residence: None,
            connections: Arc::new(AtomicU64::new(0)),
            deployment_admin,
        };
        fixture.residence = Some(fixture.open(fixture.holder, &[]).await?);
        Ok(fixture)
    }

    /// The residence of `holder`'s node under its Writer claim, over a journal that first faults `faults`.
    async fn open(&self, holder: Holder, faults: &[(Call, Fault)]) -> Result<Residence> {
        let (log, journal) = self.cell.faulted_log_on(u8::try_from(holder.placement)?, &self.log);
        for (call, fault) in faults {
            journal.inject(*call, fault.clone());
        }
        let multi = self.cell.try_writer(self.database, &log, holder.epoch).await?;
        let multi = Arc::new(
            MultiServing::new(multi, Arc::clone(&self.cell.memory), Arc::clone(&self.cell.buffers))
                .with_residence_gate(),
        );
        Residence::start(self.database, holder, journal, multi, self.deployment_admin.clone(), self.clock.clone(), self.io.clone()).await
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
        let placement = self.holder.placement;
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
        self.holder.epoch
    }

    /// Faults the holder's next `call` to its journal.
    pub fn inject(&self, call: Call, fault: Fault) -> Result<()> {
        self.residence
            .as_ref()
            .context("RTDB residence is closed")?
            .journal
            .inject(call, fault);
        Ok(())
    }

    /// The position of the log's last record.
    pub async fn journal_head(&self) -> Result<u64> {
        Ok(self.observer.head_lin().await?.head.0)
    }

    /// Crashes the holder and mounts a successor on the other node under a claim at the next epoch, which deposes
    /// the holder.
    pub async fn takeover(&mut self) -> Result<()> {
        self.crash().await?;
        self.mount_successor(&[]).await
    }

    /// Crashes the holder, leaving the database without a residence until a successor mounts.
    pub async fn crash(&mut self) -> Result<()> {
        self.io
            .complete(Effect::new(Owner::Rtdb, "multi", "residence.crash"))
            .await?;
        self.residence
            .take()
            .context("RTDB residence is closed")?
            .crash()
            .await
    }

    /// Mounts a successor on the other node under a claim at the next epoch, over a journal that first faults
    /// `faults`. A successor that fails to mount leaves the holder as it was, so a retry claims the same epoch.
    pub async fn mount_successor(&mut self, faults: &[(Call, Fault)]) -> Result<()> {
        ensure!(self.residence.is_none(), "the holder is still mounted");
        let successor = Holder {
            placement: 3 - self.holder.placement,
            epoch: self.holder.epoch.checked_add(1).context("The writer epoch overflowed")?,
        };
        self.residence = Some(self.open(successor, faults).await?);
        self.holder = successor;
        Ok(())
    }

    /// The payload at `position`, which must still be above the log's floor.
    pub async fn witness(&self, position: u64) -> Result<JournalWitness> {
        let at = Lsn(position);
        let page = match self.observer.read(at, 1, Duration::ZERO).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { floor }) => {
                anyhow::bail!("the journal payload at {position} is trimmed below floor {}", floor.0)
            }
            Err(error) => return Err(error.into()),
        };
        let [(observed, bytes)] = page.records.as_slice() else {
            anyhow::bail!("the journal payload is unavailable at {position}");
        };
        ensure!(*observed == at, "the journal returned position {} for {position}", observed.0);
        Ok(JournalWitness {
            position,
            payload_sha256: Sha256::digest(bytes).into(),
        })
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(residence) = self.residence.take() {
            residence.stop().await?;
        }
        Ok(())
    }
}

struct Residence {
    journal: Arc<FaultJournal<dyn Journal>>,
    multi: Arc<MultiServing>,
    node: Node,
    node_task: JoinHandle<rtdb_types::Result<()>>,
    flight: ServerHandle,
    flight_task: JoinHandle<rtdb_types::Result<()>>,
    incoming: mpsc::Sender<DuplexStream>,
}

impl Residence {
    async fn start(
        database: Uuid,
        holder: Holder,
        journal: Arc<FaultJournal<dyn Journal>>,
        multi: Arc<MultiServing>,
        deployment_admin: Option<Arc<dyn DeploymentAdminAuthority>>,
        clock: Arc<VirtualClock>,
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
            resources: Arc::new(NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_log_clock(Arc::new({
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
            deployment_admin,
            ..FlightConfig::default()
        };
        let (flight, server) = ServerDriver::for_dst(config, node.clone(), authenticator, clock)?;
        let (incoming, connections) = mpsc::channel(16);
        let residence = Self {
            journal,
            multi,
            node,
            flight,
            incoming,
            node_task: tokio::spawn(driver.run()),
            flight_task: tokio::spawn(server.run_dst(connections, io, holder.placement)),
        };
        residence
            .node
            .attach_multi(
                DATABASE.to_owned(),
                residence.multi.clone(),
                ApplicationPlacement {
                    installation: database,
                    directory_epoch: holder.placement,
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
        Ok(())
    }

    async fn stop(mut self) -> Result<()> {
        self.flight.shutdown();
        let flight = (&mut self.flight_task).await;
        let multi = self.multi.close_residence().await;
        self.node.shutdown();
        let node = (&mut self.node_task).await;
        flight??;
        multi?;
        node??;
        Ok(())
    }
}

impl Drop for Residence {
    fn drop(&mut self) {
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

/// Signed time that follows the virtual clock: every challenge is answered with `[now - drift, now + drift]`.
struct VirtualStamps {
    clock: Arc<VirtualClock>,
    drift_micros: i64,
}

#[async_trait]
impl StampSource for VirtualStamps {
    async fn stamp(&self, challenge: [u8; 32]) -> rtdb_types::Result<SignedTime> {
        let now = self.clock.now().0;
        Ok(SignedTime {
            challenge,
            lower: Timestamp(now.saturating_sub(self.drift_micros)),
            upper: Timestamp(now.saturating_add(self.drift_micros)),
        })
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

    async fn get_expecting(&self, key: &ObjectKey, sha256: &[u8; 32]) -> rtdb_storage::Result<Bytes> {
        self.complete("object.get", Some(key)).await?;
        self.store.get_expecting(key, sha256).await
    }

    async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> rtdb_storage::Result<Bytes> {
        self.complete("object.get", Some(key)).await?;
        self.store.get_expecting_sealed(key, expected).await
    }

    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> rtdb_storage::Result<()> {
        self.store.prefetch_sealed(key, expected).await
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
}
