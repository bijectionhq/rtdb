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
    task::{Context, Poll, ready},
    time::Duration,
};

use anyhow::{Context as _, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use hyper_util::rt::TokioIo;
use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport, Secret};
use rtdb_crypt::LocalKms;
use rtdb_db::{Assigned, MultiDatabase, MultiOptions, Role};
use rtdb_format::journal::ObjectId;
use rtdb_journal_logkeeper::{
    Journal, JournalError, Lsn, StreamId, StreamJournal,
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
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    sync::mpsc,
    task::JoinHandle,
    time::{self, Instant},
};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::{FlightConfig, ServerDriver, ServerHandle};

const PRINCIPALS: [&str; 3] = [
    "urn:logkeeper:client:rtdb-dst-holder",
    "urn:logkeeper:client:rtdb-dst-successor",
    "urn:logkeeper:client:rtdb-dst-observer",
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
    residence: Option<Residence>,
    connections: Arc<AtomicU64>,
}

impl Fixture {
    pub async fn start(seed: u64, io: Io) -> Result<Self> {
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
            residence: None,
            connections: Arc::new(AtomicU64::new(0)),
        };
        fixture.residence = Some(fixture.open(0, true).await?);
        Ok(fixture)
    }

    async fn open(&self, principal: usize, create: bool) -> Result<Residence> {
        let placement = u64::try_from(principal)? + 1;
        let node_ip = IpAddr::from([192, 0, 2, u8::try_from(placement)?]);
        let journal = Arc::new(StreamJournal::for_cluster(
            &self.keepers,
            PRINCIPALS[principal],
        )?);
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
        .with_inline_checkpoint_build();
        if create {
            multi.create().await?;
        }
        let multi =
            Arc::new(MultiServing::new(multi, MemoryBudget::new(MEMORY)).with_residence_gate());
        let Role::Writer(epoch) = multi
            .tick_starting_writer(&Assigned {
                preferred: Some(node_ip),
                known: true,
            })
            .await?
        else {
            anyhow::bail!("RTDB residence {placement} did not acquire the writer lease");
        };
        Residence::start(
            self.database,
            placement,
            principal,
            epoch.0,
            multi,
            self.clock.clone(),
        )
        .await
    }

    /// Opens an independent HTTP/2 connection over scheduled in-memory byte streams.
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
                io.complete(Effect::new(Owner::Host, endpoint.clone(), "flight.connect"))
                    .await?;
                let (client, server) = tokio::io::duplex(128 << 10);
                incoming
                    .send(ScheduledStream::new(
                        server,
                        io.clone(),
                        Owner::Rtdb,
                        endpoint.clone(),
                    ))
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::ConnectionRefused, "RTDB residence is closed")
                    })?;
                Ok::<_, io::Error>(TokioIo::new(ScheduledStream::new(
                    client,
                    io,
                    Owner::Host,
                    endpoint,
                )))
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
        let residence = self
            .residence
            .as_ref()
            .context("RTDB residence is closed")?;
        self.io
            .complete(Effect::new(Owner::Rtdb, "multi", "checkpoint.request"))
            .await?;
        let before = self.observer.retained_prefix(self.stream).await?;
        ensure!(
            residence.multi.checkpoint_journal(1).await?.is_some(),
            "RTDB did not publish a checkpoint"
        );
        let after = self.observer.retained_prefix(self.stream).await?;
        ensure!(
            after.floor > before.floor && after.checkpoint.is_some(),
            "The signed journal did not install the new checkpoint"
        );
        Ok(())
    }

    fn keeper(&self, slot: usize) -> Result<KeeperId> {
        self.ensemble
            .get(slot)
            .copied()
            .context("keeper slot is outside the stream's ensemble")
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

    /// Crashes the holder, expires its lease on virtual time, and mounts the recovered writer.
    pub async fn takeover(&mut self) -> Result<()> {
        self.io
            .complete(Effect::new(Owner::Rtdb, "multi", "residence.crash"))
            .await?;
        let old = self.residence.take().context("RTDB residence is closed")?;
        let epoch = old.epoch;
        let principal = old.principal;
        old.crash().await?;
        let expiry = u64::try_from(LEASE_MICROS + 2 * DRIFT_MICROS)?;
        time::advance(Duration::from_micros(expiry)).await;
        let next = self.open(1 - principal, false).await?;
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

struct Residence {
    placement: u64,
    principal: usize,
    epoch: u64,
    multi: Arc<MultiServing>,
    node: Node,
    node_task: JoinHandle<rtdb_types::Result<()>>,
    flight: ServerHandle,
    flight_task: JoinHandle<rtdb_types::Result<()>>,
    incoming: mpsc::Sender<ScheduledStream>,
}

impl Residence {
    async fn start(
        database: Uuid,
        placement: u64,
        principal: usize,
        epoch: u64,
        multi: Arc<MultiServing>,
        clock: Arc<VirtualClock>,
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
        let residence = Self {
            placement,
            principal,
            epoch,
            multi,
            node,
            flight,
            incoming,
            node_task: tokio::spawn(driver.run()),
            flight_task: tokio::spawn(server.run_dst(connections)),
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
        self.store.put(key, bytes).await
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

type Completion = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

enum WritePermit {
    Idle,
    Waiting(Completion),
    Granted,
}

pub(crate) struct ScheduledStream {
    stream: DuplexStream,
    io: Io,
    owner: Owner,
    endpoint: String,
    permit: WritePermit,
}

impl ScheduledStream {
    fn new(stream: DuplexStream, io: Io, owner: Owner, endpoint: String) -> Self {
        Self {
            stream,
            io,
            owner,
            endpoint,
            permit: WritePermit::Idle,
        }
    }
}

impl AsyncRead for ScheduledStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for ScheduledStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if matches!(self.permit, WritePermit::Idle) {
            let effect = Effect::new(self.owner, self.endpoint.clone(), "flight.write");
            let io = self.io.clone();
            self.permit = WritePermit::Waiting(Box::pin(async move { io.complete(effect).await }));
        }
        if let WritePermit::Waiting(completion) = &mut self.permit {
            let result = ready!(completion.as_mut().poll(cx));
            self.permit = WritePermit::Idle;
            result?;
            self.permit = WritePermit::Granted;
        }
        let result = ready!(Pin::new(&mut self.stream).poll_write(cx, bytes));
        self.permit = WritePermit::Idle;
        Poll::Ready(result)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_journal_logkeeper::testing::dst::{Outcome, Scheduler};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test(start_paused = true)]
    async fn scheduled_flight_write_keeps_lost_bytes_out_of_duplex() {
        let (mut scheduler, io) = Scheduler::new(0);
        let (write, mut read) = tokio::io::duplex(16);
        let mut write = ScheduledStream::new(write, io, Owner::Rtdb, "flight/1/0".into());
        let mut effects = 0;
        let transferred = scheduler
            .drive(
                async {
                    assert!(write.write_all(b"lost").await.is_err());
                    write.write_all(b"delivered").await.unwrap();
                    write.shutdown().await.unwrap();
                    let mut received = Vec::new();
                    read.read_to_end(&mut received).await.unwrap();
                    received
                },
                None,
                |effect| {
                    assert_eq!(
                        *effect,
                        Effect::new(Owner::Rtdb, "flight/1/0", "flight.write")
                    );
                    effects += 1;
                    if effects == 1 {
                        Outcome::Lose
                    } else {
                        Outcome::Complete
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(effects, 2);
        assert_eq!(transferred, b"delivered");
    }
}
