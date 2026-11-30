//! Acceptance through the installed journal daemon and RTDB's ordinary clients.

#[allow(dead_code)]
#[path = "../../kafka/tests/support/kafka_tls.rs"]
mod tls_fixture;

use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use ordered_logkeeper::ordered::daemon::{
    ApplicationRoute, Client, Credentials, EndpointAddress, Manifest, SuccessorRoute,
};
use ordered_logkeeper::ordered::service::{
    Route, WithdrawnWorker,
    wire::{self, Decision, Operation, Reply, WireError},
};
use ordered_logkeeper::ordered::{
    APPEND_RECORD_CHARGE_BYTES, AppendClass, AppendResult, Checkpoint, CheckpointPreparation,
    Command, Custody, Enrollment, Fingerprint, Grant, Hold, Outcome, Placement, Principal, Refusal,
    Request, RequestId, TrimResult, Window,
};
use ring::digest::{SHA256, digest};
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rtdb_directory::{DeploymentRecord, Directory, MemoryDirectory, now_ms};
use rtdb_multi::deployment::CellStorage;
use rtdb_multi::keys::{KeyService, LocalKeyService};
use rtdb_multi::admin;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::task::JoinHandle;
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        crypto::ring as tls_ring,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        version::TLS13,
    },
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEADLINE: Duration = Duration::from_secs(20);
const FRAME: usize = 5 << 20;

async fn eventually<T>(mut probe: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(DEADLINE, async {
        loop {
            if let Some(found) = probe().await {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("condition never became observable")
}

fn ordered_cli(command: &str, manifest: &Path, args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .arg(command)
        .arg("--manifest")
        .arg(manifest)
        .args(args)
        .output()
        .unwrap()
}

fn ordered_cli_ok(command: &str, manifest: &Path, args: &[&str]) -> Vec<u8> {
    let output = ordered_cli(command, manifest, args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    output.stdout
}

fn reserve_port() -> std::net::TcpListener {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap()
}

fn write_json(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

struct Identity {
    credentials: Value,
    pin: Fingerprint,
}

impl Identity {
    fn new(directory: &Path, name: &str, issuer: &tls_fixture::Credential) -> Self {
        let leaf = tls_fixture::Credential::new(name, true, Some(issuer));
        let certificate = directory.join(format!("{name}.crt"));
        let key = directory.join(format!("{name}.key"));
        fs::write(&certificate, leaf.certificate.to_pem().unwrap()).unwrap();
        fs::write(&key, leaf.key.private_key_to_pem_pkcs8().unwrap()).unwrap();
        let pin = digest(&SHA256, &leaf.certificate.to_der().unwrap())
            .as_ref()
            .try_into()
            .unwrap();
        Self {
            credentials: json!({ "certificate": certificate, "key": key, "roots": directory.join("ca.crt") }),
            pin,
        }
    }

    fn client(&self, route: &Value) -> Client {
        Client::new(
            serde_json::from_value(route.clone()).unwrap(),
            &serde_json::from_value(self.credentials.clone()).unwrap(),
        )
        .unwrap()
    }

    fn pin_for(&self, role: Value) -> Value {
        json!({ "certificate": self.pin, "role": role })
    }
}

type DaemonJob = JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>>;

struct Voter {
    address: SocketAddr,
    port: Option<std::net::TcpListener>,
    manifest: PathBuf,
    stop: CancellationToken,
    job: Option<DaemonJob>,
}

impl Voter {
    fn manifest(&self) -> Manifest {
        Manifest::read(&self.manifest).unwrap()
    }

    fn start(&mut self) {
        let manifest = self.manifest();
        drop(self.port.take());
        self.job = Some(tokio::spawn(manifest.run(self.stop.clone())));
    }

    async fn stop(&mut self) {
        self.stop.cancel();
        if let Some(job) = self.job.take() {
            tokio::time::timeout(DEADLINE, job)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }
}

impl Drop for Voter {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(job) = &self.job {
            job.abort();
        }
    }
}

struct Cohort {
    voters: Vec<Voter>,
    group: PathBuf,
    route: Value,
}

struct Authority {
    data: tempfile::TempDir,
    issuer: tls_fixture::Credential,
    group_spec: Value,
    placement: Placement,
    administrator: Identity,
    custodian: Identity,
    router: Identity,
    workers: [Identity; 2],
    enrollments: [Enrollment; 2],
}

impl Authority {
    fn new(deployment: Uuid, ordinary: u64, maintenance: u64, replay_holds: u64) -> Self {
        let data = tempfile::tempdir().unwrap();
        let path = data.path();
        let issuer = tls_fixture::Credential::new("ordered-acceptance-ca", true, None);
        fs::write(path.join("ca.crt"), issuer.certificate.to_pem().unwrap()).unwrap();
        let placement = Placement {
            deployment,
            incarnation: Uuid::new_v4(),
            group: Uuid::new_v4(),
            generation: 1,
        };
        // Fixed ordering makes worker 0 the first gateway candidate.
        let enrollments = [0, 1].map(|index| Enrollment {
            worker: Uuid::from_u128(index as u128 + 1),
            serial: index as u64 + 1,
        });
        let administrator = Identity::new(path, "administrator", &issuer);
        let custodian = Identity::new(path, "custodian", &issuer);
        let router = Identity::new(path, "router", &issuer);
        let workers = [0, 1].map(|index| Identity::new(path, &format!("worker-{index}"), &issuer));
        let initial_history = [7_u8; 32];
        let empty_digest = [0_u8; 32];
        let group_spec = json!({
            "placement": placement,
            "limits": {
                "enrolled_workers": 2,
                "replay_holds": replay_holds,
                "retry_positions": 128,
                "retained_data_bytes": ordinary + maintenance,
                "maintenance_bytes": maintenance,
                "serving_lease": 60_000,
                "clock_drift": 1_000,
            },
            "initial_checkpoint": {
                "cut": {"next_lsn": 0, "history": initial_history},
                "root": empty_digest,
                "manifest": empty_digest,
                "custody": {"allocation": Uuid::new_v4(), "revision": 1, "provider": empty_digest},
            },
            "initial_window": {"allocation": Uuid::new_v4(), "serial": 1, "bytes": ordinary},
            "maximum_prefix_bytes": ordinary + maintenance + (1 << 20),
            "maximum_application_frame": FRAME,
            "clients": [
                administrator.pin_for(json!({"kind": "administrator"})),
                custodian.pin_for(json!({"kind": "custodian"})),
                router.pin_for(json!({"kind": "route_reader"})),
                workers[0].pin_for(json!({"kind": "worker", "enrollment": enrollments[0]})),
                workers[1].pin_for(json!({"kind": "worker", "enrollment": enrollments[1]})),
            ],
        });
        Self {
            data,
            issuer,
            group_spec,
            placement,
            administrator,
            custodian,
            router,
            workers,
            enrollments,
        }
    }

    fn cohort(&self, name: &str, predecessor: Option<&ApplicationRoute>) -> Cohort {
        let mut peers = Vec::new();
        let mut manifests = Vec::new();
        for index in 0..3 {
            let label = format!("{name}-voter-{index}");
            let voter = Uuid::new_v4();
            let port = reserve_port();
            let address = port.local_addr().unwrap();
            let identity = Identity::new(self.data.path(), &label, &self.issuer);
            let barrier_key = self.data.path().join(format!("{label}.ed25519"));
            let pair = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
            fs::write(&barrier_key, pair.as_ref()).unwrap();
            let key = Ed25519KeyPair::from_pkcs8(pair.as_ref()).unwrap();
            let receipt_key: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
            peers.push(json!({
                "voter": voter,
                "zone": format!("az-{index}"),
                "endpoint": {"address": address, "server_name": "localhost", "certificate": identity.pin},
                "receipt_key": receipt_key,
            }));
            let manifest = json!({
                "voter": voter,
                "listen": address,
                "directory": self.data.path().join(&label),
                "credentials": identity.credentials,
                "barrier_key": barrier_key,
                "maximum_connections": 64,
                "exchange_ms": 2_500,
            });
            manifests.push((label, port, address, manifest));
        }
        let mut group = self.group_spec.clone();
        group["voters"] = json!(peers);
        if let Some(source) = predecessor {
            group["predecessor"] = json!(source.group);
            group["predecessor_keys"] = json!(source.verification_keys);
        }
        let group_path = self.data.path().join(format!("{name}-group.json"));
        write_json(&group_path, &group);
        let voters: Vec<_> = manifests
            .into_iter()
            .map(|(label, port, address, mut manifest)| {
                manifest["groups"] = json!([group]);
                let path = self.data.path().join(format!("{label}.json"));
                write_json(&path, &manifest);
                Voter {
                    address,
                    port: Some(port),
                    manifest: path,
                    stop: CancellationToken::new(),
                    job: None,
                }
            })
            .collect();
        let route = voters[0]
            .manifest()
            .application_route(self.placement.deployment)
            .unwrap();
        Cohort {
            voters,
            group: group_path,
            route: serde_json::to_value(route).unwrap(),
        }
    }

    async fn start(&self, name: &str) -> Cohort {
        let mut cohort = self.cohort(name, None);
        for voter in &mut cohort.voters {
            voter.manifest().initialize().unwrap();
            voter.start();
        }
        let control = self.administrator.client(&cohort.route);
        eventually(async || match control.call(Operation::Route).await {
            Ok(Reply::Route(route)) => Some(route),
            _ => None,
        })
        .await;
        for expected in self.enrollments {
            let observed = route(&control).await;
            assert_eq!(
                execute(
                    &control,
                    request(
                        observed,
                        Principal::Administrator,
                        Command::Enroll {
                            worker: expected.worker,
                            expected: None
                        }
                    )
                )
                .await
                .receipt
                .outcome,
                Ok(Outcome::Enrolled(expected)),
            );
        }
        cohort
    }
}

async fn route(client: &Client) -> Route {
    let Reply::Route(view) = client.call(Operation::Route).await.unwrap() else {
        panic!("the installed journal did not report its route");
    };
    view
}

fn request(view: Route, principal: Principal, command: Command) -> Request {
    Request {
        placement: view.placement,
        principal,
        id: RequestId::fresh(view.position, view.retry_positions).unwrap(),
        command,
    }
}

async fn execute(client: &Client, request: Request) -> Decision {
    let Reply::Decision(decision) = client.call(Operation::Execute(request)).await.unwrap() else {
        panic!("the journal did not return a decision");
    };
    decision
}

async fn grant(client: &Client, who: Enrollment) -> (Grant, Hold) {
    let view = route(client).await;
    let decision = execute(
        client,
        request(
            view,
            Principal::Worker(who),
            Command::Grant {
                expected: view.writer,
                candidate: who,
            },
        ),
    )
    .await;
    let Outcome::Granted { grant, recovery } = decision.receipt.outcome.unwrap() else {
        panic!("the worker did not obtain its recovery grant");
    };
    (grant, recovery)
}

async fn release(client: &Client, hold: Hold) {
    assert!(
        matches!(client.call(Operation::Release { hold }).await.unwrap(),
        Reply::Released(released) if released == hold)
    );
}

// This stands at the caller's transport boundary, after authentication. It
// proves the daemon started sending the reply, then makes delivery fail.
struct DropReply<S>(S);

impl<S: AsyncRead + Unpin> AsyncRead for DropReply<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut byte = [0_u8];
        let mut observed = ReadBuf::new(&mut byte);
        match Pin::new(&mut self.0).poll_read(cx, &mut observed) {
            Poll::Ready(Ok(())) if !observed.filled().is_empty() => Poll::Ready(Err(
                io::Error::new(io::ErrorKind::ConnectionAborted, "discarded ordered reply"),
            )),
            result => result,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for DropReply<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

async fn discard_reply(identity: &Identity, route: &ApplicationRoute, original: Request) {
    let credentials: Credentials = serde_json::from_value(identity.credentials.clone()).unwrap();
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(credentials.roots).unwrap())
        .unwrap();
    let mut tls = ClientConfig::builder_with_provider(Arc::new(tls_ring::default_provider()))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![CertificateDer::from_pem_file(credentials.certificate).unwrap()],
            PrivateKeyDer::from_pem_file(credentials.key).unwrap(),
        )
        .unwrap();
    tls.alpn_protocols = vec![b"logkeeper-application/1".to_vec()];
    let endpoint = &route.endpoints[0];
    let stream = endpoint.connect().await.unwrap();
    let mut channel = TlsConnector::from(Arc::new(tls))
        .connect(endpoint.server_name.clone().try_into().unwrap(), stream)
        .await
        .unwrap();
    let (_, peer) = channel.get_ref();
    let leaf = peer.peer_certificates().unwrap().first().unwrap();
    assert_eq!(
        digest(&SHA256, leaf.as_ref()).as_ref(),
        endpoint.certificate
    );
    channel.write_all(&route.group).await.unwrap();
    let outcome = wire::exchange(
        DropReply(channel),
        route.placement,
        Operation::Execute(original),
        route.maximum_frame,
        DEADLINE,
    )
    .await;
    assert!(
        matches!(outcome, Err(WireError::Io(error)) if error.kind() == io::ErrorKind::ConnectionAborted)
    );
}

fn append(view: Route, grant: Grant, class: AppendClass, payload: Bytes) -> Request {
    request(
        view,
        Principal::Worker(grant.enrollment),
        Command::Append {
            references: None,
            grant,
            class,
            expected_next: view.head.next_lsn,
            timestamp: 1,
            payload,
        },
    )
}

async fn reconcile(client: &Client, grant: Grant, original: Request) -> AppendResult {
    let Reply::Reconciled(appended) = client
        .call(Operation::Reconcile { grant, original })
        .await
        .unwrap()
    else {
        panic!("the surviving journal did not return the exact original append");
    };
    appended
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custodian_disposes_expired_withdrawn_worker_before_trim() {
    withdrawn_worker_disposal_and_trim(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawn_worker_hold_blocks_trim_past_the_deadline_without_disposal() {
    withdrawn_worker_disposal_and_trim(false).await;
}

async fn withdrawn_worker_disposal_and_trim(automatic_disposal: bool) {
    let deployment = DeploymentRecord::new("shop", "acceptance", Vec::new(), now_ms());
    let mut authority = Authority::new(deployment.id.parse().unwrap(), 4096, 1024, 1);
    authority.group_spec["limits"]["serving_lease"] = json!(3_000);
    authority.group_spec["limits"]["clock_drift"] = json!(5_000);
    let cohort = authority.start("disposal").await;
    let administrator = authority.administrator.client(&cohort.route);
    let custodian = authority.custodian.client(&cohort.route);
    let worker = authority.workers[0].client(&cohort.route);
    let enrollment = authority.enrollments[0];
    let principal = Principal::Worker(enrollment);
    let (grant, recovery) = grant(&worker, enrollment).await;
    release(&worker, recovery).await;

    let payload = Bytes::from_static(b"pinned by a withdrawn reader");
    let record = execute(
        &worker,
        append(route(&worker).await, grant, AppendClass::Data, payload),
    )
    .await;
    let Outcome::Appended(record) = record.receipt.outcome.unwrap() else {
        panic!("the test record was not appended");
    };
    let read = execute(
        &worker,
        request(route(&worker).await, principal, Command::Barrier),
    )
    .await;
    let Outcome::Barrier { read, .. } = read.receipt.outcome.unwrap() else {
        panic!("the worker did not acquire a read hold");
    };
    assert_eq!(read.owner, enrollment);
    assert_eq!(read.through, record.cut);

    let initial = route(&custodian).await;
    let selected = Checkpoint {
        cut: record.cut,
        root: [19; 32],
        manifest: [23; 32],
        custody: Custody {
            allocation: Uuid::new_v4(),
            revision: 2,
            provider: [29; 32],
        },
    };
    let preparation = CheckpointPreparation {
        erasure: false,
        checkpoint: selected.cut,
        root: selected.root,
        source: grant,
        base: initial.checkpoint,
        custody: selected.custody,
        usable_bytes: 64 << 20,
        descriptor: [31; 32],
    };
    let custody = async |command| {
        execute(
            &custodian,
            request(route(&custodian).await, Principal::Custodian, command),
        )
        .await
        .receipt
        .outcome
    };
    let lease = execute(
        &worker,
        request(route(&worker).await, principal, Command::Lease { grant }),
    )
    .await;
    let Outcome::Leased { lease_end, .. } = lease.receipt.outcome.unwrap() else {
        panic!("the worker did not acquire its serving lease");
    };
    assert_eq!(
        execute(
            &administrator,
            request(
                route(&administrator).await,
                Principal::Administrator,
                Command::Withdraw { enrollment },
            ),
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::Withdrawn),
    );
    let deadline = lease_end + initial.clock_drift;
    let withdrawn = route(&custodian).await;
    assert!(withdrawn.writer.grant.is_none());
    assert!(withdrawn.time < lease_end);
    let service = if automatic_disposal {
        Some(start_disposal_custodian(&authority, &cohort, deployment).await)
    } else {
        None
    };
    let pending = async || {
        let Reply::WithdrawnWorkers(workers) = custodian
            .call(Operation::WithdrawnWorkers { after: None })
            .await
            .unwrap()
        else {
            panic!("the journal did not report withdrawn hold owners");
        };
        workers
    };
    let expected_worker = WithdrawnWorker {
        enrollment,
        eligible_at: Some(deadline),
    };
    let wait_until = async |time: u64| {
        tokio::time::sleep(Duration::from_millis(
            time.saturating_sub(now_ms().try_into().unwrap()),
        ))
        .await;
    };
    wait_until(lease_end).await;
    assert_eq!(pending().await, [expected_worker]);
    let idle = route(&custodian).await;
    assert_eq!(idle.position, withdrawn.position);
    assert_eq!(idle.time, withdrawn.time);
    assert_eq!(idle.floor, initial.floor);

    if automatic_disposal {
        tokio::time::timeout(DEADLINE, async {
            while !pending().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the custodian did not dispose the expired enrollment on the idle journal");
        let disposed = route(&custodian).await;
        assert!(disposed.time >= deadline);
        assert_eq!(disposed.position, idle.position + 1);
        assert_eq!(disposed.checkpoint, initial.checkpoint);
        assert_eq!(disposed.floor, initial.floor);
    } else {
        wait_until(deadline + 250).await;
        assert_eq!(pending().await, [expected_worker]);
        assert_eq!(route(&custodian).await.time, idle.time);
    }

    assert_eq!(
        custody(Command::PrepareCheckpoint { preparation, references: None }).await,
        Ok(Outcome::CheckpointPrepared(preparation)),
    );
    assert_eq!(
        custody(Command::Publish {
            checkpoint: selected
        })
        .await,
        Ok(Outcome::Published(selected)),
    );
    if automatic_disposal {
        eventually(async || (route(&custodian).await.floor == selected.cut).then_some(())).await;
    } else {
        let trim = Command::Trim {
            selected,
            through: selected.cut,
        };
        assert_eq!(custody(trim).await, Err(Refusal::Unavailable));
        let blocked = route(&custodian).await;
        assert!(blocked.time > deadline);
        assert_eq!(blocked.floor, initial.floor);
        assert_eq!(pending().await, [expected_worker]);
    }
    if let Some((cancel, service)) = service {
        cancel.cancel();
        tokio::time::timeout(DEADLINE, service).await.unwrap().unwrap().unwrap();
    }
}

async fn start_disposal_custodian(
    authority: &Authority,
    cohort: &Cohort,
    deployment: DeploymentRecord,
) -> (CancellationToken, JoinHandle<rtdb_types::Result<()>>) {
    use rtdb_multi::journal::hosted::custodian;

    let root = authority.data.path();
    let keys = Arc::new(LocalKeyService::new(root.join("keys")).unwrap());
    let storage = CellStorage::Local { root: root.join("serving") };
    let archive = CellStorage::Local { root: root.join("archive") };
    admin::initialize_storage(&storage, keys.as_ref()).await.unwrap();
    admin::initialize_storage(&archive, keys.as_ref()).await.unwrap();
    let installed = |identity: &Identity, role: Value| {
        json!({
            "incarnation": deployment.incarnation,
            "log_epoch": deployment.log_epoch,
            "authority": role,
            "route": cohort.route,
            "credentials": identity.credentials,
        })
    };
    let standby = authority.enrollments[1];
    let manifest = root.join("custodian.json");
    write_json(&manifest, &json!([{
        "deployment": deployment,
        "worker": installed(&authority.workers[1], json!({"kind": "worker", "enrollment": standby})),
        "custody": installed(&authority.custodian, json!({"kind": "custody"})),
        "endpoints": [{ "enrollment": standby, "control": "127.0.0.1:1", "pgwire": "127.0.0.1:2" }],
        "archive": archive,
        "archive_prefix": "checkpoints",
    }]));
    let cancel = CancellationToken::new();
    let service = tokio::spawn(custodian::run(custodian::Settings {
        placements: Some(manifest),
        discovery: None,
        serving: storage,
        archive,
        keys,
        broker: None,
        memory: rtdb_columnar::MemoryBudget::new(1 << 30),
    }, cancel.clone()));
    (cancel, service)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordered_cli_reuses_worker_roster_capacity_after_exact_withdrawal() {
    let authority = Authority::new(Uuid::new_v4(), 4096, 1024, 1);
    let mut cohort = authority.start("churn").await;
    let control = authority.data.path().join("worker-control.json");
    write_json(&control, &json!({
        "credentials": authority.administrator.credentials,
        "route": cohort.route,
    }));

    let withdraw = |enrollment: Enrollment| {
        ordered_cli_ok("ordered-withdraw", &control, &[
            "--worker", &enrollment.worker.to_string(), "--serial", &enrollment.serial.to_string(),
        ]);
    };
    let worker = Uuid::new_v4();
    let blocked = ordered_cli("ordered-enroll", &control, &["--worker", &worker.to_string()]);
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("Capacity"));
    withdraw(authority.enrollments[0]);

    let mut previous = authority.enrollments[1].serial;
    for _ in 0..8 {
        let worker = Uuid::new_v4();
        let enrollment: Enrollment = serde_json::from_slice(&ordered_cli_ok(
            "ordered-enroll", &control, &["--worker", &worker.to_string()],
        )).unwrap();
        assert_eq!(enrollment.worker, worker);
        assert!(enrollment.serial > previous);
        previous = enrollment.serial;
        withdraw(enrollment);
        let disposed: Enrollment = serde_json::from_slice(&ordered_cli_ok(
            "ordered-dispose-worker", &control, &[
                "--worker", &worker.to_string(), "--serial", &enrollment.serial.to_string(),
                "--disposition", &"01".repeat(32),
            ],
        )).unwrap();
        assert_eq!(disposed, enrollment);
    }
    for voter in &mut cohort.voters {
        voter.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordered_cli_repairs_the_cohort_after_reconciling_lost_appends_and_reads() {
    const ORDINARY: u64 = 4096;
    let authority = Authority::new(Uuid::new_v4(), ORDINARY, 1024, 1);
    let mut cohort = authority.start("initial").await;
    let deployment = authority.placement.deployment.to_string();
    let installed: ApplicationRoute = serde_json::from_slice(&ordered_cli_ok(
        "ordered-route", &cohort.voters[0].manifest, &["--deployment", &deployment],
    )).unwrap();
    assert_eq!(installed.placement, authority.placement);
    let old = authority.workers[0].client(&cohort.route);
    let next = authority.workers[1].client(&cohort.route);
    let custody = authority.custodian.client(&cohort.route);
    let (incumbent, first_recovery) = grant(&old, authority.enrollments[0]).await;
    let before = route(&old).await;
    let payload = Bytes::from(vec![9; (ORDINARY - APPEND_RECORD_CHARGE_BYTES) as usize]);
    let original = append(before, incumbent, AppendClass::Data, payload.clone());
    discard_reply(&authority.workers[0], &installed, original.clone()).await;
    let appended = reconcile(&old, incumbent, original.clone()).await;
    assert_eq!(appended.lsn, before.head.next_lsn);
    assert_eq!(appended.byte_end, ORDINARY);
    assert_eq!(route(&old).await.head, appended.cut);

    // A read whose reply is lost is never replayed: its exact resend conflicts,
    // the reader releases it by identity, and a fresh read admits its own hold.
    let lost_request = request(
        route(&old).await,
        Principal::Worker(incumbent.enrollment),
        Command::Barrier,
    );
    discard_reply(&authority.workers[0], &installed, lost_request.clone()).await;
    let resent = execute(&old, lost_request.clone()).await;
    assert_eq!(resent.receipt.outcome, Err(Refusal::Conflict));
    assert!(resent.barrier.is_none());
    let released = execute(
        &old,
        request(
            route(&old).await,
            Principal::Worker(incumbent.enrollment),
            Command::ReleaseRead {
                read: lost_request.id,
            },
        ),
    )
    .await;
    assert_eq!(released.receipt.outcome, Ok(Outcome::Released));
    let read_request = request(
        route(&old).await,
        Principal::Worker(incumbent.enrollment),
        Command::Barrier,
    );
    let admitted = execute(&old, read_request.clone()).await;
    let Outcome::Barrier { read, .. } = admitted.receipt.outcome.unwrap() else {
        panic!("the fresh read was not admitted after releasing the lost one");
    };
    assert_eq!(read.id, read_request.id);
    assert_eq!(read.through, appended.cut);
    assert!(admitted.barrier.is_some());

    let EndpointAddress::Socket(failed_voter) = installed.endpoints[0].address else { panic!("test voter must use a socket address") };
    cohort
        .voters
        .iter_mut()
        .find(|voter| voter.address == failed_voter)
        .unwrap()
        .stop()
        .await;
    let (replacement, second_recovery) = grant(&next, authority.enrollments[1]).await;
    assert_eq!(replacement.epoch, incumbent.epoch + 1);
    assert_eq!(second_recovery.through, appended.cut);
    let view = route(&next).await;
    assert_eq!(view.window_spent, ORDINARY);
    assert_eq!(
        execute(
            &next,
            append(
                view,
                replacement,
                AppendClass::Data,
                Bytes::from_static(b"ordinary")
            )
        )
        .await
        .receipt
        .outcome,
        Err(Refusal::Capacity),
    );
    assert_eq!(
        execute(
            &old,
            append(
                view,
                incumbent,
                AppendClass::Maintenance,
                Bytes::from_static(b"late")
            )
        )
        .await
        .receipt
        .outcome,
        Err(Refusal::Stale),
    );
    let maintained = execute(
        &next,
        append(
            route(&next).await,
            replacement,
            AppendClass::Maintenance,
            Bytes::from_static(b"bounded maintenance"),
        ),
    )
    .await;
    let Outcome::Appended(maintained) = maintained.receipt.outcome.unwrap() else {
        panic!("maintenance could not use the standing reservation");
    };
    assert_eq!(maintained.class, AppendClass::Maintenance);
    let pressure = route(&next).await;
    assert_eq!(pressure.window_spent, ORDINARY);
    assert_eq!(pressure.maintenance_retained, maintained.byte_end);
    assert_eq!(pressure.last_maintenance, Some(maintained.cut));
    assert_eq!(
        reconcile(&next, replacement, original.clone()).await,
        appended
    );

    let exact = Checkpoint {
        cut: maintained.cut,
        root: [19; 32],
        manifest: [23; 32],
        custody: Custody {
            allocation: Uuid::new_v4(),
            revision: 2,
            provider: [29; 32],
        },
    };
    // This case drives the journal authority in isolation. The separate RTDB
    // case below supplies the real provider validation and recoverable copy.
    let view = route(&custody).await;
    let inspect = Operation::InspectCheckpoint {
        base: view.checkpoint,
        from: view.checkpoint.cut,
        through: maintained.cut,
        maximum_bytes: ORDINARY + 1024,
    };
    assert!(matches!(
        next.call(inspect.clone()).await.unwrap(),
        Reply::Refused(Refusal::Unauthorized)
    ));
    let Reply::Replay(candidate) = custody.call(inspect).await.unwrap() else {
        panic!("the custodian cannot discover the retained chosen input");
    };
    assert_eq!(candidate.through, maintained.cut);
    assert_eq!(
        candidate
            .records
            .iter()
            .map(|row| row.result)
            .collect::<Vec<_>>(),
        [appended, maintained]
    );
    let preparation = CheckpointPreparation {
        erasure: false,
        checkpoint: exact.cut,
        root: exact.root,
        source: replacement,
        base: view.checkpoint,
        custody: exact.custody,
        usable_bytes: 64 << 20,
        descriptor: [31; 32],
    };
    assert_eq!(
        execute(
            &custody,
            request(
                view,
                Principal::Custodian,
                Command::PrepareCheckpoint { preparation, references: None }
            )
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::CheckpointPrepared(preparation))
    );
    let checkpoint_replay = |from| Operation::CheckpointReplay {
        preparation,
        base: view.checkpoint,
        from,
        maximum_bytes: ORDINARY + 1024,
    };
    assert!(matches!(
        next.call(checkpoint_replay(view.checkpoint.cut))
            .await
            .unwrap(),
        Reply::Refused(Refusal::Unauthorized)
    ));
    let mut alien = view.checkpoint.cut;
    alien.history[0] ^= 1;
    assert!(matches!(
        custody.call(checkpoint_replay(alien)).await.unwrap(),
        Reply::Refused(Refusal::Invalid)
    ));
    let Reply::Replay(prepared) = custody
        .call(checkpoint_replay(view.checkpoint.cut))
        .await
        .unwrap()
    else {
        panic!("the custodian lost its exact chosen input under ordinary pressure");
    };
    assert_eq!(prepared.through, maintained.cut);
    assert_eq!(prepared.records.len(), 2);
    assert_eq!(prepared.records[0].result, appended);
    assert_eq!(prepared.records[1].result, maintained);

    assert_eq!(
        execute(
            &custody,
            request(
                route(&custody).await,
                Principal::Custodian,
                Command::Publish { checkpoint: exact }
            )
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::Published(exact))
    );
    assert!(matches!(
        custody
            .call(checkpoint_replay(view.checkpoint.cut))
            .await
            .unwrap(),
        Reply::Refused(Refusal::Stale)
    ));

    release(&old, first_recovery).await;
    release(&next, second_recovery).await;
    let trim = Command::Trim {
        selected: exact,
        through: exact.cut,
    };
    assert_eq!(
        execute(
            &custody,
            request(route(&custody).await, Principal::Custodian, trim.clone())
        )
        .await
        .receipt
        .outcome,
        Err(Refusal::Unavailable),
        "the read that overlapped handoff still owns its replay interval"
    );
    let Reply::Replay(page) = old
        .call(Operation::Replay {
            hold: read,
            from: read.start,
            maximum_bytes: ORDINARY,
        })
        .await
        .unwrap()
    else {
        panic!("the displaced worker lost the live read hold");
    };
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].payload, payload);
    release(&old, read).await;
    assert!(
        execute(&old, read_request).await.barrier.is_none(),
        "a released marker cannot acquire a new proof"
    );
    assert_eq!(
        execute(
            &custody,
            request(route(&custody).await, Principal::Custodian, trim)
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::Trimmed(TrimResult {
            from: view.floor,
            through: exact.cut,
            ordinary_bytes: appended.byte_end - appended.byte_start,
            maintenance_bytes: maintained.byte_end - maintained.byte_start,
        }))
    );
    assert_eq!(route(&next).await.maintenance_retained, 0);
    assert!(matches!(
        old.call(Operation::Replay {
            hold: read,
            from: read.start,
            maximum_bytes: ORDINARY
        })
        .await
        .unwrap(),
        Reply::Refused(Refusal::Unavailable)
    ));
    assert_eq!(
        reconcile(&next, replacement, original.clone()).await,
        appended
    );
    let mut conflicting = original.clone();
    let Command::Append { payload, .. } = &mut conflicting.command else {
        unreachable!()
    };
    *payload = Bytes::from_static(b"different bytes");
    assert!(matches!(
        next.call(Operation::Reconcile {
            grant: replacement,
            original: conflicting
        })
        .await
        .unwrap(),
        Reply::Refused(Refusal::Conflict)
    ));

    let view = route(&custody).await;
    let funded = Window {
        allocation: Uuid::new_v4(),
        serial: view.window.serial + 1,
        bytes: ORDINARY,
    };
    assert_eq!(
        execute(
            &custody,
            request(
                view,
                Principal::Custodian,
                Command::FundWindow { window: funded }
            )
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::WindowFunded(funded))
    );
    let continued = execute(
        &next,
        append(
            route(&next).await,
            replacement,
            AppendClass::Data,
            Bytes::from_static(b"next"),
        ),
    )
    .await;
    assert!(matches!(
        continued.receipt.outcome,
        Ok(Outcome::Appended(_))
    ));
    let selected = route(&next).await;

    let mut successor = authority.cohort("successor", Some(&installed));
    let tickets: Vec<_> = successor
        .voters
        .iter()
        .enumerate()
        .map(|(index, voter)| {
            let ticket = authority.data.path().join(format!("reservation-{index}"));
            ordered_cli_ok("ordered-reserve-repair", &voter.manifest,
                &["--deployment", &deployment, "--output", ticket.to_str().unwrap()]);
            ticket
        })
        .collect();
    let source = cohort
        .voters
        .iter()
        .find(|voter| voter.address != failed_voter)
        .unwrap();
    let package = authority.data.path().join("sealed-cohort");
    let seal = |tickets| ordered_cli("ordered-seal-repair", &source.manifest, &[
        "--destination", successor.group.to_str().unwrap(),
        "--output", package.to_str().unwrap(), "--tickets", tickets,
    ]);
    assert!(!seal(tickets[0].to_str().unwrap()).status.success());
    assert_eq!(route(&next).await.head, selected.head);
    let tickets = tickets.iter().map(|ticket| ticket.to_str().unwrap()).collect::<Vec<_>>().join(",");
    let sealed = seal(&tickets);
    assert!(sealed.status.success(), "{}", String::from_utf8_lossy(&sealed.stderr));
    assert!(matches!(
        next.call(Operation::Route).await.unwrap(),
        Reply::Refused(Refusal::CohortSealed)
    ));
    for voter in &mut successor.voters {
        ordered_cli_ok("ordered-install-repair", &voter.manifest,
            &["--deployment", &deployment, "--package", package.to_str().unwrap()]);
        voter.start();
    }
    let mut ordered_route: ApplicationRoute = serde_json::from_value(cohort.route.clone()).unwrap();
    let repaired_route: ApplicationRoute = serde_json::from_value(successor.route.clone()).unwrap();
    ordered_route.successors.push(SuccessorRoute {
        predecessor: ordered_route.group,
        group: repaired_route.group,
        endpoints: repaired_route.endpoints,
    });
    ordered_route
        .verification_keys
        .extend(repaired_route.verification_keys);
    let repaired = authority.workers[1].client(&serde_json::to_value(ordered_route).unwrap());
    let inherited = eventually(async || match repaired.call(Operation::Route).await {
        Ok(Reply::Route(view)) => Some(view),
        _ => None,
    })
    .await;
    assert_eq!(inherited.head, selected.head);
    assert_eq!(inherited.floor, exact.cut);
    assert_eq!(inherited.checkpoint, exact);
    assert_eq!(inherited.writer, selected.writer);
    assert_eq!(inherited.window, funded);
    assert_eq!(reconcile(&repaired, replacement, original).await, appended);
    assert!(matches!(
        execute(
            &repaired,
            append(
                inherited,
                replacement,
                AppendClass::Data,
                Bytes::from_static(b"after repair")
            )
        )
        .await
        .receipt
        .outcome,
        Ok(Outcome::Appended(_))
    ));

    for voter in &mut successor.voters {
        voter.stop().await;
    }
    for voter in &mut cohort.voters {
        voter.stop().await;
    }
}

#[test]
fn installed_cell_leaves_a_worker_slot_and_resolves_the_custody_manifest() {
    use rtdb_multi::journal::cell::InstalledCell;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("cell.json");
    let voters: Vec<_> = (1_u8..=3).map(|index| json!({
        "voter": Uuid::from_u128(u128::from(index)),
        "zone": format!("zone-{index}"),
        "endpoint": format!("voter-{index}:5448"),
        "server_name": format!("voter-{index}"),
        "certificate": vec![index; 32],
        "receipt_key": format!("{index:064x}"),
    })).collect();
    let mut definition = json!({
        "cell": "custody-test", "ca": "ca.pem", "archive_root": "archive", "keys": "keys",
        "custody_manifest": "custody.json", "voters": voters,
        "limits": {
            "enrolled_workers": 1, "replay_holds": 8, "retry_positions": 128,
            "retained_data_bytes": 1_048_576, "maintenance_bytes": 262_144,
            "serving_lease": 60_000, "clock_drift": 500,
        },
        "maximum_prefix_bytes": 2_097_152, "maximum_application_frame": FRAME,
        "administrator_pin": vec![4; 32], "route_reader_pin": vec![5; 32],
        "workers": [{
            "worker": Uuid::from_u128(7), "certificate": vec![6; 32],
            "control": "127.0.0.1:5444", "pgwire": "127.0.0.1:5432",
        }],
    });

    write_json(&path, &definition);
    assert!(matches!(InstalledCell::read(&path), Err(error) if error.message.as_deref()
        .is_some_and(|message| message.contains("leave room for one more enrollment"))));

    definition["limits"]["enrolled_workers"] = json!(2);
    write_json(&path, &definition);
    let cell = InstalledCell::read(&path).unwrap();
    assert_eq!(cell.custody_manifest, Some(root.path().join("custody.json")));
}

fn start_runtime_voters(authority: &Authority) -> (Cohort, Value) {
    let mut cohort = authority.cohort("runtime", None);
    let management = &authority.group_spec["clients"];
    for voter in &mut cohort.voters {
        let mut definition: Value = serde_json::from_slice(&fs::read(&voter.manifest).unwrap()).unwrap();
        definition["groups"] = json!([]);
        definition["management"] = management.clone();
        write_json(&voter.manifest, &definition);
        voter.manifest().initialize().unwrap();
        voter.start();
    }
    let group: Value = serde_json::from_slice(&fs::read(&cohort.group).unwrap()).unwrap();
    (cohort, group)
}

fn write_runtime_cell(
    authority: &Authority,
    group: &Value,
    archive_root: &Path,
    keys_dir: &Path,
    control: SocketAddr,
    pgwire: SocketAddr,
) -> PathBuf {
    let root = authority.data.path();
    let voters: Vec<_> = group["voters"].as_array().unwrap().iter().map(|voter| {
        let receipt: Vec<u8> = serde_json::from_value(voter["receipt_key"].clone()).unwrap();
        json!({
            "voter": voter["voter"], "zone": voter["zone"],
            "endpoint": voter["endpoint"]["address"], "server_name": voter["endpoint"]["server_name"],
            "certificate": voter["endpoint"]["certificate"],
            "receipt_key": receipt.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
        })
    }).collect();

    let cell_file = root.join("runtime-cell.json");
    let pem = |identity: &Identity| json!({
        "certificate": identity.credentials["certificate"], "key": identity.credentials["key"],
    });
    write_json(&cell_file, &json!({
        "cell": "runtime", "ca": root.join("ca.crt"), "archive_root": archive_root, "keys": keys_dir,
        "limits": group["limits"], "maximum_prefix_bytes": group["maximum_prefix_bytes"],
        "maximum_application_frame": FRAME, "exchange_ms": 2_500, "voters": voters,
        "administrator_pin": authority.administrator.pin, "route_reader_pin": authority.router.pin,
        "custodian_pin": authority.custodian.pin,
        "workers": [{
            "worker": authority.enrollments[0].worker, "certificate": authority.workers[0].pin,
            "control": control, "pgwire": pgwire,
        }],
        "credentials": {
            "administrator": pem(&authority.administrator), "route_reader": pem(&authority.router),
            "worker": pem(&authority.workers[0]), "custodian": pem(&authority.custodian),
        },
    }));
    cell_file
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custodian_discovers_a_published_runtime_journal_and_trims_it() {
    use rtdb_multi::journal::{cell::{InstalledCell, Role}, hosted::custodian};

    let authority = Authority::new(Uuid::new_v4(), 2 << 20, 24 << 20, 8);
    let root = authority.data.path();
    let (mut cohort, group) = start_runtime_voters(&authority);
    let archive_root = root.join("archive");
    let keys_dir = root.join("keys");
    let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::new(keys_dir.clone()).unwrap());
    let cell_file = write_runtime_cell(&authority, &group, &archive_root, &keys_dir,
        "127.0.0.1:1".parse().unwrap(), "127.0.0.1:2".parse().unwrap());
    let cell = InstalledCell::read(&cell_file).unwrap();
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let unpublished = Uuid::new_v4();
    directory.reserve_installed_journal(unpublished).await.unwrap();
    let admin = cell.access(Role::Administrator).unwrap();
    eventually(async || admin.by_deployment(unpublished).await.ok()).await;
    let deployment = authority.placement.deployment;
    admin.install(directory.as_ref(), keys.as_ref(), deployment, "runtime", "test").await.unwrap();
    let selected_route = admin.by_deployment(deployment).await.unwrap().unwrap().route;
    let route_json = serde_json::to_value(selected_route).unwrap();
    let worker = authority.workers[0].client(&route_json);
    let custody = authority.custodian.client(&route_json);
    let (grant, recovery) = grant(&worker, authority.enrollments[0]).await;
    release(&worker, recovery).await;
    let initial = route(&custody).await;
    let appended = execute(&worker, append(initial, grant, AppendClass::Data,
        Bytes::from_static(b"retained by runtime custody"))).await;
    let Outcome::Appended(record) = appended.receipt.outcome.unwrap() else {
        panic!("the runtime journal did not append");
    };
    let chosen = Checkpoint {
        cut: record.cut, root: [19; 32], manifest: [23; 32],
        custody: Custody { allocation: Uuid::new_v4(), revision: 2, provider: [29; 32] },
    };
    let prepare = CheckpointPreparation {
        erasure: false, checkpoint: chosen.cut, root: chosen.root, source: grant,
        base: initial.checkpoint, custody: chosen.custody, usable_bytes: 64 << 20,
        descriptor: [31; 32],
    };
    let mutate = async |command| execute(&custody, request(route(&custody).await,
        Principal::Custodian, command)).await.receipt.outcome;
    assert_eq!(mutate(Command::PrepareCheckpoint { preparation: prepare, references: None }).await,
        Ok(Outcome::CheckpointPrepared(prepare)));
    assert_eq!(mutate(Command::Publish { checkpoint: chosen }).await, Ok(Outcome::Published(chosen)));
    assert_eq!(route(&custody).await.floor, initial.floor);

    let cancel = CancellationToken::new();
    let service = tokio::spawn(custodian::run(custodian::Settings {
        placements: None,
        discovery: Some(custodian::Discovery::new(directory, &cell).unwrap()),
        serving: CellStorage::Local { root: root.join("serving") },
        archive: CellStorage::Local { root: archive_root },
        keys,
        broker: None,
        memory: rtdb_columnar::MemoryBudget::new(1 << 30),
    }, cancel.clone()));
    eventually(async || (route(&custody).await.floor == chosen.cut).then_some(())).await;
    cancel.cancel();
    tokio::time::timeout(DEADLINE, service).await.unwrap().unwrap().unwrap();
    for voter in &mut cohort.voters { voter.stop().await; }
}
