use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use rtdb_auth::{Authenticator, Method, MethodOutcome, PlainMethod, SessionIdentity};
use rtdb_crypto::ConnectionProof;
use rtdb_observe::storage_trace::{PgwirePoint, trace};
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::connection::{NativeSession, NativeSessionBackend, NativeSessionHost};
use rtdb_pg_codec::PgType;
use rtdb_value::error::{Anomaly, Code, ForbiddenKind, Kind, NotFoundKind, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use crate::{
    ServerConfig,
    error::{network, protocol},
    server::CancellationRegistry,
    startup::PgStartup,
    wire::{FlushTiming, Input, Reader, Writer, STARTUP_LIMIT},
};

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}
type Stream = Box<dyn Socket>;

pub(crate) struct Startup {
    pub parameters: BTreeMap<String, String>,
    pub gateway_listener: bool,
    pub database_id: [u8; 16],
    pub _reservation: Arc<MemoryReservation>,
}

pub(crate) struct ConnectionDriver<N: NativeSessionHost> {
    process: i32,
    stream: Stream,
    address: SocketAddr,
    encrypted: bool,
    proof: ConnectionProof,
    node: N,
    auth: Arc<Authenticator>,
    config: Arc<ServerConfig>,
    registry: Arc<CancellationRegistry>,
    cancellation: CancellationToken,
    draining: CancellationToken,
}

impl<N: NativeSessionHost> ConnectionDriver<N> {
    pub fn new(
        process: i32,
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        address: SocketAddr,
        encrypted: bool,
        proof: ConnectionProof,
        node: N,
        auth: Arc<Authenticator>,
        config: Arc<ServerConfig>,
        registry: Arc<CancellationRegistry>,
        cancellation: CancellationToken,
        draining: CancellationToken,
    ) -> Self {
        Self {
            process,
            stream: Box::new(rtdb_cell::database_handle::delivery::protect_socket(stream)),
            address,
            encrypted,
            proof,
            node,
            auth,
            config,
            registry,
            cancellation,
            draining,
        }
    }

    pub async fn run(self) -> Result<()> {
        let memory = Arc::clone(self.node.memory());
        let _region = memory.reserve(32 * 1024)?;
        let mut stream = Some(self.stream);
        let startup = self
            .cancellation
            .run_until_cancelled(tokio::time::timeout(
                self.config.authentication_timeout,
                Box::pin(startup(
                    self.process,
                    &mut stream,
                    self.address,
                    self.encrypted,
                    self.proof,
                    &self.node,
                    &self.auth,
                    &self.config,
                    &self.registry,
                    &self.cancellation,
                )),
            ))
            .await;
        let (session, settings) = match startup {
            None | Some(Err(_)) | Some(Ok(Ok(None))) => return Ok(()),
            Some(Ok(Err(error))) => {
                if let Some(stream) = &mut stream {
                    let mut writer = Writer::new(stream, Arc::clone(&memory));
                    let send = writer.error(
                        &error,
                        PgType::Json,
                        matches!(error.typed_kind(), Kind::NotFound(NotFoundKind::Database)),
                    );
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        self.cancellation.run_until_cancelled(send),
                    )
                    .await;
                }
                return Err(error);
            }
            Some(Ok(Ok(Some(session)))) => session,
        };
        let stream = stream.take().ok_or_else(|| protocol("Connection transport is absent after authentication"))?;
        let registration = self.registry.register(self.process);
        if let Some(observer) = self.node.execution_observer() {
            observer.connection_event(rtdb_observe::ConnectionEvent::Opened);
        }
        let point_trace = trace()
            .filter(|trace| trace.point_selects_application(settings.parameters.get("application_name").map(String::as_str)));
        let gateway = settings.gateway_listener;
        let monotonic = self.node.monotonic();
        let mut protocol = crate::protocol::ProtocolSession::new(
            session,
            self.node,
            self.config.clone(),
            settings,
            Arc::clone(&registration.slot),
        );
        let (read, write) = tokio::io::split(rtdb_cell::database_handle::delivery::protect_socket(stream));
        let mut reader = Reader::new(read, Arc::clone(&memory));
        let mut writer = Writer::new(tokio::io::BufWriter::with_capacity(64 * 1024, write), memory)
            .through_gateway(gateway);
        let reader_stop = self.cancellation.child_token();
        let (sender, mut receiver) = mpsc::channel(64);
        let reader_token = reader_stop.clone();
        let slot = Arc::clone(&registration.slot);
        let limit = self.config.maximum_message_bytes;
        let reader_task = tokio::spawn(async move {
            let result = reader_token
                .run_until_cancelled(async {
                    loop {
                        let Some(frame) = reader.read(limit).await? else { return Ok(()); };
                        let terminate = frame.tag == b'X';
                        if terminate { slot.peer_closed(); }
                        let arrived = point_trace
                            .filter(|_| matches!(frame.tag, b'B' | b'E' | b'S' | b'Q'))
                            .map(|trace| trace.point_now_ns());
                        if sender.send((frame, arrived)).await.is_err() || terminate { return Ok(()); }
                    }
                })
                .await
                .unwrap_or(Ok(()));
            slot.peer_closed();
            result
        });
        let outcome = loop {
            if self.draining.is_cancelled() && !protocol.extended() { break Ok(()); }
            let expire = protocol.portal_deadline();
            let (frame, arrived) = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => break Ok(()),
                _ = async {
                    match expire {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    protocol.expire_portals(monotonic.now().into_tokio());
                    continue;
                },
                _ = self.draining.cancelled(), if !protocol.extended() => break Ok(()),
                frame = receiver.recv() => match frame { Some(frame) => frame, None => break Ok(()) },
            };
            if frame.tag == b'X' { break Ok(()); }
            let tag = char::from(frame.tag);
            let started = arrived.zip(point_trace).map(|(_, trace)| {
                writer.timing = Some(FlushTiming::default());
                trace.point_now_ns()
            });
            let work = protocol.handle(frame, &mut writer);
            let result = tokio::select! { biased; _ = self.cancellation.cancelled() => None, result = work => Some(result) };
            if let (Some(trace), Some(arrived_ns), Some(started_ns), Some(timing)) =
                (point_trace, arrived, started, writer.timing.take())
            {
                trace.point_pgwire(PgwirePoint {
                    port: self.address.port(),
                    tag,
                    arrived_ns,
                    started_ns,
                    ended_ns: trace.point_now_ns(),
                    flush_started_ns: timing.started_ns,
                    flush_ended_ns: timing.ended_ns,
                });
            }
            match result {
                None => break Ok(()),
                Some(Err(error)) => break Err(error),
                Some(Ok(())) => (),
            }
        };
        reader_stop.cancel();
        protocol.close();
        drop(writer);
        drop(receiver);
        let reader_result = reader_task
            .await
            .map_err(|error| Anomaly::fault("xtdb.pgwire/reader-task", error.to_string()))?;
        drop(registration);
        outcome.and(reader_result)
    }
}

#[allow(clippy::too_many_arguments)]
async fn startup<N: NativeSessionHost>(
    process: i32,
    transport: &mut Option<Stream>,
    address: SocketAddr,
    mut encrypted: bool,
    mut proof: ConnectionProof,
    node: &N,
    auth: &Arc<Authenticator>,
    config: &ServerConfig,
    registry: &CancellationRegistry,
    cancellation: &CancellationToken,
) -> Result<Option<(NativeSession<N::Backend>, Startup)>> {
    loop {
        let stream = transport.as_mut().ok_or_else(|| protocol("Missing PostgreSQL transport"))?;
        let frame = Reader::new(&mut **stream, Arc::clone(node.memory())).startup(0).await?;
        let mut input = Input::new(&frame.body);
        let version = input.integer()?;
        match version {
            80877103 => {
                input.end()?;
                let enabled = !encrypted && config.transport.is_tls();
                Writer::new(&mut **stream, Arc::clone(node.memory()))
                    .raw(if enabled { b"S" } else { b"N" })
                    .await?;
                if enabled {
                    let stream = transport.take().ok_or_else(|| protocol("Missing TLS transport"))?;
                    let tls_config = config
                        .transport
                        .tls()
                        .ok_or_else(|| protocol("Missing TLS configuration"))?;
                    let tls = tokio_rustls::TlsAcceptor::from(Arc::clone(tls_config))
                        .accept(stream)
                        .await
                        .map_err(network)?;
                    proof = match tls.get_ref().1.peer_certificates().and_then(|chain| chain.first()) {
                        Some(cert) => ConnectionProof::from_x509_der(cert.as_ref())?,
                        None => ConnectionProof::Anonymous,
                    };
                    *transport = Some(Box::new(tls));
                    encrypted = true;
                }
            }
            80877104 => return Err(protocol("GSSAPI is not supported")),
            80877102 => {
                let process = input.integer()?;
                let _secret = input.integer()?;
                input.end()?;
                registry.cancel(process);
                return Ok(None);
            }
            196608 => {
                if config.transport.is_tls() && !encrypted {
                    return Err(protocol("This PostgreSQL listener requires TLS"));
                }
                let raw = input.startup()?;
                input.end()?;
                let parsed = PgStartup::parse(&raw)?;
                let database = parsed.database.as_str();
                node.reopen_settled(database).await;
                let database_id = node.database_id(database).map_err(|_| {
                    Anomaly::from_code(
                        Code::new("rtdb.pgwire/invalid-catalog", Kind::NotFound(NotFoundKind::Database)),
                        format!("database '{database}' does not exist"),
                    )
                })?;
                if let Some(required) = &parsed.require_installation {
                    let actual = uuid::Uuid::from_bytes(database_id).to_string();
                    if required != &actual {
                        return Err(installation_changed());
                    }
                }
                let user = parsed.user.as_deref();
                let remote = address.ip().to_string();
                let matched_method = auth.method_for(user, Some(&remote));
                if !encrypted && let Some(method) = matched_method {
                    // Enforce N-4: no reusable secret method may run over a plaintext connection.
                    PlainMethod::try_from(method)?;
                }
                let mut device_auth_completed = false;
                let (outcome, proved_principal) = match matched_method {
                    None => (MethodOutcome::NoRule, None),
                    Some(Method::Trust) => (auth.trust_outcome(user, Some(&remote))?, None),
                    Some(Method::Password) => {
                        Writer::new(&mut **stream, Arc::clone(node.memory())).auth(3).await?;
                        let password = Reader::new(&mut **stream, Arc::clone(node.memory()))
                            .read(STARTUP_LIMIT)
                            .await?
                            .ok_or_else(|| protocol("Connection closed during authentication"))?;
                        if password.tag != b'p' {
                            return Err(Anomaly::from_code(
                                Code::new("rtdb.pgwire/invalid-auth-spec", Kind::Forbidden(ForbiddenKind::NoMatchingRule)),
                                format!("password authentication failed for user: {}", user.unwrap_or_default()),
                            ));
                        }
                        let mut input = Input::new(&password.body);
                        let secret = input.string()?;
                        input.end()?;
                        let principal = auth.verify_password(user.unwrap_or_default(), secret).await?;
                        let outcome = principal
                            .proved_account()
                            .map_or(MethodOutcome::NoRule, MethodOutcome::Proved);
                        (outcome, Some(principal))
                    }
                    Some(Method::ClientCredentials) => {
                        Writer::new(&mut **stream, Arc::clone(node.memory())).auth(3).await?;
                        let password = Reader::new(&mut **stream, Arc::clone(node.memory()))
                            .read(STARTUP_LIMIT)
                            .await?
                            .ok_or_else(|| protocol("Connection closed during authentication"))?;
                        if password.tag != b'p' {
                            return Err(Anomaly::from_code(
                                Code::new("rtdb.pgwire/invalid-auth-spec", Kind::Forbidden(ForbiddenKind::NoMatchingRule)),
                                format!("password authentication failed for user: {}", user.unwrap_or_default()),
                            ));
                        }
                        let mut input = Input::new(&password.body);
                        let secret = input.string()?;
                        input.end()?;
                        let (id, secret) = client_credentials(secret)?;
                        let principal = auth.verify_client_credentials(id, secret).await?;
                        let outcome = principal
                            .proved_account()
                            .map_or(MethodOutcome::NoRule, MethodOutcome::Proved);
                        (outcome, Some(principal))
                    }
                    Some(Method::DeviceAuth) => {
                        let device = auth.start_device_auth(user.unwrap_or_default()).await?;
                        let mut writer = Writer::new(&mut **stream, Arc::clone(node.memory()));
                        writer.auth(0).await?;
                        writer
                            .notice(&format!("\nHello! Please head over here to authenticate:\n\n{}\n", device.url()))
                            .await?;
                        let principal = device.await_principal(cancellation).await?;
                        device_auth_completed = true;
                        let outcome = principal
                            .proved_account()
                            .map_or(MethodOutcome::NoRule, MethodOutcome::Proved);
                        (outcome, Some(principal))
                    }
                };
                let principal = match (parsed.capability_chain.as_deref(), proved_principal) {
                    (None, Some(principal)) => principal,
                    (chain, _) => auth.admit_login(outcome, chain, proof, None, node.wall_now()).await?,
                };
                let identity: Arc<dyn SessionIdentity> = principal;
                let mut session = node.open_session(database, identity)?;
                let mut startup_params = parsed.opaque_gucs;
                if let Some(app_name) = parsed.application_name {
                    startup_params.insert("application_name".into(), app_name);
                }
                let size = config
                    .parameters
                    .iter()
                    .chain(startup_params.iter())
                    .try_fold(8192usize, |size, (key, value)| {
                        size.checked_add(key.len().checked_mul(4)?)
                            .and_then(|size| size.checked_add(value.len()))
                            .and_then(|size| size.checked_add(256))
                    })
                    .ok_or_else(|| protocol("Startup parameters exceed memory range"))?;
                let reservation = node.memory().reserve(size)?;
                let mut parameters: BTreeMap<_, _> = config
                    .parameters
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
                    .collect();
                for (key, value) in startup_params {
                    parameters.insert(key, value);
                }
                if let Some(user) = session.state().user() {
                    parameters.insert("user".into(), user.into());
                }
                let mut writer = Writer::new(&mut **stream, Arc::clone(node.memory()));
                if !device_auth_completed {
                    writer.auth(0).await?;
                }
                apply_startup(&mut session, &parameters, &mut writer).await?;
                writer.backend_key(process).await?;
                writer.ready(b'I').await?;
                return Ok(Some((
                    session,
                    Startup {
                        parameters,
                        gateway_listener: config.gateway_listener,
                        database_id,
                        _reservation: reservation,
                    },
                )));
            }
            _ => return Err(protocol("Unknown protocol version")),
        }
    }
}

fn installation_changed() -> Anomaly {
    Anomaly::from_code(
        Code::new("rtdb.pgwire/installation", Kind::NotFound(NotFoundKind::Database)),
        "The node does not hold the requested installation",
    )
}

pub(crate) async fn apply_startup<W: AsyncWrite + Unpin, B: NativeSessionBackend>(
    session: &mut NativeSession<B>,
    parameters: &BTreeMap<String, String>,
    writer: &mut Writer<W>,
) -> Result<()> {
    let preserve_application_name = session.state().parameter("application_name").is_some();
    if !preserve_application_name && !parameters.contains_key("application_name") {
        session.state_mut().set_parameter("application_name", Some("XTDB PGWire".into()))?;
        writer.parameter("application_name", "XTDB PGWire").await?;
    }
    for (key, value) in parameters {
        match key.as_str() {
            "timezone" => {
                session.state_mut().set_timezone(value)?;
                writer.parameter("TimeZone", session.state().effective_timezone()).await?;
                continue;
            }
            "application_name" => {
                if !preserve_application_name {
                    session.state_mut().set_parameter(key, Some(value.clone()))?;
                }
                let current = session.state().parameter("application_name").unwrap_or(value);
                writer.parameter("application_name", current).await?;
                continue;
            }
            _ => session.state_mut().set_parameter(key, Some(value.clone()))?,
        }
        writer
            .parameter(
                display_parameter(key),
                if key == "standard_conforming_strings" { "on" } else { value },
            )
            .await?;
    }
    Ok(())
}

pub(crate) fn display_parameter(key: &str) -> &str {
    match key {
        "timezone" => "TimeZone",
        "datestyle" => "DateStyle",
        "intervalstyle" => "IntervalStyle",
        key => key,
    }
}

fn client_credentials(value: &str) -> Result<(&str, &str)> {
    if value.trim().is_empty() {
        return Err(Anomaly::incorrect("xtdb.authn/malformed-client-credentials", "Client credentials were empty"));
    }
    let (id, secret) = value
        .split_once(':')
        .filter(|(_, secret)| !secret.is_empty() && !secret.contains(':'))
        .ok_or_else(|| {
            Anomaly::incorrect(
                "xtdb.authn/malformed-client-credentials",
                "Client credentials must be provided in the format 'client-id:client-secret'",
            )
        })?;
    Ok((id, secret))
}
