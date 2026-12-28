use std::collections::BTreeMap;
use std::sync::Arc;
use rtdb_auth::{
    AuthChallenge, Authenticator, ConnectionAuth, ListenerAuth, MethodOutcome,
    admission::{ActorShare, ActorShares, LoginPlace},
};
use rtdb_net::NetStream;
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::{session::Session, settings::SessionSettings};
use rtdb_session::host::SessionHost;
use rtdb_storage_encoding::pg_type::PgType;
use rtdb_value::error::{Anomaly, Kind, NotFoundKind, Result};
use tokio::io::AsyncWrite;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use crate::{
    ServerConfig,
    error::{Failure, Step, delivery, protocol},
    server::CancellationRegistry,
    startup::PgStartup,
    wire::{Input, Offered, Reader, Unread, Writer, STARTUP_LIMIT, UNREAD, UNREAD_AFTER_REFUSAL},
};

pub(crate) struct Startup {
    pub parameters: BTreeMap<String, String>,
    pub _reservation: Arc<MemoryReservation>,
    /// The session's place among `maximum_connections`, held until the session closes.
    _place: OwnedSemaphorePermit,
    /// The principal's fair-share place among `maximum_connections`, held until the session closes.
    _share: ActorShare,
}

pub(crate) struct ConnectionDriver {
    process: i32,
    stream: NetStream,
    host: SessionHost,
    auth: Arc<Authenticator>,
    config: Arc<ServerConfig>,
    sessions: Arc<Semaphore>,
    shares: Arc<ActorShares>,
    login_place: LoginPlace,
    registry: Arc<CancellationRegistry>,
    cancellation: CancellationToken,
    draining: CancellationToken,
}

impl ConnectionDriver {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        process: i32,
        stream: NetStream,
        host: SessionHost,
        auth: Arc<Authenticator>,
        config: Arc<ServerConfig>,
        sessions: Arc<Semaphore>,
        shares: Arc<ActorShares>,
        login_place: LoginPlace,
        registry: Arc<CancellationRegistry>,
        cancellation: CancellationToken,
        draining: CancellationToken,
    ) -> Self {
        Self {
            process,
            stream,
            host,
            auth,
            config,
            sessions,
            shares,
            login_place,
            registry,
            cancellation,
            draining,
        }
    }

    pub async fn run(self) -> Result<()> {
        let memory = Arc::clone(self.host.memory());
        let _region = memory.reserve(32 * 1024)?;
        let mut stream = Some(self.stream);
        let startup = self
            .cancellation
            .run_until_cancelled(rtdb_net::timeout(
                self.host.monotonic().as_ref(),
                self.config.authentication_timeout,
                Box::pin(startup(
                    self.process,
                    &mut stream,
                    &self.host,
                    &self.auth,
                    &self.config,
                    &self.sessions,
                    &self.shares,
                    self.login_place,
                    &self.registry,
                    #[cfg(feature = "oidc")]
                    &self.cancellation,
                )),
            ))
            .await;
        let (session, settings, secret) = match startup {
            None | Some(None) | Some(Some(Ok(None))) => return Ok(()),
            Some(Some(Err(error))) => {
                if let Some(stream) = &mut stream {
                    let mut writer = Writer::new(stream, Arc::clone(&memory));
                    let send = writer.error(
                        &error,
                        PgType::Json,
                        matches!(error.kind, Kind::NotFound(NotFoundKind::Database)),
                    );
                    let _ = rtdb_net::timeout(
                        self.host.monotonic().as_ref(),
                        LAST_WORD,
                        self.cancellation.run_until_cancelled(send),
                    )
                    .await;
                }
                return Err(error);
            }
            Some(Some(Ok(Some(session)))) => session,
        };
        let stream = stream.take().ok_or_else(|| protocol("Connection transport is absent after authentication"))?;
        let registration = self.registry.register(self.process, secret);
        if let Some(observer) = self.host.execution_observer() {
            observer.connection_event(rtdb_observe::ConnectionEvent::Opened);
        }
        let monotonic = self.host.monotonic();
        let mut protocol = crate::protocol::ProtocolSession::new(
            session,
            self.host,
            self.config.clone(),
            settings,
            Arc::clone(&registration.slot),
        );
        let (read, write) = tokio::io::split(stream);
        let mut reader = Reader::new(read, Arc::clone(&memory));
        let unread = Unread::new(Arc::clone(&monotonic));
        let write = Offered::new(write, Arc::clone(&unread));
        let mut writer = Writer::new(tokio::io::BufWriter::with_capacity(64 * 1024, write), memory);
        let reader_stop = self.cancellation.child_token();
        let (sender, mut receiver) = mpsc::channel(64);
        let reader_token = reader_stop.clone();
        let slot = Arc::clone(&registration.slot);
        let limit = self.config.maximum_message_bytes;
        let reader_task = rtdb_effects::task::spawn(async move {
            let result = reader_token
                .run_until_cancelled(async {
                    loop {
                        let Some(frame) = reader.read(limit).await? else { return Ok(()); };
                        let terminate = frame.tag == b'X';
                        if terminate { slot.peer_closed(); }
                        if sender.send(frame).await.is_err() || terminate { return Ok(()); }
                    }
                })
                .await
                .unwrap_or(Ok(()));
            slot.peer_closed();
            result
        });
        let outcome = loop {
            if self.draining.is_cancelled() && !protocol.extended() { break Err(server_stopping()); }
            let held_until = protocol.held_until();
            let frame = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => break Ok(()),
                _ = async {
                    match held_until {
                        Some(deadline) => monotonic.sleep_until(bijection_effects::Tick::from_std(deadline.into_std())).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    let release = protocol.release_held(tokio::time::Instant::from_std(monotonic.now().into_std()));
                    if self.cancellation.run_until_cancelled(release).await.is_none() { break Ok(()); }
                    continue;
                },
                _ = self.draining.cancelled(), if !protocol.extended() => break Err(server_stopping()),
                frame = receiver.recv() => match frame { Some(frame) => frame, None => break Ok(()) },
            };
            if frame.tag == b'X' { break Ok(()); }
            let (watch, reads) = protocol.held_meanwhile();
            let mut work = std::pin::pin!(protocol.handle(frame, &mut writer));
            let result = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => None,
                result = &mut work => Some(result),
                () = unread.outlasts(UNREAD) => Some(Err(unread_answer())),
                () = watch.refused(&reads) => {
                    watch.stop();
                    tokio::select! {
                        biased;
                        _ = self.cancellation.cancelled() => None,
                        result = &mut work => Some(result),
                        () = unread.outlasts(UNREAD_AFTER_REFUSAL) => Some(Err(unread_answer())),
                    }
                }
            };
            match result {
                None => break Ok(()),
                Some(Err(failure)) => break Err(failure.into_anomaly()),
                Some(Ok(())) => (),
            }
        };
        reader_stop.cancel();
        protocol.close();
        // The connection waits for its next message here, so no answer is cut in two. A client that reads learns that what it
        // sent last did not run.
        let outcome = match outcome {
            Err(stop) if stop.code.is(&crate::errors::SERVER_STOPPING) => {
                let _ = rtdb_net::timeout(monotonic.as_ref(), LAST_WORD, self.cancellation.run_until_cancelled(writer.error(&stop, PgType::Json, true))).await;
                Ok(())
            }
            outcome => outcome,
        };
        drop(writer);
        drop(receiver);
        let reader_result = reader_task
            .await
            .map_err(|error| Anomaly::from_code(crate::errors::READER_TASK, rtdb_effects::task_stopped(&error)))?;
        drop(registration);
        outcome.and(reader_result)
    }
}

/// How long a connection that ends waits for its client to take the reason.
const LAST_WORD: std::time::Duration = std::time::Duration::from_secs(1);

/// What a client is told as the server stops, with an open transaction or without one.
fn server_stopping() -> Anomaly {
    Anomaly::from_code(crate::errors::SERVER_STOPPING, "The server is stopping. An open transaction is rolled back: connect again and repeat it")
}

/// The end of a connection whose client stopped reading. Part of a message may be out, and it cannot be taken back.
fn unread_answer() -> Failure { delivery("The client stopped reading its answers") }

/// pgwire terminates no TLS: a node's client front has already terminated it, and a local deployment's loopback
/// listener serves plaintext. An SSLRequest is declined, and the client continues on the stream it has.
async fn decline_ssl_request(stream: &mut NetStream, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
    Writer::new(stream, memory.clone()).raw(b"N").await.map_err(Failure::into_anomaly)
}

/// Reads one message the server waits for before the client has proved anything.
async fn arrives<T>(host: &SessionHost, config: &ServerConfig, read: impl Future<Output = Result<T>>) -> Result<T> {
    rtdb_net::timeout(host.monotonic().as_ref(), config.startup_message_timeout, read)
        .await
        .unwrap_or_else(|| Err(protocol("The client's startup message did not arrive in time")))
}

#[allow(clippy::too_many_arguments)]
async fn startup(
    process: i32,
    transport: &mut Option<NetStream>,
    host: &SessionHost,
    auth: &Arc<Authenticator>,
    config: &ServerConfig,
    sessions: &Arc<Semaphore>,
    shares: &Arc<ActorShares>,
    login_place: LoginPlace,
    registry: &CancellationRegistry,
    #[cfg(feature = "oidc")] cancellation: &CancellationToken,
) -> Result<Option<(Session, Startup, i32)>> {
    let mut declined = false;
    loop {
        let stream = transport.as_mut().ok_or_else(|| protocol("Missing PostgreSQL transport"))?;
        let frame = arrives(host, config, Reader::new(&mut *stream, Arc::clone(host.memory())).startup(0)).await?;
        let mut input = Input::new(&frame.body);
        let version = input.integer()?;
        match version {
            80877103 => {
                input.end()?;
                if std::mem::replace(&mut declined, true) { return Err(protocol("SSLRequest was already declined")); }
                decline_ssl_request(stream, host.memory()).await?;
            }
            80877104 => return Err(protocol("GSSAPI is not supported")),
            80877102 => {
                let process = input.integer()?;
                let secret = input.integer()?;
                input.end()?;
                registry.cancel(process, secret);
                return Ok(None);
            }
            196608 => {
                let encrypted = stream.is_tls();
                let proof = stream.connection_proof()?;
                let raw = input.startup()?;
                input.end()?;
                let parsed = PgStartup::parse(&raw)?;
                let database = parsed.database.as_str();
                let user = parsed.user.as_deref();
                let remote = stream.peer_addr().as_tcp().map(|address| address.ip().to_string());
                let listener = ListenerAuth::from_tls(encrypted);
                let (principal, device_auth_completed) = match auth.resolve_connection_auth(listener, proof, user, remote.as_deref())? {
                    ConnectionAuth::Certificate(principal) | ConnectionAuth::Trusted(principal) => (principal, false),
                    ConnectionAuth::Challenge(challenge @ (AuthChallenge::Password | AuthChallenge::ClientCredentials)) => {
                        Writer::new(&mut *stream, Arc::clone(host.memory())).auth(3).await.map_err(Failure::into_anomaly)?;
                        let password = arrives(host, config, Reader::new(&mut *stream, Arc::clone(host.memory())).read(STARTUP_LIMIT))
                            .await?
                            .ok_or_else(|| protocol("Connection closed during authentication"))?;
                        if password.tag != b'p' {
                            return Err(Anomaly::from_code(
                                crate::errors::INVALID_AUTH_SPEC,
                                format!("password authentication failed for user: {}", user.unwrap_or_default()),
                            ));
                        }
                        let mut input = Input::new(&password.body);
                        let secret = input.string()?;
                        input.end()?;
                        let outcome = if challenge == AuthChallenge::ClientCredentials {
                            let (id, secret) = client_credentials(secret)?;
                            listener.client_credentials(auth, id, secret, remote.as_deref()).await?
                        } else {
                            auth.password_login(user.unwrap_or_default(), secret, remote.as_deref()).await?
                        };
                        (auth.admit_configured(outcome)?, false)
                    }
                    #[cfg(not(feature = "oidc"))]
                    ConnectionAuth::Challenge(AuthChallenge::DeviceAuth) => return Err(Anomaly::from_code(
                        rtdb_auth::errors::DEVICE_AUTH_UNSUPPORTED, "Device authorization requires OIDC",
                    )),
                    #[cfg(feature = "oidc")]
                    ConnectionAuth::Challenge(AuthChallenge::DeviceAuth) => {
                        let device = auth.start_device_auth(user.unwrap_or_default(), remote.as_deref()).await?;
                        let mut writer = Writer::new(&mut *stream, Arc::clone(host.memory()));
                        writer.auth(0).await.map_err(Failure::into_anomaly)?;
                        writer
                            .notice(&format!("\nHello! Please head over here to authenticate:\n\n{}\n", device.url()))
                            .await
                            .map_err(Failure::into_anomaly)?;
                        let outcome = device.await_login(cancellation).await?;
                        (auth.admit_configured(outcome)?, true)
                    }
                    ConnectionAuth::NoRule => (auth.admit_configured(MethodOutcome::NoRule)?, false),
                };
                let share = shares
                    .take(principal.receipt_owner().into_bytes())
                    .ok_or_else(crate::server::over_capacity)?;
                let place = rtdb_net::timeout(host.monotonic().as_ref(), config.session_wait, Arc::clone(sessions).acquire_owned())
                    .await
                    .and_then(|place| place.ok())
                    .ok_or_else(crate::server::over_capacity)?;
                drop(login_place);
                let mut session = host.node().session(database, principal)?;
                let database_id = session.database_id()?;
                if let Some(required) = &parsed.require_installation {
                    if required != &uuid::Uuid::from_bytes(database_id).to_string() {
                        return Err(installation_changed());
                    }
                }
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
                let reservation = host.memory().reserve(size)?;
                let mut parameters: BTreeMap<_, _> = config
                    .parameters
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
                    .collect();
                for (key, value) in startup_params {
                    if SessionSettings::is_fact(&key) {
                        return Err(protocol(format!("The client cannot set \"{key}\"")));
                    }
                    parameters.insert(key, value);
                }
                if let Some(user) = session.state().user() {
                    parameters.insert("user".into(), user.into());
                }
                let announced = configure_startup(&mut session, &parameters)?;
                let mut writer = Writer::new(&mut *stream, Arc::clone(host.memory()));
                if !device_auth_completed {
                    writer.auth(0).await.map_err(Failure::into_anomaly)?;
                }
                for (name, value) in &announced {
                    writer.parameter(name, value).await.map_err(Failure::into_anomaly)?;
                }
                session.state_mut().finish_opening();
                let mut secret = [0; 4];
                host.entropy().fill_bytes(&mut secret).map_err(|_| rtdb_value::errors::entropy_failed())?;
                let secret = i32::from_be_bytes(secret);
                writer.backend_key(process, secret).await.map_err(Failure::into_anomaly)?;
                writer.ready(b'I').await.map_err(Failure::into_anomaly)?;
                return Ok(Some((
                    session,
                    Startup {
                        parameters,
                        _reservation: reservation,
                        _place: place,
                        _share: share,
                    },
                    secret,
                )));
            }
            _ => return Err(protocol("Unknown protocol version")),
        }
    }
}

fn installation_changed() -> Anomaly {
    Anomaly::from_code(
        crate::errors::INSTALLATION,
        "The node does not hold the requested installation",
    )
}

fn configure_startup(
    session: &mut Session,
    parameters: &BTreeMap<String, String>,
) -> Result<Vec<(String, String)>> {
    let mut announced = Vec::with_capacity(parameters.len() + 1);
    let preserve_application_name = session.state().settings().application_name().is_some();
    if !preserve_application_name && !parameters.contains_key("application_name") {
        session.state_mut().set_application_name("RTDB PGWire")?;
        announced.push(("application_name".into(), "RTDB PGWire".into()));
    }
    for (key, value) in parameters {
        match key.as_str() {
            "timezone" => {
                session.state_mut().set_timezone(value)?;
                announced.push(("TimeZone".into(), session.state().effective_timezone().to_owned()));
                continue;
            }
            "application_name" => {
                if !preserve_application_name {
                    session.state_mut().set_application_name(value.clone())?;
                }
                let current = session.state().settings().application_name().unwrap_or(value);
                announced.push(("application_name".into(), current.to_owned()));
                continue;
            }
            name if SessionSettings::is_fact(name) => session.state_mut().set_fact(name, value)?,
            _ => session.state_mut().set_parameter(key, Some(value.clone()))?,
        }
        let told = session.state().settings().told(key, value.clone());
        announced.push((display_parameter(key).to_owned(), wire_value(key, &told).to_owned()));
    }
    Ok(announced)
}

pub(crate) async fn apply_startup<W: AsyncWrite + Unpin>(
    session: &mut Session,
    parameters: &BTreeMap<String, String>,
    writer: &mut Writer<W>,
) -> Step<()> {
    for (name, value) in configure_startup(session, parameters)? {
        writer.parameter(&name, &value).await?;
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

/// The value of a setting as a client is told it. Strings always conform, whatever a client set.
pub(crate) fn wire_value<'a>(key: &str, value: &'a str) -> &'a str {
    if key == "standard_conforming_strings" { "on" } else { value }
}

fn client_credentials(value: &str) -> Result<(&str, &str)> {
    if value.trim().is_empty() {
        return Err(Anomaly::from_code(crate::errors::MALFORMED_CLIENT_CREDENTIALS, "Client credentials were empty"));
    }
    let (id, secret) = value
        .split_once(':')
        .filter(|(_, secret)| !secret.is_empty() && !secret.contains(':'))
        .ok_or_else(|| {
            Anomaly::from_code(crate::errors::MALFORMED_CLIENT_CREDENTIALS, "Client credentials must be provided in the format 'client-id:client-secret'")
        })?;
    Ok((id, secret))
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn an_ssl_request_is_declined_and_the_stream_stays_as_it_arrived() {
        let net = MemoryNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr();
        let serving = tokio::spawn(async move {
            let memory = MemoryBudget::new(1 << 20);
            let mut stream = listener.accept().await.unwrap();
            let frame = Reader::new(&mut stream, memory.clone()).startup(0).await.unwrap();
            assert_eq!(frame.body.as_slice(), &80877103_i32.to_be_bytes());
            decline_ssl_request(&mut stream, &memory).await.unwrap();
            assert!(!stream.is_tls());
        });
        let mut client = net.dial(&addr, std::time::Duration::from_secs(5)).await.unwrap();
        client.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), b'N');
        serving.await.unwrap();
    }
}
