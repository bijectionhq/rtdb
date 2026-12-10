use std::collections::BTreeMap;
use std::sync::Arc;
use rtdb_auth::{Authenticator, Method, MethodOutcome, PlainMethod, TrustRootLookup};
use rtdb_net::{Acceptance, NetStream};
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::session::Session;
use rtdb_session::host::SessionHost;
use rtdb_pg_codec::PgType;
use rtdb_value::error::{Anomaly, Code, Kind, NotFoundKind, Result};
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use crate::{
    ServerConfig,
    error::{Failure, Step, protocol},
    server::CancellationRegistry,
    startup::PgStartup,
    wire::{Input, Reader, Writer, STARTUP_LIMIT},
};

pub(crate) struct Startup {
    pub parameters: BTreeMap<String, String>,
    pub gateway_listener: bool,
    pub database_id: [u8; 16],
    pub _reservation: Arc<MemoryReservation>,
}

pub(crate) struct ConnectionDriver {
    process: i32,
    stream: NetStream,
    handoff: rtdb_database::delivery::DeliveryHandoff,
    host: SessionHost,
    auth: Arc<Authenticator>,
    roots: Option<Arc<dyn TrustRootLookup>>,
    config: Arc<ServerConfig>,
    registry: Arc<CancellationRegistry>,
    cancellation: CancellationToken,
    draining: CancellationToken,
}

impl ConnectionDriver {
    pub fn new(
        process: i32,
        stream: NetStream,
        host: SessionHost,
        auth: Arc<Authenticator>,
        roots: Option<Arc<dyn TrustRootLookup>>,
        config: Arc<ServerConfig>,
        registry: Arc<CancellationRegistry>,
        cancellation: CancellationToken,
        draining: CancellationToken,
    ) -> Self {
        let handoff = rtdb_database::delivery::DeliveryHandoff::new();
        Self {
            process,
            stream,
            handoff,
            host,
            auth,
            roots,
            config,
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
                    self.roots.as_deref(),
                    &self.config,
                    &self.registry,
                    &self.cancellation,
                )),
            ))
            .await;
        let (session, settings) = match startup {
            None | Some(None) | Some(Some(Ok(None))) => return Ok(()),
            Some(Some(Err(error))) => {
                if let Some(stream) = &mut stream {
                    let mut writer = Writer::new(stream, Arc::clone(&memory));
                    let send = writer.error(
                        &error,
                        PgType::Json,
                        matches!(error.kind, Kind::NotFound(NotFoundKind::Database)),
                    );
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        self.cancellation.run_until_cancelled(send),
                    )
                    .await;
                }
                return Err(error);
            }
            Some(Some(Ok(Some(session)))) => session,
        };
        let stream = stream.take().ok_or_else(|| protocol("Connection transport is absent after authentication"))?;
        let registration = self.registry.register(self.process);
        if let Some(observer) = self.host.execution_observer() {
            observer.connection_event(rtdb_observe::ConnectionEvent::Opened);
        }
        let gateway = settings.gateway_listener;
        let monotonic = self.host.monotonic();
        let mut protocol = crate::protocol::ProtocolSession::new(
            session,
            self.host,
            self.config.clone(),
            settings,
            Arc::clone(&registration.slot),
        );
        let (read, write) = tokio::io::split(
            rtdb_database::delivery::protect_socket(stream, self.handoff.clone()),
        );
        let mut reader = Reader::new(read, Arc::clone(&memory));
        let mut writer = Writer::new(tokio::io::BufWriter::with_capacity(64 * 1024, write), memory)
            .through_gateway(gateway)
            .with_handoff(self.handoff);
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
                        if sender.send(frame).await.is_err() || terminate { return Ok(()); }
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
            let frame = tokio::select! {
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
            let work = protocol.handle(frame, &mut writer);
            let result = tokio::select! { biased; _ = self.cancellation.cancelled() => None, result = work => Some(result) };
            match result {
                None => break Ok(()),
                Some(Err(failure)) => break Err(failure.into_anomaly()),
                Some(Ok(())) => (),
            }
        };
        reader_stop.cancel();
        protocol.close();
        drop(writer);
        drop(receiver);
        let reader_result = reader_task
            .await
            .map_err(|error| Anomaly::from_code(crate::errors::READER_TASK, error.to_string()))?;
        drop(registration);
        outcome.and(reader_result)
    }
}

fn require_tls(transport: &crate::ListenerTransport, encrypted: bool) -> Result<()> {
    if transport.is_tls() && !encrypted {
        return Err(protocol("This PostgreSQL listener requires TLS"));
    }
    Ok(())
}

async fn ssl_request(
    transport: &mut Option<NetStream>,
    config: &ServerConfig,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    let stream = transport.as_mut().ok_or_else(|| protocol("Missing PostgreSQL transport"))?;
    let tls = config.transport.tls().filter(|_| !stream.is_tls());
    Writer::new(stream, memory.clone())
        .raw(if tls.is_some() { b"S" } else { b"N" })
        .await.map_err(Failure::into_anomaly)?;
    if let Some(tls) = tls {
        let stream = transport.take().expect("SSLRequest has an open transport");
        let secure = stream.secure_server(&Acceptance::Tls(tls.clone()), config.authentication_timeout).await?;
        *transport = Some(secure);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn startup(
    process: i32,
    transport: &mut Option<NetStream>,
    host: &SessionHost,
    auth: &Arc<Authenticator>,
    roots: Option<&dyn TrustRootLookup>,
    config: &ServerConfig,
    registry: &CancellationRegistry,
    cancellation: &CancellationToken,
) -> Result<Option<(Session, Startup)>> {
    loop {
        let stream = transport.as_mut().ok_or_else(|| protocol("Missing PostgreSQL transport"))?;
        let frame = Reader::new(&mut *stream, Arc::clone(host.memory())).startup(0).await?;
        let mut input = Input::new(&frame.body);
        let version = input.integer()?;
        match version {
            80877103 => {
                input.end()?;
                ssl_request(transport, config, host.memory()).await?;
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
                let encrypted = stream.is_tls();
                require_tls(&config.transport, encrypted)?;
                let proof = stream.connection_proof()?;
                let raw = input.startup()?;
                input.end()?;
                let parsed = PgStartup::parse(&raw)?;
                let database = parsed.database.as_str();
                host.node().reopen_settled(database).await;
                let database_id = host.node().database_id(database).map_err(|_| {
                    Anomaly::from_code(
                        crate::errors::INVALID_CATALOG,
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
                let remote = stream.peer_addr().as_tcp().map(|address| address.ip().to_string());
                let matched_method = auth.method_for(user, remote.as_deref());
                if !encrypted && let Some(method) = matched_method {
                    // Enforce N-4: no reusable secret method may run over a plaintext connection.
                    PlainMethod::try_from(method)?;
                }
                let mut device_auth_completed = false;
                let (outcome, proved_principal) = match matched_method {
                    None => (MethodOutcome::NoRule, None),
                    Some(Method::Trust) => (auth.trust_outcome(user, remote.as_deref())?, None),
                    Some(Method::Password) => {
                        Writer::new(&mut *stream, Arc::clone(host.memory())).auth(3).await.map_err(Failure::into_anomaly)?;
                        let password = Reader::new(&mut *stream, Arc::clone(host.memory()))
                            .read(STARTUP_LIMIT)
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
                        let principal = auth.verify_password(user.unwrap_or_default(), secret).await?;
                        let outcome = principal
                            .proved_account()
                            .map_or(MethodOutcome::NoRule, MethodOutcome::Proved);
                        (outcome, Some(principal))
                    }
                    Some(Method::ClientCredentials) => {
                        Writer::new(&mut *stream, Arc::clone(host.memory())).auth(3).await.map_err(Failure::into_anomaly)?;
                        let password = Reader::new(&mut *stream, Arc::clone(host.memory()))
                            .read(STARTUP_LIMIT)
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
                        let (id, secret) = client_credentials(secret)?;
                        let principal = auth.verify_client_credentials(id, secret).await?;
                        let outcome = principal
                            .proved_account()
                            .map_or(MethodOutcome::NoRule, MethodOutcome::Proved);
                        (outcome, Some(principal))
                    }
                    Some(Method::DeviceAuth) => {
                        let device = auth.start_device_auth(user.unwrap_or_default()).await?;
                        let mut writer = Writer::new(&mut *stream, Arc::clone(host.memory()));
                        writer.auth(0).await.map_err(Failure::into_anomaly)?;
                        writer
                            .notice(&format!("\nHello! Please head over here to authenticate:\n\n{}\n", device.url()))
                            .await
                            .map_err(Failure::into_anomaly)?;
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
                    (chain, _) => auth.admit_login(outcome, chain, proof, roots, host.node().now()).await?,
                };
                let mut session = host.node().session(database, principal)?;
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
                    parameters.insert(key, value);
                }
                if let Some(user) = session.state().user() {
                    parameters.insert("user".into(), user.into());
                }
                let mut writer = Writer::new(&mut *stream, Arc::clone(host.memory()));
                if !device_auth_completed {
                    writer.auth(0).await.map_err(Failure::into_anomaly)?;
                }
                apply_startup(&mut session, &parameters, &mut writer).await.map_err(Failure::into_anomaly)?;
                writer.backend_key(process).await.map_err(Failure::into_anomaly)?;
                writer.ready(b'I').await.map_err(Failure::into_anomaly)?;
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
        crate::errors::INSTALLATION,
        "The node does not hold the requested installation",
    )
}

pub(crate) async fn apply_startup<W: AsyncWrite + Unpin>(
    session: &mut Session,
    parameters: &BTreeMap<String, String>,
    writer: &mut Writer<W>,
) -> Step<()> {
    let preserve_application_name = session.state().settings().application_name().is_some();
    if !preserve_application_name && !parameters.contains_key("application_name") {
        session.state_mut().set_application_name("XTDB PGWire")?;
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
                    session.state_mut().set_application_name(value.clone())?;
                }
                let current = session.state().settings().application_name().unwrap_or(value);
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
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_crypto::ConnectionProof;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use rustls::{ClientConfig, RootCertStore, ServerConfig as TlsConfig, pki_types::{PrivatePkcs8KeyDer, ServerName}};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn ssl_request_upgrades_a_memory_stream_and_preserves_the_client_proof() {
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let server_key = KeyPair::generate().unwrap();
        let server_cert = CertificateParams::new(vec!["pg.test".into()]).unwrap().signed_by(&server_key, &issuer).unwrap();
        let client_key = KeyPair::generate().unwrap();
        let client_cert = CertificateParams::default().signed_by(&client_key, &issuer).unwrap();
        let expected = ConnectionProof::from_x509_der(client_cert.der().as_ref()).unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let roots = Arc::new(roots);
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verify_client = rustls::server::WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build().unwrap();
        let server = TlsConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap()
            .with_client_cert_verifier(verify_client)
            .with_single_cert(vec![server_cert.der().clone()], PrivatePkcs8KeyDer::from(server_key.serialize_der()).into()).unwrap();
        let client = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![client_cert.der().clone()], PrivatePkcs8KeyDer::from(client_key.serialize_der()).into()).unwrap();

        let config = ServerConfig { transport: crate::ListenerTransport::Tls(Arc::new(server)), ..Default::default() };
        assert!(require_tls(&config.transport, false).is_err());
        let within = config.authentication_timeout;
        let net = MemoryNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr();
        let serving = tokio::spawn(async move {
            let memory = MemoryBudget::new(1 << 20);
            let mut stream = listener.accept().await.unwrap();
            let frame = Reader::new(&mut stream, memory.clone()).startup(0).await.unwrap();
            assert_eq!(frame.body.as_slice(), &80877103_i32.to_be_bytes());
            let mut stream = Some(stream);
            ssl_request(&mut stream, &config, &memory).await.unwrap();
            let stream = stream.unwrap();
            assert!(require_tls(&config.transport, stream.is_tls()).is_ok());
            assert_eq!(stream.connection_proof().unwrap(), expected);
        });
        let mut client_stream = net.dial(&addr, within).await.unwrap();
        client_stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap();
        assert_eq!(client_stream.read_u8().await.unwrap(), b'S');
        let _stream = client_stream.secure_client(ServerName::try_from("pg.test").unwrap(), Arc::new(client), within).await.unwrap();
        serving.await.unwrap();
    }
}
