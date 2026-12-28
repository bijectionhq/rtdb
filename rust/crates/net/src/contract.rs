//! Behavioural contract suite for [`Network`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use std::{sync::Arc, time::Duration};

const WITHIN: Duration = Duration::from_secs(5);

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{NetAddress, Network};

#[test]
fn short_writes_resume_at_the_first_unwritten_byte() {
    let bytes = b"abcde";
    for len in 0..=bytes.len() {
        let input = &bytes[..len];
        for short in [false, true] {
            let offered = crate::net_step::write_prefix(input, short);
            assert_eq!(offered.len(), if short && len > 1 { len / 2 } else { len });
            let room = crate::net_step::short_part(len, short);
            assert_eq!(room, (short && len > 1).then_some(len / 2));
            assert_eq!(offered, &input[..room.unwrap_or(len)]);
            for written in 0..=offered.len() {
                let retry = crate::net_step::write_prefix(&input[written..], false);
                assert_eq!([&offered[..written], retry].concat(), input);
                let second = crate::net_step::write_prefix(&input[written..], true);
                for more in 0..=second.len() {
                    let tail = &input[written + more..];
                    assert_eq!([&offered[..written], &second[..more], tail].concat(), input);
                }
            }
        }
    }
}

#[tokio::test]
async fn stated_frames_preserve_every_room_and_leave_the_following_frame() {
    use rtdb_storage_encoding::stated::FIRST_ROOM;
    use std::io::ErrorKind;

    let len = 2 * FIRST_ROOM + 1;
    let frame: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let stream = [frame.as_slice(), b"tail"].concat();
    let mut reader = stream.as_slice();
    assert_eq!(crate::read_stated(&mut reader, len as u32, len - 1).await.unwrap_err().kind(), ErrorKind::InvalidData);
    assert_eq!(reader, stream.as_slice());
    assert!(crate::read_stated(&mut reader, 0, 0).await.unwrap().is_empty());
    assert_eq!(crate::read_stated(&mut reader, len as u32, len).await.unwrap(), frame);
    assert_eq!(reader, b"tail");
    assert_eq!(crate::read_stated(&mut reader, 4, len).await.unwrap().as_slice(), b"tail");
    assert!(reader.is_empty());
    let mut truncated = &frame[..len - 1];
    assert_eq!(crate::read_stated(&mut truncated, len as u32, len).await.unwrap_err().kind(), ErrorKind::UnexpectedEof);
}

/// Exercises bind, dial, full-duplex echo, ephemeral bind, and unknown-address refusal
/// over any [`Network`] implementation (memory, TCP, or decorated under an empty fault plan).
async fn exercise(network: Arc<dyn Network>, bind_addr: NetAddress, missing_addr: NetAddress) {
    // Dialing an unbound address fails.
    assert!(network.dial(&missing_addr, WITHIN).await.is_err());

    // Ephemeral / named bind + dial + full-duplex echo + shutdown.
    let mut listener = network.bind(bind_addr).await.expect("bind succeeds");
    let bound = listener.local_addr();

    let server = tokio::spawn(async move {
        let mut accepted = listener.accept().await.expect("accept succeeds");
        assert!(!accepted.is_tls());
        let mut buf = [0u8; 11];
        accepted.read_exact(&mut buf).await.expect("read request");
        assert_eq!(&buf, b"hello-rtdb!");
        accepted.write_all(b"ack-rtdb!").await.expect("write reply");
        accepted.shutdown().await.expect("shutdown server stream");
    });

    let mut client = network
        .dial(&bound, WITHIN)
        .await
        .expect("dial succeeds");
    client.write_all(b"hello-rtdb!").await.expect("write request");
    client.flush().await.expect("flush request");
    let mut reply = [0u8; 9];
    client.read_exact(&mut reply).await.expect("read reply");
    assert_eq!(&reply, b"ack-rtdb!");
    server.await.expect("server task finishes");
}

#[cfg(test)]
mod tests {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rtdb_crypto::ConnectionProof;
    use rtdb_effects::deterministic::{
        DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed, StreamFault,
        StreamRule, TraceOutcome,
    };
    use rustls::{
        ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier,
    };
    use rustls_pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{Acceptance, Hello, MemoryNetwork, faulty::Faulty, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};

    #[tokio::test]
    async fn short_transfers_preserve_bytes_across_repeated_writes_and_reads() {
        use rtdb_buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard, is_compiled};

        let (left, right) = tokio::io::duplex(64);
        let clock = rtdb_effects::system::monotonic();
        let mut writer = crate::NetStream::plain(left, NetAddress::memory("right"), clock.clone());
        let mut reader = crate::NetStream::plain(right, NetAddress::memory("left"), clock);
        let guard = BuggifyGuard::enter(33, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
        const PAYLOAD: &[u8] = b"two frames on a single stream";
        writer.write_all(PAYLOAD).await.unwrap();
        let mut received = [0; PAYLOAD.len()];
        reader.read_exact(&mut received).await.unwrap();
        assert_eq!(received.as_slice(), PAYLOAD);
        writer.write_all(b"firstsecond").await.unwrap();
        assert_eq!(crate::read_stated(&mut reader, 5, 5).await.unwrap().as_slice(), b"first");
        assert_eq!(crate::read_stated(&mut reader, 6, 6).await.unwrap().as_slice(), b"second");
        let report = guard.finish();
        for site in ["net::short_read", "net::short_write"] {
            assert_eq!(report.sites.get(site).is_some_and(|stats| stats.fires > 1), is_compiled());
        }
    }

    fn test_mtls_configs() -> (Arc<ServerConfig>, Arc<ClientConfig>, Vec<rustls_pki_types::CertificateDer<'static>>) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);

        let server_key = KeyPair::generate().unwrap();
        let server_params = CertificateParams::new(vec!["node.rtdb.internal".to_owned()]).unwrap();
        let server_cert = server_params.signed_by(&server_key, &issuer).unwrap();

        let client_key = KeyPair::generate().unwrap();
        let client_params = CertificateParams::new(vec!["client.rtdb.internal".to_owned()]).unwrap();
        let client_cert = client_params.signed_by(&client_key, &issuer).unwrap();
        let chain = vec![client_cert.der().clone(), ca_cert.der().clone()];

        let mut roots = RootCertStore::empty();
        roots.add(ca_cert.der().clone()).unwrap();
        let roots = Arc::new(roots);
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(&provider))
            .build()
            .unwrap();

        let server_cfg = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![server_cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server_key.serialize_der())),
            )
            .unwrap();

        let client_cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(
                chain.clone(),
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(client_key.serialize_der())),
            )
            .unwrap();

        (Arc::new(server_cfg), Arc::new(client_cfg), chain)
    }

    #[test]
    fn a_peer_trust_store_requires_a_nonempty_successful_import() {
        use crate::tls::validation::PeerChainVerifier;
        use rustls::{Error, pki_types::CertificateDer};

        assert!(matches!(PeerChainVerifier::new(&[]), Err(Error::NoCertificatesPresented)));
        let (_, _, chain) = test_mtls_configs();
        let root = chain.last().unwrap().clone();
        let valid = PeerChainVerifier::new(std::slice::from_ref(&root)).unwrap();
        assert_eq!(valid.root_store().roots.len(), 1);
        assert!(PeerChainVerifier::new(&[root, CertificateDer::from(vec![1, 2, 3])]).is_err());
    }

    #[test]
    fn optional_and_required_clients_reach_admission_only_after_their_chain_checks() {
        use crate::tls::validation::PeerChainVerifier;
        use rustls::{CertificateError, Error, pki_types::UnixTime};

        let (_, _, chain) = test_mtls_configs();
        let (leaf, roots) = chain.split_first().unwrap();
        let (_, _, other) = test_mtls_configs();
        let trust = Arc::new(PeerChainVerifier::new(roots).unwrap());
        let now = UnixTime::since_unix_epoch(Duration::from_secs(1_700_000_000));
        for mandatory in [false, true] {
            let expected = leaf.clone();
            let verifier = trust.client_verifier(Arc::new(move |presented| {
                assert_eq!(presented.as_ref(), expected.as_ref());
                Err(Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure))
            }), mandatory);
            assert_eq!(verifier.client_auth_mandatory(), mandatory);
            assert_eq!(
                verifier.verify_client_cert(leaf, &[], now).unwrap_err(),
                Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure),
            );
            assert!(verifier.verify_client_cert(&other[0], &[], now).is_err());
            let allowed = trust.client_verifier(Arc::new(|_| Ok(())), mandatory);
            assert!(allowed.verify_client_cert(leaf, &[], now).is_ok());
        }
    }

    #[test]
    fn memory_budget_expiry_precedes_lookup_and_delivery() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let mem = MemoryNetwork::new(Arc::clone(effects.monotonic()));
            let addr = NetAddress::memory("local:1");
            let mut listener = mem.bind(addr.clone()).await.unwrap();
            assert!(mem.resolve("local", 1, Duration::ZERO).await.is_err());
            assert!(mem.dial(&addr, Duration::ZERO).await.is_err());
            let tick = Duration::from_nanos(1);
            assert_eq!(mem.resolve("local", 1, tick).await.unwrap(), vec![addr.clone()]);
            let mut client = mem.dial(&addr, tick).await.unwrap();
            client.write_all(b"x").await.unwrap();
            assert_eq!(listener.accept().await.unwrap().read_u8().await.unwrap(), b'x');
        });
    }

    #[test]
    fn memory_network_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        det.block_on(async move {
            let mem = MemoryNetwork::new(Arc::clone(effects.monotonic()));
            exercise(
                Arc::new(mem.clone()),
                NetAddress::ephemeral_memory(),
                NetAddress::memory("missing-plain"),
            )
            .await;

            let faulty = Faulty::new(mem, consultation, ProcessIdentity::new("node-1"));
            exercise(
                Arc::new(faulty),
                NetAddress::ephemeral_memory(),
                NetAddress::memory("missing-faulty"),
            )
            .await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn memory_network_runs_real_rustls_mtls_and_extracts_spki_proof() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let (server_cfg, client_cfg, expected_chain) = test_mtls_configs();
        det.block_on(async move {
            let mem = Arc::new(MemoryNetwork::new(Arc::clone(effects.monotonic())));
            let mut listener = mem
                .bind(NetAddress::memory("node-1:7000"))
                .await
                .unwrap();
            let bound = listener.local_addr();
            assert_eq!(mem.resolve("node-1", 7000, WITHIN).await.unwrap(), vec![bound.clone()]);
            assert!(mem.resolve("missing", 7000, WITHIN).await.is_err());

            let server = tokio::spawn(async move {
                let mut stream = listener.accept().await.unwrap()
                    .secure_server(&Acceptance::Tls(server_cfg), WITHIN).await.unwrap();
                assert!(stream.is_tls());
                assert_eq!(stream.peer_chain().unwrap(), expected_chain.as_slice());
                assert_eq!(stream.connection_proof().unwrap(),
                    ConnectionProof::from_x509_der(expected_chain[0].as_ref()).unwrap());
                assert_eq!(stream.server_name(), Some("node.rtdb.internal"));
                let mut buf = [0u8; 4];
                stream.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"ping");
                stream.write_all(b"pong").await.unwrap();
            });

            let mut client = mem
                .dial(&bound, WITHIN).await.unwrap()
                .secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client_cfg, WITHIN)
                .await.unwrap();
            assert!(client.is_tls());
            client.write_all(b"ping").await.unwrap();
            let mut buf = [0u8; 4];
            client.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"pong");
            server.await.unwrap();
        });
    }

    #[test]
    fn a_verified_channel_wakes_a_blocked_read_at_peer_expiry() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let (server_cfg, client_cfg, _) = test_mtls_configs();
        det.block_on(async move {
            let network = MemoryNetwork::new(Arc::clone(effects.monotonic()));
            let mut listener = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let addr = listener.local_addr();
            let server = async {
                let _stream = listener.accept().await.unwrap()
                    .secure_server(&Acceptance::Tls(server_cfg), WITHIN).await.unwrap();
                effects.monotonic().sleep(Duration::from_secs(2)).await;
            };
            let client = async {
                let wall = rtdb_effects::manual::FixedWall::at_micros(0);
                let expiry = bijection_effects::WallTime::from_micros(1_000_000);
                let (mut stream, ()) = network.dial(&addr, WITHIN).await.unwrap()
                    .secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client_cfg, WITHIN).await.unwrap()
                    .admit_peer_lifetime(wall, |_, _| Ok(((), expiry.to_system_time().unwrap()))).unwrap();
                assert_eq!(stream.read_u8().await.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
            };
            tokio::join!(server, client);
        });
    }

    /// The host slept through the certificate's end: its ticks hardly moved and its wall clock was stepped back over the
    /// sleep, so only the count through the suspend ends the channel.
    #[test]
    fn a_suspend_past_peer_expiry_closes_the_channel_with_neither_clock_past_it() {
        use bijection_effects::{Monotonic, Pause, Tick, WallTime};
        use std::sync::atomic::{AtomicU64, Ordering};

        struct Suspended(Arc<dyn Monotonic>, AtomicU64);
        impl Monotonic for Suspended {
            fn now(&self) -> Tick { self.0.now() }
            fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.0.sleep_until(deadline) }
            fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
            fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
            fn through_suspend(&self) -> Option<Duration> {
                self.0.through_suspend().map(|counted| counted + Duration::from_secs(self.1.load(Ordering::SeqCst)))
            }
        }

        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let clock = Arc::new(Suspended(Arc::clone(det.effects().monotonic()), AtomicU64::new(0)));
        let (server_cfg, client_cfg, _) = test_mtls_configs();
        det.block_on(async move {
            let network = MemoryNetwork::new(clock.clone());
            let mut listener = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let address = listener.local_addr();
            let server = async {
                listener.accept().await.unwrap().secure_server(&Acceptance::Tls(server_cfg), WITHIN).await.unwrap()
            };
            let client = async {
                let endpoint = WallTime::from_micros(10_000_000);
                network.dial(&address, WITHIN).await.unwrap()
                    .secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client_cfg, WITHIN).await.unwrap()
                    .admit_peer_lifetime(rtdb_effects::manual::FixedWall::at_micros(0), |_, _| Ok(((), endpoint.to_system_time().unwrap())))
                    .unwrap().0
            };
            let (_server, mut stream) = tokio::join!(server, client);
            clock.1.store(5, Ordering::SeqCst);
            assert!(stream.check_peer_lifetime().is_ok());
            clock.1.store(10, Ordering::SeqCst);
            assert!(clock.now() < stream.peer_deadline().unwrap());
            assert!(stream.check_peer_lifetime().is_err());
            clock.1.store(0, Ordering::SeqCst);
            assert!(stream.check_peer_lifetime().is_err(), "an observed end stays closed");
        });
    }

    #[test]
    fn observing_wall_expiry_permanently_closes_peer_io_before_monotonic_expiry() {
        use std::sync::atomic::{AtomicI64, Ordering};

        let det = DeterministicEffects::new(Seed(6), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let (server_cfg, client_cfg, _) = test_mtls_configs();
        det.block_on(async move {
            let network = MemoryNetwork::new(Arc::clone(effects.monotonic()));
            let mut listener = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let address = listener.local_addr();
            let server = async {
                let mut stream = listener.accept().await.unwrap()
                    .secure_server(&Acceptance::Tls(server_cfg), WITHIN).await.unwrap();
                stream.write_u8(0).await.unwrap();
                stream.flush().await.unwrap();
                assert!(stream.read_u8().await.is_err());
            };
            let client = async {
                let wall_sample = Arc::new(AtomicI64::new(0));
                let wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&wall_sample));
                let endpoint = bijection_effects::WallTime::from_micros(1_000_000);
                let (mut stream, ()) = network.dial(&address, WITHIN).await.unwrap()
                    .secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client_cfg, WITHIN).await.unwrap()
                    .admit_peer_lifetime(wall, |_, _| Ok(((), endpoint.to_system_time().unwrap()))).unwrap();
                // The server received the client's final handshake before the expiry is observed.
                assert_eq!(stream.read_u8().await.unwrap(), 0);
                let expires = stream.peer_deadline().unwrap();
                wall_sample.store(endpoint.as_micros(), Ordering::SeqCst);
                assert_eq!(stream.flush().await.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
                wall_sample.store(1, Ordering::SeqCst);
                assert!(effects.monotonic().now() < expires);
                assert_eq!(stream.write_u8(1).await.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
                assert_eq!(stream.read_u8().await.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
                assert_eq!(stream.shutdown().await.unwrap_err().kind(), std::io::ErrorKind::ConnectionAborted);
            };
            tokio::join!(server, client);
        });
    }

    #[test]
    fn faulty_network_injects_stream_delay_and_sever_and_records_trace() {
        let plan = FaultPlan::empty()
            .with_stream_rule(StreamRule {
                process: Some(ProcessIdentity::new("client-1")),
                domain: "network".into(),
                operation: Some("dial".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: StreamFault::Delay(Duration::from_millis(15)),
            })
            .with_stream_rule(StreamRule {
                process: Some(ProcessIdentity::new("client-1")),
                domain: "network".into(),
                operation: Some("write".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: StreamFault::Sever,
            });
        let det = DeterministicEffects::new(Seed(3), plan).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();

        det.block_on(async move {
            let mem = MemoryNetwork::new(Arc::clone(effects.monotonic()));
            let mut listener = mem.bind(NetAddress::memory("svc")).await.unwrap();
            let effects_clock = effects.monotonic().clone();
            let server = tokio::spawn(async move {
                let _stream = listener.accept().await.unwrap();
                effects_clock.sleep(WITHIN).await;
            });

            let faulty = Faulty::new(mem, consultation, ProcessIdentity::new("client-1"));
            let start = effects.wall().now();
            let stream = faulty
                .dial(&NetAddress::memory("svc"), WITHIN)
                .await
                .unwrap();
            assert_eq!(effects.wall().now().as_micros(), start.as_micros() + 15_000);
            let (_, client, _) = test_mtls_configs();
            let Err(error) = stream.secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client, WITHIN).await else {
                panic!("TLS succeeded despite the severed ClientHello write");
            };
            assert_eq!(error.code, crate::errors::TLS_DIAL_FAILED);
            server.await.unwrap();
        });

        let trace = det.trace();
        assert!(trace.iter().any(|e| {
            e.domain == "network"
                && e.operation == "dial"
                && e.outcome == TraceOutcome::Delay(Duration::from_millis(15))
        }));
        assert!(trace.iter().any(|e| {
            e.domain == "network"
                && e.operation == "write"
                && e.outcome == TraceOutcome::Sever
        }));
    }

    #[test]
    fn by_hello_refuses_wrong_sni_without_sending_server_bytes() {
        let det = DeterministicEffects::new(Seed(4), FaultPlan::empty()).unwrap();
        let clock = det.effects().monotonic().clone();
        let (server_config, client_config, _) = test_mtls_configs();
        det.block_on(async move {
            let net = MemoryNetwork::new(clock);
            let mut listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let address = listener.local_addr();
            let policy = move |hello: &Hello<'_>| {
                if hello.server_name == Some("node.rtdb.internal") {
                    Ok(server_config.clone())
                } else {
                    Err(rtdb_value::error::Anomaly::from_code(crate::errors::TLS_ACCEPT_FAILED, "Wrong SNI"))
                }
            };
            let server = tokio::spawn(async move {
                let stream = listener.accept().await.unwrap();
                assert!(stream.secure_server(&Acceptance::ByHello(Arc::new(policy)), WITHIN).await.is_err());
            });
            let mut stream = net.dial(&address, WITHIN).await.unwrap();
            let mut client = rustls::ClientConnection::new(client_config, ServerName::try_from("wrong.rtdb.internal").unwrap()).unwrap();
            let mut hello = Vec::new();
            client.write_tls(&mut hello).unwrap();
            stream.write_all(&hello).await.unwrap();
            assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
            server.await.unwrap();
        });
    }

    #[test]
    fn slow_client_hello_does_not_stop_later_accepts() {
        let det = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
        let clock = det.effects().monotonic().clone();
        let (server_config, client_config, _) = test_mtls_configs();
        det.block_on(async move {
            let net = MemoryNetwork::new(clock.clone());
            let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let addr = listener.local_addr();
            let shutdown = CancellationToken::new();
            let metrics = Arc::new(AcceptMetrics::default());
            let listening = Listening::new(
                listener,
                ListenerMode::Tls { acceptance: Acceptance::Tls(server_config), alpn_protocols: Vec::new() },
                AcceptConfig { handshake_timeout: WITHIN, ..Default::default() },
                metrics.clone(),
                clock.clone(),
                shutdown.clone(),
            );
            let server = tokio::spawn(listening.run(
                |mut stream| async move { stream.write_all(b"ready").await.unwrap() },
                |_| async {},
            ));
            let start = clock.now();
            let mut stalled = net.dial(&addr, WITHIN).await.unwrap();
            let mut ready = net.dial(&addr, WITHIN).await.unwrap()
                .secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client_config, WITHIN).await.unwrap();
            let mut reply = [0; 5];
            ready.read_exact(&mut reply).await.unwrap();
            assert_eq!(&reply, b"ready");
            assert!(clock.now() - start < WITHIN);
            assert_eq!(stalled.read(&mut [0; 1]).await.unwrap(), 0);
            assert_eq!(clock.now() - start, WITHIN);
            assert_eq!(metrics.handshake_failures(), 1);
            shutdown.cancel();
            server.await.unwrap().unwrap();
        });
    }

    #[test]
    fn a_ready_deadline_preempts_a_ready_operation_on_the_same_poll() {
        use std::{future::Future, pin::pin, task::{Context, Waker}};

        let det = DeterministicEffects::new(Seed(53), FaultPlan::empty()).unwrap();
        let clock = det.effects().monotonic().clone();
        det.block_on(async move {
            assert_eq!(crate::timeout(clock.as_ref(), WITHIN, async { 7 }).await, Some(7));
            let (send, receive) = tokio::sync::oneshot::channel();
            let mut timed = pin!(crate::timeout(clock.as_ref(), WITHIN, receive));
            assert!(timed.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
            clock.sleep(WITHIN).await;
            send.send(7).unwrap();
            assert!(timed.await.is_none());
        });
    }

    #[test]
    fn named_dial_charges_resolution_to_the_connection_deadline() {
        let delay = |operation: &str| StreamRule {
            process: None,
            domain: "network".into(),
            operation: Some(operation.into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: StreamFault::Delay(Duration::from_secs(3)),
        };
        let plan = FaultPlan::empty().with_stream_rule(delay("resolve")).with_stream_rule(delay("dial"));
        let det = DeterministicEffects::new(Seed(52), plan).unwrap();
        let clock = det.effects().monotonic().clone();
        let consultation = det.consultation();
        det.block_on(async move {
            let net = Faulty::new(MemoryNetwork::new(clock.clone()), consultation, ProcessIdentity::new("client"));
            let _listener = net.bind(NetAddress::memory("node-1:7000")).await.unwrap();
            let start = clock.now();
            let error = crate::dial_name(&net, "node-1:7000", WITHIN).await.err().unwrap();
            assert_eq!(error.code, crate::errors::DIAL_FAILED);
            assert_eq!(clock.now() - start, WITHIN);
        });
    }

    #[test]
    fn faulty_dial_delay_is_bounded_by_virtual_time() {
        let plan = FaultPlan::empty().with_stream_rule(StreamRule {
            process: None,
            domain: "network".into(),
            operation: Some("dial".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: StreamFault::Delay(WITHIN * 2),
        });
        let det = DeterministicEffects::new(Seed(6), plan).unwrap();
        let clock = det.effects().monotonic().clone();
        let consultation = det.consultation();
        det.block_on(async move {
            let net = Faulty::new(MemoryNetwork::new(clock.clone()), consultation, ProcessIdentity::new("client"));
            let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let start = clock.now();
            let Err(error) = net.dial(&listener.local_addr(), WITHIN).await else { panic!("delayed dial succeeded") };
            assert_eq!(error.code, crate::errors::DIAL_FAILED);
            assert_eq!(clock.now() - start, WITHIN);
        });
    }
    #[test]
    fn client_hello_write_delay_counts_against_the_handshake_deadline() {
        let delay = WITHIN * 2;
        let plan = FaultPlan::empty().with_stream_rule(StreamRule {
            process: None,
            domain: "network".into(),
            operation: Some("write".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: StreamFault::Delay(delay),
        });
        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let clock = det.effects().monotonic().clone();
        let consultation = det.consultation();
        let (_, client, _) = test_mtls_configs();
        det.block_on(async move {
            let net = Faulty::new(MemoryNetwork::new(clock.clone()), consultation, ProcessIdentity::new("client"));
            let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let stream = net.dial(&listener.local_addr(), WITHIN).await.unwrap();
            let start = clock.now();
            let Err(error) = stream.secure_client(ServerName::try_from("node.rtdb.internal").unwrap(), client, WITHIN).await else {
                panic!("TLS completed before the delayed ClientHello could be written")
            };
            assert_eq!(error.code, crate::errors::TLS_DIAL_FAILED);
            assert_eq!(clock.now() - start, WITHIN);
        });
        assert!(det.trace().iter().any(|entry| entry.operation == "write" && entry.outcome == TraceOutcome::Delay(delay)));
    }

    #[test]
    fn delayed_write_reconsults_before_passing_any_byte() {
        let delay = Duration::from_millis(7);
        let rule = |index, fault| StreamRule {
            process: None,
            domain: "network".into(),
            operation: Some("write".into()),
            detail: None,
            occurrence: Occurrence::At(index),
            fault,
        };
        let plan = FaultPlan::empty()
            .with_stream_rule(rule(0, StreamFault::Delay(delay)))
            .with_stream_rule(rule(1, StreamFault::Sever));
        let det = DeterministicEffects::new(Seed(17), plan).unwrap();
        let clock = det.effects().monotonic().clone();
        let consultation = det.consultation();
        det.block_on(async move {
            let net = Faulty::new(MemoryNetwork::new(clock.clone()), consultation, ProcessIdentity::new("client"));
            let mut listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let mut client = net.dial(&listener.local_addr(), WITHIN).await.unwrap();
            let mut server = listener.accept().await.unwrap();
            let start = clock.now();
            assert_eq!(client.write(&[]).await.unwrap(), 0);
            assert_eq!(clock.now(), start);
            assert_eq!(client.write(b"frame").await.unwrap_err().kind(), std::io::ErrorKind::ConnectionReset);
            assert_eq!(clock.now() - start, delay);
            assert_eq!(client.flush().await.unwrap_err().kind(), std::io::ErrorKind::ConnectionReset);
            drop(client);
            assert_eq!(server.read(&mut [0; 1]).await.unwrap(), 0);
        });
        let writes: Vec<_> = det.trace().into_iter()
            .filter(|entry| entry.operation == "write")
            .map(|entry| entry.outcome)
            .collect();
        assert_eq!(writes, [TraceOutcome::Delay(delay), TraceOutcome::Sever]);
    }

    #[test]
    fn accept_fault_backs_off_before_accepting_again() {
        let plan = FaultPlan::empty().with_stream_rule(StreamRule {
            process: None,
            domain: "network".into(),
            operation: Some("accept".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: StreamFault::Sever,
        });
        let det = DeterministicEffects::new(Seed(8), plan).unwrap();
        let clock = det.effects().monotonic().clone();
        let consultation = det.consultation();
        det.block_on(async move {
            let net = Faulty::new(MemoryNetwork::new(clock.clone()), consultation, ProcessIdentity::new("listener"));
            let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
            let addr = listener.local_addr();
            let config = AcceptConfig::default();
            let backoff = config.backoff_initial;
            let cancellation = CancellationToken::new();
            let listening = Listening::new(listener, ListenerMode::Plain, config, Arc::default(), clock.clone(), cancellation.clone());
            let start = clock.now();
            let server = tokio::spawn(listening.run(
                |mut stream| async move { stream.write_all(b"ready").await.unwrap(); },
                |_| async {},
            ));
            let mut client = net.dial(&addr, WITHIN).await.unwrap();
            let mut ready = [0; 5];
            client.read_exact(&mut ready).await.unwrap();
            assert_eq!(&ready, b"ready");
            assert_eq!(clock.now() - start, backoff);
            cancellation.cancel();
            server.await.unwrap().unwrap();
        });
    }

    #[tokio::test]
    async fn tcp_network_passes_the_byte_transport_contract() {
        let loopback = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0));
        let reservation = tokio::net::TcpSocket::new_v4().unwrap();
        reservation.bind(loopback).unwrap();
        let missing_addr = reservation.local_addr().unwrap();
        let clock = rtdb_effects::system::monotonic();
        exercise(
            Arc::new(crate::TcpNetwork::new(clock)),
            loopback.into(),
            missing_addr.into(),
        )
        .await;
    }

    #[tokio::test]
    async fn an_ipv6_wildcard_accepts_only_ipv6_connections() {
        let network = crate::TcpNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = network.bind("[::]:0".parse().unwrap()).await.unwrap();
        let port = listener.local_addr().as_tcp().unwrap().port();
        let ipv4 = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        assert!(network.dial(&ipv4.into(), WITHIN).await.is_err());
        let loopback = std::net::Ipv6Addr::LOCALHOST;
        let _client = network.dial(&std::net::SocketAddr::from((loopback, port)).into(), WITHIN).await.unwrap();
        let accepted = listener.accept().await.unwrap();
        assert_eq!(accepted.peer_addr().as_tcp().unwrap().ip(), loopback);
    }

    #[tokio::test]
    async fn a_member_network_refuses_ipv4_before_binding_or_dialing() {
        let network = crate::MemberNetwork::new(rtdb_effects::system::monotonic());
        for endpoint in ["127.0.0.1:0", "[::ffff:127.0.0.1]:0"] {
            let address = endpoint.parse::<NetAddress>().unwrap();
            let code = rtdb_domain::errors::MEMBER_IPV4;
            assert_eq!(network.bind(address.clone()).await.err().unwrap().code, code);
            assert_eq!(network.dial(&address, WITHIN).await.err().unwrap().code, code);
            assert_eq!(crate::dial_name(&network, endpoint, WITHIN).await.err().unwrap().code, code);
        }
        assert_eq!(
            network.resolve("127.0.0.1", 5432, WITHIN).await.unwrap_err().code,
            rtdb_domain::errors::MEMBER_IPV4,
        );
    }

    #[test]
    fn a_member_advertisement_requires_a_dialable_endpoint() {
        assert!(rtdb_domain::member_endpoint::check_member_endpoint("[::1]:5432").is_ok());
        assert!(rtdb_domain::member_endpoint::check_member_endpoint("node.example:5432").is_ok());
        assert!(rtdb_domain::member_endpoint::check_member_endpoint("mem://node").is_ok());
        for endpoint in ["[::]:5432", "[ff02::1]:5432", "[::1]:0", "", "node.example", "node.example:0", "mem://", "node name:5432"] {
            assert_eq!(rtdb_domain::member_endpoint::check_member_endpoint(endpoint).unwrap_err().code, rtdb_domain::errors::ADDRESS_KIND);
        }
        for host in ["", "/db", "n:ode", "node[", "n]ode", "node\u{2003}", "no\0de", "π/"] {
            assert!(crate::named_member_endpoint(&format!("{host}:42")).is_err());
        }
        assert_eq!(crate::named_member_endpoint("π:65535").unwrap(), ("π", u16::MAX));
        for delimiter in ['/', ':', '[', ']', '\u{0085}', '\u{2003}', '\0'] {
            for (left, right) in [("", "π"), ("π", "db"), ("π", "")] {
                let endpoint = format!("{left}{delimiter}{right}:65535");
                assert!(crate::named_member_endpoint(&endpoint).is_err());
            }
        }
        for endpoint in ["10.0.0.7:5432", "[::ffff:10.0.0.7]:5432"] {
            assert_eq!(rtdb_domain::member_endpoint::check_member_endpoint(endpoint).unwrap_err().code, rtdb_domain::errors::MEMBER_IPV4);
        }
    }

    #[tokio::test]
    async fn an_rsa_peer_is_usable_without_deriving_a_connection_proof() {
        let key = KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256).unwrap();
        let cert = CertificateParams::new(vec!["rsa.test".into()]).unwrap().self_signed(&key).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let tls = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.der().clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let client = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(roots).with_no_client_auth();
        let net = MemoryNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr();
        let task = tokio::spawn(async move {
            let mut stream = listener.accept().await.unwrap().secure_server(&Acceptance::Tls(Arc::new(tls)), WITHIN).await.unwrap();
            stream.write_all(b"ready").await.unwrap();
        });
        let mut stream = net.dial(&addr, WITHIN).await.unwrap()
            .secure_client(ServerName::try_from("rsa.test").unwrap(), Arc::new(client), WITHIN).await.unwrap();
        assert_eq!(stream.peer_chain().unwrap(), std::slice::from_ref(cert.der()));
        assert!(stream.connection_proof().is_err());
        let mut bytes = [0; 5];
        stream.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"ready");
        task.await.unwrap();
    }

}

#[test]
fn peer_poll_requires_all_three_clocks_to_stay_in_bounds() {
    use crate::net_step::{io_after_poll, live_peer, peer_window, stands_at, tick_window, wall_usable};

    assert!(!io_after_poll(None));
    assert!(!io_after_poll(Some(true)));
    assert!(io_after_poll(Some(false)));
    assert!(!live_peer(None));
    assert!(!live_peer(Some(false)));
    assert!(live_peer(Some(true)));
    assert!(!wall_usable(0, false));
    assert!(!wall_usable(i64::MIN, true));
    assert!(!wall_usable(i64::MAX, true));
    assert!(wall_usable(i64::MIN + 1, true));
    assert!(wall_usable(i64::MAX - 1, true));

    assert!(stands_at(true, -1, 0));
    assert!(!stands_at(false, -1, 0));
    assert!(!stands_at(true, 0, 0));

    assert!(tick_window(false, false, false));
    assert!(!tick_window(true, false, false));
    assert!(!tick_window(false, true, false));
    assert!(!tick_window(false, false, true));
    assert!(peer_window(9, 10, true, -1, 0));
    assert!(!peer_window(10, 10, true, -1, 0));
    assert!(!peer_window(9, 10, false, -1, 0));
    assert!(!peer_window(9, 10, true, 0, 0));
}

#[test]
fn memory_addresses_consume_one_scheme_and_preserve_the_entire_listener_name() {
    for name in ["π:0", "0", ":", "mem://other", "/a:b", "name:00"] {
        let address = NetAddress::memory(name);
        let encoded = address.to_string();
        assert_eq!(encoded, format!("mem://{name}"));
        assert_eq!(encoded.parse::<NetAddress>().unwrap(), address);
    }
    for invalid in ["mem://", "MEM://node", "mem:/node", "mem:μ/node", "xmem://node"] {
        assert!(invalid.parse::<NetAddress>().is_err(), "{invalid}");
    }
}

#[test]
fn memory_allocation_requires_an_empty_name_or_exact_zero_port_suffix() {
    for name in ["", ":0", "db:0", "[::1]:0", "π:0"] {
        assert!(crate::net_step::ephemeral(name.as_bytes()));
    }
    for name in ["0", ":", "db:00", "db:01", "π0", "db:0 "] {
        assert!(!crate::net_step::ephemeral(name.as_bytes()));
    }
}
