//! Reusable behavioural contract suite for [`Network`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{NetAddress, Network};

/// Exercises bind, dial, full-duplex echo, ephemeral bind, and unknown-address refusal
/// over any [`Network`] implementation (memory, TCP, or decorated under an empty fault plan).
pub async fn exercise(network: Arc<dyn Network>, bind_addr: NetAddress, missing_addr: NetAddress) {
    // Dialing an unbound address fails.
    assert!(network.dial(&missing_addr, None, None).await.is_err());

    // Ephemeral / named bind + dial + full-duplex echo + shutdown.
    let mut listener = network.bind(bind_addr, None).await.expect("bind succeeds");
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
        .dial(&bound, None, None)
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
    use std::time::Duration;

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

    use super::*;
    use crate::{MemoryNetwork, faulty::Faulty};

    fn test_mtls_configs() -> (Arc<ServerConfig>, Arc<ClientConfig>, ConnectionProof) {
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
        let expected_client_proof =
            ConnectionProof::from_x509_der(client_cert.der().as_ref()).unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(ca_cert.der().clone()).unwrap();
        let roots = Arc::new(roots);
        let verifier = WebPkiClientVerifier::builder(Arc::clone(&roots))
            .build()
            .unwrap();

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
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
                vec![client_cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(client_key.serialize_der())),
            )
            .unwrap();

        (Arc::new(server_cfg), Arc::new(client_cfg), expected_client_proof)
    }

    #[test]
    fn memory_network_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        det.block_on(async move {
            let mem = MemoryNetwork::new(Arc::clone(effects.wall()));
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
        let (server_cfg, client_cfg, expected_proof) = test_mtls_configs();
        det.block_on(async move {
            let mem = Arc::new(MemoryNetwork::new(Arc::clone(effects.wall())));
            let mut listener = mem
                .bind(NetAddress::memory("node-1"), Some(server_cfg))
                .await
                .unwrap();
            let bound = listener.local_addr();

            let server = tokio::spawn(async move {
                let mut stream = listener.accept().await.unwrap();
                assert!(stream.is_tls());
                assert_eq!(stream.connection_proof(), &expected_proof);
                assert_eq!(stream.server_name(), Some("node.rtdb.internal"));
                let mut buf = [0u8; 4];
                stream.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"ping");
                stream.write_all(b"pong").await.unwrap();
            });

            let mut client = mem
                .dial(
                    &bound,
                    Some(ServerName::try_from("node.rtdb.internal").unwrap()),
                    Some(client_cfg),
                )
                .await
                .unwrap();
            assert!(client.is_tls());
            client.write_all(b"ping").await.unwrap();
            let mut buf = [0u8; 4];
            client.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"pong");
            server.await.unwrap();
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
            let mem = MemoryNetwork::new(Arc::clone(effects.wall()));
            let mut listener = mem.bind(NetAddress::memory("svc"), None).await.unwrap();
            let server = tokio::spawn(async move {
                let _ = listener.accept().await;
            });

            let faulty = Faulty::new(mem, consultation, ProcessIdentity::new("client-1"));
            let start = effects.wall().now();
            let mut stream = faulty
                .dial(&NetAddress::memory("svc"), None, None)
                .await
                .unwrap();
            assert_eq!(effects.wall().now().as_micros(), start.as_micros() + 15_000);
            let err = stream.write_all(b"boom").await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset);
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
}
