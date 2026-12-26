use super::*;
use rustls::{ClientConfig, ClientConnection, RootCertStore, pki_types::ServerName};
use tokio::io::AsyncWriteExt;

#[test]
fn global_permits_bound_the_listener_and_a_pool_can_take_its_last_slot() {
    assert!(admissible_limits(8, 9, 1, 8));
    assert!(!admissible_limits(9, 1, 1, 8));
    assert!(!admissible_limits(0, 1, 1, 8));
    assert!(!admissible_limits(1, 0, 1, 8));
    assert!(!admissible_limits(1, 1, 0, 8));
    assert_eq!(reserve_connection(0, 1), Some(1));
    assert_eq!(reserve_connection(1, 1), None);
    assert_eq!(reserve_connection(usize::MAX - 1, usize::MAX), Some(usize::MAX));
    assert_eq!(reserve_connection(usize::MAX, usize::MAX), None);
}

fn hello(host: &str, protocols: &[&[u8]]) -> Vec<u8> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(RootCertStore::empty()).with_no_client_auth();
    config.alpn_protocols = protocols.iter().map(|name| name.to_vec()).collect();
    let mut connection = ClientConnection::new(Arc::new(config), ServerName::try_from(host.to_owned()).unwrap()).unwrap();
    let mut bytes = Vec::new();
    connection.write_tls(&mut bytes).unwrap();
    bytes
}

async fn open(bytes: &[u8]) -> Result<Connection> {
    let (mut client, server) = tokio::io::duplex(bytes.len() + 1);
    client.write_all(bytes).await.unwrap();
    client.shutdown().await.unwrap();
    let server = NetStream::plain(server, rtdb_net::NetAddress::ephemeral_memory(), rtdb_effects::system::monotonic());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_no_client_auth().with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new()));
    handshake(server, Arc::new(config)).await
}

#[tokio::test]
async fn pgwire_requires_a_data_pool_sni() {
    assert_eq!(sni_pool("Primary.cell-a.example.com").as_deref(), Some("primary"));
    for host in ["control.cell-a.example.com", "::1"] {
        let error = open(&hello(host, &[PGWIRE_ALPN])).await.err().unwrap();
        assert_eq!(error.code, crate::edge::errors::SNI);
    }
}

#[tokio::test]
async fn the_splice_preserves_a_hello_split_across_records_and_every_following_byte() {
    let bytes = hello("primary.cell-a.example.com", &[PGWIRE_ALPN]);
    let mut split = Vec::new();
    for fragment in bytes[5..].chunks(79) {
        split.extend_from_slice(&bytes[..3]);
        split.extend_from_slice(&(fragment.len() as u16).to_be_bytes());
        split.extend_from_slice(fragment);
    }
    split.extend_from_slice(&[20, 3, 3, 0, 1, 1]);
    let Connection::Pgwire { pool, mut first, mut client } = open(&split).await.unwrap() else { panic!("expected splice") };
    assert_eq!(pool, "primary");
    client.read_to_end(&mut first).await.unwrap();
    assert_eq!(first, split);
}

#[tokio::test]
async fn malformed_or_truncated_hellos_are_refused() {
    let bytes = hello("primary.cell-a.example.com", &[PGWIRE_ALPN]);
    for cut in [0, 3, 5, 9, bytes.len() - 1] {
        assert!(open(&bytes[..cut]).await.is_err());
    }
    assert!(open(&[0, 0, 0, 8, 4, 210, 22, 47]).await.is_err());
    assert!(open(&[23, 3, 3, 0, 1, 0]).await.is_err());
    assert!(open(&[22, 3, 3, 0, 4, 2, 0, 0, 0]).await.is_err());
}

#[tokio::test]
async fn the_edge_refuses_missing_unknown_and_multiple_protocols_before_handshake() {
    let offers: &[&[&[u8]]] = &[&[], &[b"http/1.1"], &[GRPC_ALPN, PGWIRE_ALPN], &[PGWIRE_ALPN, GRPC_ALPN],
        &[GRPC_ALPN, b"http/1.1"], &[PGWIRE_ALPN, PGWIRE_ALPN]];
    for protocols in offers {
        let error = open(&hello("primary.cell-a.example.com", protocols)).await.err().unwrap();
        assert_eq!(error.code, crate::edge::errors::CLIENT_HELLO);
    }
}
