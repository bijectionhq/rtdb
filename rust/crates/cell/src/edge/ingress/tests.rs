use std::sync::Arc;

use super::*;

/// A minimal ClientHello body naming `host` by SNI, or no SNI at all.
fn hello_body(host: Option<&str>) -> Vec<u8> {
    let mut body = vec![3, 3];
    body.extend_from_slice(&[7; 32]);
    body.push(0);
    body.extend_from_slice(&[0, 2, 0x13, 0x01]);
    body.extend_from_slice(&[1, 0]);
    let mut extensions = Vec::new();
    // An extension before the server name, which the parser skips.
    extensions.extend_from_slice(&[0x00, 0x2b, 0x00, 0x03, 0x02, 0x03, 0x04]);
    if let Some(host) = host {
        let name = host.as_bytes();
        let entry_length = 3 + name.len();
        extensions.extend_from_slice(&0u16.to_be_bytes());
        extensions.extend_from_slice(&((entry_length + 2) as u16).to_be_bytes());
        extensions.extend_from_slice(&(entry_length as u16).to_be_bytes());
        extensions.push(0);
        extensions.extend_from_slice(&(name.len() as u16).to_be_bytes());
        extensions.extend_from_slice(name);
    }
    body.extend_from_slice(&(extensions.len() as u16).to_be_bytes());
    body.extend_from_slice(&extensions);
    body
}

/// `body` as a handshake message, framed in records of at most `split` bytes each.
fn records(body: &[u8], split: usize) -> Vec<u8> {
    let mut handshake = vec![1];
    handshake.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
    handshake.extend_from_slice(body);
    let mut bytes = Vec::new();
    for fragment in handshake.chunks(split) {
        bytes.extend_from_slice(&[22, 3, 1]);
        bytes.extend_from_slice(&(fragment.len() as u16).to_be_bytes());
        bytes.extend_from_slice(fragment);
    }
    bytes
}

fn hello(host: &str) -> Vec<u8> { records(&hello_body(Some(host)), 1 << 14) }

#[test]
fn the_sni_of_a_client_hello_names_the_pool() {
    let bytes = hello("primary.cell-a.example.com");
    assert_eq!(parse_client_hello(&bytes).unwrap(), Hello::Complete { server_name: Some("primary.cell-a.example.com".into()), pgwire: false });
    assert_eq!(sni_pool("Primary.cell-a.example.com").as_deref(), Some("primary"));
    assert!(sni_pool("control.cell-a.example.com").is_none());
    assert_eq!(parse_client_hello(&records(&hello_body(None), 1 << 14)).unwrap(), Hello::Complete { server_name: None, pgwire: false });
}

#[test]
fn a_client_hello_split_across_reads_and_records_is_reassembled() {
    let bytes = hello("primary.cell-a.example.com");
    for cut in [0, 3, 5, 9, bytes.len() - 1] {
        assert_eq!(parse_client_hello(&bytes[..cut]).unwrap(), Hello::Partial, "{cut}");
    }
    let split = records(&hello_body(Some("primary.cell-a.example.com")), 7);
    assert_eq!(parse_client_hello(&split).unwrap(), Hello::Complete { server_name: Some("primary.cell-a.example.com".into()), pgwire: false });
}

#[test]
fn bytes_that_are_not_a_client_hello_are_refused() {
    // pgwire's SSLRequest: the edge does not speak pgwire.
    assert!(parse_client_hello(&[0, 0, 0, 8, 4, 210, 22, 47]).is_err());
    // An application data record.
    assert!(parse_client_hello(&[23, 3, 3, 0, 1, 0]).is_err());
    // A handshake message other than a ClientHello.
    assert!(parse_client_hello(&[22, 3, 3, 0, 4, 2, 0, 0, 0]).is_err());
    // A host name with bytes no DNS name has.
    assert!(parse_client_hello(&hello("primary/../x")).is_err());
    // A body shorter than its declared extensions.
    let mut body = hello_body(Some("primary"));
    body.truncate(body.len() - 2);
    assert!(parse_client_hello(&records(&body, 1 << 14)).is_err());
}

#[test]
fn a_real_client_hello_names_its_server() {
    use rustls::{ClientConfig, ClientConnection, RootCertStore, pki_types::ServerName};
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(RootCertStore::empty()).with_no_client_auth();
    config.alpn_protocols = vec![crate::edge::front::PGWIRE_ALPN.to_vec()];
    let mut connection = ClientConnection::new(Arc::new(config), ServerName::try_from("primary.cell-a.example.com").unwrap()).unwrap();
    let mut bytes = Vec::new();
    connection.write_tls(&mut bytes).unwrap();
    assert_eq!(parse_client_hello(&bytes).unwrap(), Hello::Complete { server_name: Some("primary.cell-a.example.com".into()), pgwire: true });
}

#[test]
fn a_node_client_address_keeps_the_peer_host() {
    assert_eq!(client_address("10.0.0.7:7000", 6432).as_deref(), Some("10.0.0.7:6432"));
    assert_eq!(client_address("[fd00::7]:7000", 6432).as_deref(), Some("[fd00::7]:6432"));
    assert_eq!(client_address("mem://node-a", 6432).as_deref(), Some("mem://node-a:6432"));
    assert_eq!(client_address("no-port", 6432), None);
}
