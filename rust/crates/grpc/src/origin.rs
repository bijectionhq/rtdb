//! Where a request came from, as the listener proved it (Pass N §2 `ConnectionProof`, §3.3).
//!
//! The accept loop records the [`RequestOrigin`] once.
//! Every multiplexed call reads it from its request extensions.

#[path = "origin_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod origin_step;

use std::{net::SocketAddr, sync::Arc};

use prost::{Message, encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len}};
use rtdb_auth::ListenerAuth;
use rtdb_crypto::{ConnectionProof, KeyDigest};
use rtdb_domain::names::PoolName;
use tonic::{Status, metadata::{MetadataMap, MetadataValue}};

/// A gateway's request marker: its value is `forward` when the gateway routes the call's answers, so each answer is
/// fenced by a routed cutoff, and the response carries the origin's keeper witness for it under the same name
/// (`rtdb_database::delivery::relay_witness_header`, Lean `Logkeeper.WitnessedTime.Relay`).
pub const DELEGATION_HEADER: &str = "x-rtdb-delegation";

pub use origin_step::{DelegationMode, ISOLATED_WATCH_FORWARD};

/// Parses an optional single-valued ASCII [`DELEGATION_HEADER`], refusing duplicates,
/// non-ASCII bytes, and unrecognized values.
pub fn parse_delegation(headers: &http::HeaderMap) -> Result<Option<DelegationMode>, Status> {
    parse_delegation_with(headers, crate::errors::INVALID_REQUEST)
}

/// Like [`parse_delegation`], attributing refusals to `code`.
pub fn parse_delegation_with(
    headers: &http::HeaderMap,
    code: rtdb_value::error::Code,
) -> Result<Option<DelegationMode>, Status> {
    let mut values = headers.get_all(DELEGATION_HEADER).iter();
    let single = origin_step::optional_header(values.next(), values.next().is_some()).map_err(|()| {
        rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code.clone(),
            format!("Duplicate {DELEGATION_HEADER} header is not permitted"),
        ))
    })?;
    let Some(value) = single else { return Ok(None) };
    let text = value.to_str().map_err(|_| {
        rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code.clone(),
            format!("Non-ASCII {DELEGATION_HEADER} header value"),
        ))
    })?;
    origin_step::delegation_mode(text).map(Some).ok_or_else(|| {
        rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code,
            format!("Unknown {DELEGATION_HEADER} header value"),
        ))
    })
}

/// The transport facts admission reads: the key the TLS handshake proved, the peer address, and whether a pool
/// member relayed the connection on behalf of its client.
#[derive(Clone, Debug, Default)]
pub struct RequestOrigin {
    pub proof: ConnectionProof,
    pub listener: ListenerAuth,
    pub remote: Option<SocketAddr>,
    pub relayed: bool,
    /// The client certificate's pool when the ingress addressed a different pool.
    /// The target handler verifies the authoritative home and the addressed read scope.
    pub authorized_pool: Option<PoolName>,
}

/// Private metadata on the authenticated cell-ingress-to-node channel.
#[derive(Clone, PartialEq, Message)]
struct RoutedClient {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(string, tag = "2")]
    address: String,
    #[prost(string, tag = "3")]
    pool: String,
    #[prost(string, tag = "4")]
    authorized_pool: String,
}

pub const ROUTED_CLIENT_HEADER: &str = "x-rtdb-routed-client-bin";

/// The destination pool authenticated by the private cell ingress ALPN.
#[derive(Clone)]
pub struct CellIngressConnection(Arc<PoolName>);

impl CellIngressConnection {
    pub(crate) fn new(pool: PoolName) -> Self { Self(Arc::new(pool)) }
}

/// Convey the admitted TLS key on the authenticated ingress-to-pool channel.
pub fn set_routed_client(
    headers: &mut http::HeaderMap, pool: &PoolName, authorized_pool: &PoolName, key: KeyDigest, remote: Option<SocketAddr>,
) {
    let client = encode_routed_client(pool, authorized_pool, &key, remote);
    let mut metadata = MetadataMap::from_headers(std::mem::take(headers));
    metadata.insert_bin(ROUTED_CLIENT_HEADER, MetadataValue::from_bytes(&client));
    *headers = metadata.into_headers();
}

/// Write the four length-delimited fields of `RoutedClient` directly from the ingress's borrowed facts.
fn encode_routed_client(pool: &PoolName, authorized: &PoolName, key: &KeyDigest, remote: Option<SocketAddr>) -> Vec<u8> {
    let address = remote.map(|address| address.to_string()).unwrap_or_default();
    let strings = [(2, address.as_str()), (3, pool.as_str()), (4, authorized.as_str())]
        .into_iter().filter(|(_, text)| origin_step::text_present(text.len()));
    let field_size = |tag, bytes: usize| key_len(tag) + encoded_len_varint(bytes as u64) + bytes;
    let size = strings.clone().fold(field_size(1, key.len()), |size, (tag, text)| size + field_size(tag, text.len()));
    let mut output = Vec::with_capacity(size);
    encode_key(1, WireType::LengthDelimited, &mut output);
    encode_varint(key.len() as u64, &mut output);
    origin_step::key_bytes(&mut output, key);
    for (tag, text) in strings {
        encode_key(tag, WireType::LengthDelimited, &mut output);
        encode_varint(text.len() as u64, &mut output);
        output.extend_from_slice(text.as_bytes());
    }
    output
}

pub(crate) fn take_routed_client(headers: &mut http::HeaderMap, connection: Option<CellIngressConnection>) -> Result<Option<RequestOrigin>, Status> {
    let routed = origin_step::route_header(connection, headers.contains_key(ROUTED_CLIENT_HEADER))
        .ok_or_else(routed_origin_refused)?;
    let Some(connection) = routed else { return Ok(None) };
    let mut metadata = MetadataMap::from_headers(std::mem::take(headers));
    let values = metadata.get_all_bin(ROUTED_CLIENT_HEADER);
    let mut values = values.iter();
    let value = origin_step::unique(values.next(), values.next().is_some()).ok_or_else(routed_origin_refused)?;
    let encoded = value.to_bytes().map_err(|_| routed_origin_refused())?;
    let client = RoutedClient::decode(encoded).map_err(|_| routed_origin_refused())?;
    let origin = certified_origin(client, connection)?;
    metadata.remove_bin(ROUTED_CLIENT_HEADER);
    *headers = metadata.into_headers();
    Ok(Some(origin))
}

fn certified_origin(client: RoutedClient, connection: CellIngressConnection) -> Result<RequestOrigin, Status> {
    use origin_step::PoolRoute;

    let authorized_pool = match origin_step::pool_route(&client.pool, connection.0.as_str(), &client.authorized_pool) {
        PoolRoute::WrongTarget => return Err(routed_origin_refused()),
        PoolRoute::Local => None,
        PoolRoute::CrossPool => Some(PoolName::try_from(client.authorized_pool).map_err(|_| routed_origin_refused())?),
    };
    let key = origin_step::read_key(&client.key).ok_or_else(routed_origin_refused)?;
    let remote = if origin_step::text_present(client.address.len()) {
        Some(client.address.parse().map_err(|_| routed_origin_refused())?)
    } else { None };
    // The cell ingress itself terminates client TLS. A same-pool member relay cannot assert this origin.
    Ok(RequestOrigin { proof: ConnectionProof::Keyed(key), listener: ListenerAuth::Tls, remote, relayed: false, authorized_pool })
}

pub(crate) fn routed_origin_refused() -> Status {
    let anomaly = rtdb_value::error::Anomaly::from_code(crate::errors::STATUS_FORBIDDEN, "Invalid cell ingress request origin");
    rtdb_wire::grpc::anomaly(anomaly)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_origin_matches_the_protobuf_for_every_address_and_pool_scope() {
        let target = PoolName::try_from("t".repeat(63)).unwrap();
        let home = PoolName::try_from("h".repeat(63)).unwrap();
        let key: KeyDigest = std::array::from_fn(|index| (index * 7) as u8);
        let scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
            "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff".parse().unwrap(), u16::MAX, 0, u32::MAX,
        ));
        for authorized in [&target, &home] {
            for remote in [None, Some("192.0.2.1:12345".parse().unwrap()), Some(scoped)] {
                let expected = RoutedClient {
                    key: key.to_vec(),
                    address: remote.map(|address| address.to_string()).unwrap_or_default(),
                    pool: target.as_str().to_owned(),
                    authorized_pool: authorized.as_str().to_owned(),
                };
                let bytes = encode_routed_client(&target, authorized, &key, remote);
                assert_eq!(bytes, expected.encode_to_vec());
                assert_eq!(bytes.capacity(), expected.encoded_len());
                let mut headers = http::HeaderMap::new();
                set_routed_client(&mut headers, &target, authorized, key, remote);
                let metadata = MetadataMap::from_headers(headers);
                assert_eq!(metadata.get_bin(ROUTED_CLIENT_HEADER).unwrap().to_bytes().unwrap().as_ref(), bytes.as_slice());
            }
        }
    }

    #[test]
    fn the_certified_key_must_have_exactly_the_digest_width() {
        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        for width in [0, 31, 33] {
            let client = RoutedClient { key: vec![7; width], pool: pool.as_str().to_owned(), ..Default::default() };
            assert!(certified_origin(client, CellIngressConnection::new(pool.clone())).is_err());
        }
    }

    #[test]
    fn cell_ingress_rpc_origin_requires_the_trusted_channel_and_its_exact_pool() {
        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        let other = PoolName::try_from("other".to_owned()).unwrap();
        let client = [7; 32];
        let remote = "192.0.2.1:12345".parse().unwrap();
        let mut headers = http::HeaderMap::new();
        set_routed_client(&mut headers, &pool, &pool, client, Some(remote));
        assert!(take_routed_client(&mut headers.clone(), None).is_err());
        assert!(take_routed_client(&mut headers.clone(), Some(CellIngressConnection::new(other))).is_err());
        let connection = CellIngressConnection::new(pool);
        let origin = take_routed_client(&mut headers, Some(connection.clone())).unwrap().unwrap();
        assert_eq!(origin.proof, ConnectionProof::Keyed(client));
        assert_eq!(origin.remote, Some(remote));
        assert_eq!(origin.authorized_pool, None);
        assert!(take_routed_client(&mut headers, Some(connection)).is_err());
    }

    #[test]
    fn a_cross_pool_origin_requires_one_header_from_the_ingress_to_the_exact_target() {
        let target = PoolName::try_from("owner".to_owned()).unwrap();
        let home = PoolName::try_from("home".to_owned()).unwrap();
        let key = [7; 32];
        let mut headers = http::HeaderMap::new();
        set_routed_client(&mut headers, &target, &home, key, None);
        assert!(take_routed_client(&mut headers.clone(), None).is_err());
        assert!(take_routed_client(&mut headers.clone(), Some(CellIngressConnection::new(home.clone()))).is_err());
        let connection = CellIngressConnection::new(target);

        let mut repeated = headers.clone();
        let value = repeated[ROUTED_CLIENT_HEADER].clone();
        repeated.append(ROUTED_CLIENT_HEADER, value);
        assert!(take_routed_client(&mut repeated, Some(connection.clone())).is_err());
        let origin = take_routed_client(&mut headers, Some(connection)).unwrap().unwrap();
        assert_eq!(origin.authorized_pool, Some(home));
        assert_eq!(origin.proof, ConnectionProof::Keyed(key));
        assert!(!origin.relayed);
        assert!(!headers.contains_key(ROUTED_CLIENT_HEADER));
    }

    #[test]
    fn multiplexed_calls_share_only_the_certified_destination() {
        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        let connection = CellIngressConnection::new(pool);
        let mut session = http::Extensions::new();
        session.insert(connection.clone());
        for key in [[3; 32], [7; 32]] {
            let call = session.clone();
            let ingress = call.get::<CellIngressConnection>().unwrap();
            assert!(Arc::ptr_eq(&connection.0, &ingress.0));
            let mut headers = http::HeaderMap::new();
            set_routed_client(&mut headers, &connection.0, &connection.0, key, None);
            let origin = take_routed_client(&mut headers, Some(ingress.clone())).unwrap().unwrap();
            assert_eq!(origin.proof, ConnectionProof::Keyed(key));
            assert!(!headers.contains_key(ROUTED_CLIENT_HEADER));
        }
    }

    #[test]
    fn delegation_header_accepts_only_single_known_ascii_modes() {
        let empty = http::HeaderMap::new();
        assert_eq!(parse_delegation(&empty).unwrap(), None);

        let mut forward = http::HeaderMap::new();
        forward.insert(DELEGATION_HEADER, "forward".parse().unwrap());
        assert_eq!(parse_delegation(&forward).unwrap(), Some(DelegationMode::Forward));

        let mut isolated = http::HeaderMap::new();
        isolated.insert(DELEGATION_HEADER, ISOLATED_WATCH_FORWARD.parse().unwrap());
        assert_eq!(parse_delegation(&isolated).unwrap(), Some(DelegationMode::IsolatedWatch));

        let mut duplicate = forward.clone();
        duplicate.append(DELEGATION_HEADER, ISOLATED_WATCH_FORWARD.parse().unwrap());
        assert_eq!(parse_delegation(&duplicate).unwrap_err().code(), tonic::Code::InvalidArgument);

        let mut unknown = http::HeaderMap::new();
        unknown.insert(DELEGATION_HEADER, "bogus".parse().unwrap());
        assert_eq!(parse_delegation(&unknown).unwrap_err().code(), tonic::Code::InvalidArgument);

        for near_miss in ["", "Forward", "forward ", "isolated-watch-extra"] {
            unknown.insert(DELEGATION_HEADER, near_miss.parse().unwrap());
            assert_eq!(parse_delegation(&unknown).unwrap_err().code(), tonic::Code::InvalidArgument);
        }

        let mut non_ascii = http::HeaderMap::new();
        non_ascii.insert(DELEGATION_HEADER, http::HeaderValue::from_bytes(&[0xff]).unwrap());
        assert_eq!(parse_delegation(&non_ascii).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
