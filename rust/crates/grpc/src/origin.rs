//! Where a request came from, as the listener proved it (Pass N §2 `ConnectionProof`, §3.3).
//!
//! The accept loop records the [`RequestOrigin`] once.
//! Every multiplexed call reads it from its request extensions.

#[path = "origin_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod origin_step;

use std::net::SocketAddr;

use prost::Message;
use rtdb_auth::ListenerAuth;
use rtdb_crypto::{ConnectionProof, KeyDigest};
use rtdb_domain::names::PoolName;
use tonic::{Status, metadata::{MetadataMap, MetadataValue}};

/// A gateway's request marker: its value is `forward` when the gateway routes the call's answers, so each answer is
/// fenced by a routed cutoff, and the response carries the origin's keeper witness for it under the same name
/// (`rtdb_database::delivery::relay_witness_header`, Lean `Logkeeper.WitnessedTime.Relay`).
pub const DELEGATION_HEADER: &str = "x-rtdb-delegation";
/// The gateway's confirmation, as the value of [`DELEGATION_HEADER`], that the call has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

/// The delegation mode declared by a gateway in [`DELEGATION_HEADER`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelegationMode {
    /// The gateway routes the call's answers (`forward`).
    Forward,
    /// The gateway routes a watch over an isolated socket (`isolated-watch`).
    IsolatedWatch,
}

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
    let first = values.next();
    let Some(value) = origin_step::unique(first, values.next().is_some()) else {
        if first.is_none() {
            return Ok(None);
        }
        return Err(rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code,
            format!("Duplicate {DELEGATION_HEADER} header is not permitted"),
        )));
    };
    let text = value.to_str().map_err(|_| {
        rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code.clone(),
            format!("Non-ASCII {DELEGATION_HEADER} header value"),
        ))
    })?;
    match text {
        "forward" => Ok(Some(DelegationMode::Forward)),
        ISOLATED_WATCH_FORWARD => Ok(Some(DelegationMode::IsolatedWatch)),
        _ => Err(rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
            code,
            format!("Unknown {DELEGATION_HEADER} header value"),
        ))),
    }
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
pub struct CellIngressConnection(pub PoolName);

/// Convey the admitted TLS key on the authenticated ingress-to-pool channel.
pub fn set_routed_client(
    headers: &mut http::HeaderMap, pool: &PoolName, authorized_pool: &PoolName, key: KeyDigest, remote: Option<SocketAddr>,
) {
    let client = RoutedClient {
        key: origin_step::key_bytes(&key),
        address: remote.map(|address| address.to_string()).unwrap_or_default(),
        pool: pool.as_str().to_owned(),
        authorized_pool: authorized_pool.as_str().to_owned(),
    };
    let mut metadata = MetadataMap::from_headers(std::mem::take(headers));
    metadata.insert_bin(ROUTED_CLIENT_HEADER, MetadataValue::from_bytes(&client.encode_to_vec()));
    *headers = metadata.into_headers();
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
    let remote = if origin_step::has_address(client.address.len()) {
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
    fn the_certified_key_must_have_exactly_the_digest_width() {
        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        for width in [0, 31, 33] {
            let client = RoutedClient { key: vec![7; width], pool: pool.as_str().to_owned(), ..Default::default() };
            assert!(certified_origin(client, CellIngressConnection(pool.clone())).is_err());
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
        assert!(take_routed_client(&mut headers.clone(), Some(CellIngressConnection(other))).is_err());
        let connection = CellIngressConnection(pool);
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
        assert!(take_routed_client(&mut headers.clone(), Some(CellIngressConnection(home.clone()))).is_err());
        let connection = CellIngressConnection(target);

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

        let mut non_ascii = http::HeaderMap::new();
        non_ascii.insert(DELEGATION_HEADER, http::HeaderValue::from_bytes(&[0xff]).unwrap());
        assert_eq!(parse_delegation(&non_ascii).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
