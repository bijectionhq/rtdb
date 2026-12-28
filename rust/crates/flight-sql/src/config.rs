use std::{net::IpAddr, sync::Arc, time::Duration};
use crate::flight_step::{self, HeaderValues};
use rtdb_wire::analytical::AnalyticalSettings;
use rtdb_session::node_runtime::Database;
use rtdb_value::error::{Anomaly, Result};

pub const FORWARDED_PEER_HEADER: &str = "x-rtdb-flight-peer";
/// Wire header pinning a Flight SQL `GetFlightInfo` query to an exact `<32-lower-hex-database-id>:<u64-position>` cut.
pub const CUT_HEADER: &str = "x-rtdb-cut";
/// Optional wire header setting the default valid-time `AS OF` timestamp (signed decimal `i64` epoch microseconds).
pub const VALID_AT_HEADER: &str = "x-rtdb-valid-at";
/// Optional wire header setting the inclusive lower bound of the default valid-time window `[from, to)`
/// (signed decimal `i64` epoch microseconds). Mutually exclusive with `x-rtdb-valid-at`.
pub const VALID_FROM_HEADER: &str = "x-rtdb-valid-from";
/// Optional wire header setting the exclusive upper bound of the default valid-time window `[from, to)`
/// (signed decimal `i64` epoch microseconds). Mutually exclusive with `x-rtdb-valid-at`.
pub const VALID_TO_HEADER: &str = "x-rtdb-valid-to";

/// Every header with the prefix `x-rtdb-` that a Flight SQL call may carry: those above, and those by which a client or a gateway
/// names the database, traffic lane or delegated origin.
const KNOWN_HEADERS: [&str; 8] = [
    rtdb_domain::traffic_lane::HEADER,
    FORWARDED_PEER_HEADER, CUT_HEADER, VALID_AT_HEADER, VALID_FROM_HEADER, VALID_TO_HEADER,
    rtdb_wire::grpc::DATABASE_HEADER, rtdb_grpc::origin::DELEGATION_HEADER,
];

/// Refuses a header that would have no effect, by its name.
pub(crate) fn refuse_unknown_headers(metadata: &tonic::metadata::MetadataMap) -> Result<()> {
    let headers: &http::HeaderMap = metadata.as_ref();
    match headers.keys().map(|name| name.as_str()).find(|name| name.starts_with("x-rtdb-") && !KNOWN_HEADERS.contains(name)) {
        Some(name) => Err(Anomaly::from_code(crate::errors::UNKNOWN_HEADER, format!("Flight SQL has no header {name}"))),
        None => Ok(()),
    }
}

/// Reads an optional single-valued ASCII metadata header, refusing duplicate or non-ASCII values.
pub(crate) fn single_ascii_header<'a>(
    metadata: &'a tonic::metadata::MetadataMap,
    name: &'static str,
    code: rtdb_value::error::Code,
) -> std::result::Result<Option<&'a str>, tonic::Status> {
    let mut values = metadata.get_all(name).iter();
    let first = values.next();
    match flight_step::header_values(first, values.next().is_some()) {
        HeaderValues::Absent => Ok(None),
        HeaderValues::Single(value) => value.to_str().map(Some)
            .map_err(|_| rtdb_wire::grpc::anomaly(Anomaly::from_code(code, format!("Non-ASCII {name} header value")))),
        HeaderValues::Repeated => Err(rtdb_wire::grpc::anomaly(Anomaly::from_code(
            code,
            format!("Duplicate {name} header is not permitted"),
        ))),
    }
}

/// Dynamic live router selecting stateless analytical reader endpoint URIs for one `GetFlightInfo` plan.
///
/// Implementations are Passive Objects queried on every `GetFlightInfo` so newly registered,
/// draining, or withdrawn readers take effect immediately without restarting the coordinator.
pub trait AnalyticalEndpointRouter: std::fmt::Debug + Send + Sync {
    /// Returns the endpoint URIs assigned to `slice_count` parallel tickets for `database_id`.
    /// Returning an empty `Vec` selects single-node local redemption on the coordinator.
    fn assign_slice_uris(&self, database_id: rtdb_storage_encoding::coord::DatabaseId, slice_count: u32) -> Vec<String>;

    /// Number of currently eligible live analytical reader endpoints (`0` if none).
    fn eligible_count(&self) -> usize;
}

/// Static round-robin [`AnalyticalEndpointRouter`] over a fixed list of configured endpoint URIs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StaticAnalyticalRouter {
    endpoints: Vec<String>,
}

impl StaticAnalyticalRouter {
    pub fn new(endpoints: Vec<String>) -> Self {
        Self { endpoints }
    }
}

impl AnalyticalEndpointRouter for StaticAnalyticalRouter {
    fn assign_slice_uris(&self, _database_id: rtdb_storage_encoding::coord::DatabaseId, slice_count: u32) -> Vec<String> {
        self.endpoints.iter().cycle().take(slice_count as usize).cloned().collect()
    }

    fn eligible_count(&self) -> usize {
        self.endpoints.len()
    }
}

/// Verifies the original peer a gateway forwards a new Flight SQL session for.
pub trait FlightPeerVerifier: std::fmt::Debug + Send + Sync {
    /// The original peer address `proof` names for a session placed on `attachment`.
    fn verify(&self, proof: &str, attachment: &Database) -> Result<IpAddr>;
}

/// Pure transport and session-lease tunables for the Flight SQL service a gRPC listener mounts (Pass N §3.3).
/// Collaborator ports are supplied separately via [`FlightPorts`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlightTransport {
    pub transaction_idle_timeout: Duration,
    pub prepared_statement_idle_timeout: Duration,
    pub session_idle_timeout: Duration,
    pub session_unclaimed_timeout: Duration,
    pub page_token_ttl: Duration,
    pub sweep_interval: Duration,
    pub maximum_message_bytes: usize,
    pub maximum_concurrent_calls: usize,
    /// The sessions, open transactions and prepared statements the service leases at once, all callers together. One
    /// caller has at most three quarters of them, or all of them if only one account can call.
    pub maximum_leases: usize,
    pub analytical: AnalyticalSettings,
}

impl Default for FlightTransport {
    fn default() -> Self {
        Self {
            transaction_idle_timeout: Duration::from_secs(1800),
            prepared_statement_idle_timeout: Duration::from_secs(1800),
            session_idle_timeout: Duration::from_secs(1800),
            session_unclaimed_timeout: Duration::from_secs(60),
            page_token_ttl: Duration::from_secs(900),
            sweep_interval: Duration::from_secs(10),
            maximum_message_bytes: rtdb_wire::limits::MAX_MESSAGE_BYTES,
            maximum_concurrent_calls: 256,
            maximum_leases: 8192,
            analytical: AnalyticalSettings::default(),
        }
    }
}

impl FlightTransport {
    pub fn is_stateless_analytical(&self) -> bool {
        self.analytical.is_stateless_reader()
    }

    pub fn analytical_memory_bytes(&self) -> Option<usize> {
        match self.analytical {
            AnalyticalSettings::ReadWrite { .. } => None,
            AnalyticalSettings::StatelessReader { analytical_memory_bytes } => Some(analytical_memory_bytes),
        }
    }

    /// Effective number of disjoint partition slices `GetFlightInfo` emits for eligible read-only queries.
    pub fn effective_parallel_slices(&self) -> u32 {
        flight_step::effective_parallel_slices(self.analytical.parallel_slices(), self.analytical.endpoints().len())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let all_timeouts_positive = [
            self.transaction_idle_timeout,
            self.prepared_statement_idle_timeout,
            self.session_idle_timeout,
            self.session_unclaimed_timeout,
            self.page_token_ttl,
            self.sweep_interval,
        ]
        .iter()
        .all(|timeout| !timeout.is_zero());
        if !flight_step::transport_config_valid(
            all_timeouts_positive,
            self.maximum_message_bytes,
            self.maximum_concurrent_calls,
            self.maximum_leases,
            self.analytical.parallel_slices(),
            matches!(self.analytical, AnalyticalSettings::StatelessReader { analytical_memory_bytes: 0 }),
            self.analytical.endpoints().iter().any(|uri| uri.trim().is_empty()),
        ) {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Flight timeouts, memory budgets, slice counts and endpoint URIs must be positive and non-empty"));
        }
        Ok(())
    }
}

/// Optional collaborator ports wired directly into a Flight SQL listener by the host root.
#[derive(Clone, Default)]
pub struct FlightPorts {
    pub forwarded_peer: Option<Arc<dyn FlightPeerVerifier>>,
    /// Admits a capability chain opening a session; absent (no trust roots), a chain is refused.
    pub bearers: Option<rtdb_auth::bearer::BearerAdmission>,
    /// Dynamic live analytical endpoint router queried on every `GetFlightInfo`.
    /// Absent, static endpoints from `FlightTransport::analytical` are used.
    pub analytical_router: Option<Arc<dyn AnalyticalEndpointRouter>>,
}

impl std::fmt::Debug for FlightPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FlightPorts")
            .field("forwarded_peer", &self.forwarded_peer)
            .field("bearers", &self.bearers.is_some())
            .field("analytical_router", &self.analytical_router)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analytical_transport_config_validates_modes_slice_counts_and_endpoints() {
        let default = FlightTransport::default();
        assert!(!default.is_stateless_analytical());
        assert_eq!(default.effective_parallel_slices(), 1);
        assert!(default.validate().is_ok());

        let reader = FlightTransport {
            analytical: AnalyticalSettings::StatelessReader { analytical_memory_bytes: 64 << 20 },
            ..Default::default()
        };
        assert!(reader.is_stateless_analytical());
        assert_eq!(reader.analytical_memory_bytes(), Some(64 << 20));
        assert_eq!(reader.effective_parallel_slices(), 1);
        let coordinator = FlightTransport {
            analytical: AnalyticalSettings::ReadWrite {
                parallel_slices: 1,
                endpoints: vec!["grpc+tls://r1:50051".into(), "grpc+tls://r2:50051".into()],
            },
            ..Default::default()
        };
        assert_eq!(coordinator.effective_parallel_slices(), 2);
        assert!(coordinator.validate().is_ok());
        assert!(reader.validate().is_ok());

        let zero_mem = FlightTransport {
            analytical: AnalyticalSettings::StatelessReader { analytical_memory_bytes: 0 },
            ..Default::default()
        };
        assert_eq!(zero_mem.validate().unwrap_err().code, crate::errors::CONFIGURATION);

        let zero_slices = FlightTransport {
            analytical: AnalyticalSettings::ReadWrite { parallel_slices: 0, endpoints: Vec::new() },
            ..Default::default()
        };
        assert_eq!(zero_slices.validate().unwrap_err().code, crate::errors::CONFIGURATION);

        let blank_uri = FlightTransport {
            analytical: AnalyticalSettings::ReadWrite { parallel_slices: 1, endpoints: vec!["   ".into()] },
            ..Default::default()
        };
        assert_eq!(blank_uri.validate().unwrap_err().code, crate::errors::CONFIGURATION);
    }

    #[test]
    fn retired_capability_header_is_unknown() {
        let mut headers = tonic::metadata::MetadataMap::new();
        headers.insert("x-rtdb-capability-chain", "unused".parse().unwrap());
        assert_eq!(refuse_unknown_headers(&headers).unwrap_err().code, crate::errors::UNKNOWN_HEADER);
    }

    #[test]
    fn database_target_header_is_refused_as_unknown() {
        let mut headers = tonic::metadata::MetadataMap::new();
        headers.insert_bin(
            rtdb_wire::grpc::database::DATABASE_TARGET_HEADER,
            tonic::metadata::MetadataValue::from_bytes(b"target"),
        );
        assert_eq!(refuse_unknown_headers(&headers).unwrap_err().code, crate::errors::UNKNOWN_HEADER);
    }

    #[test]
    fn single_ascii_header_rejects_duplicate_database_forwarded_peer_and_delegation_headers() {
        for name in [
            rtdb_wire::grpc::DATABASE_HEADER,
            FORWARDED_PEER_HEADER,
            rtdb_grpc::origin::DELEGATION_HEADER,
        ] {
            let empty = tonic::metadata::MetadataMap::new();
            assert_eq!(single_ascii_header(&empty, name, crate::errors::INVALID_HEADER).unwrap(), None);

            let mut single = tonic::metadata::MetadataMap::new();
            single.insert(name, "first".parse().unwrap());
            assert_eq!(single_ascii_header(&single, name, crate::errors::INVALID_HEADER).unwrap(), Some("first"));

            single.append(name, "second".parse().unwrap());
            let err = single_ascii_header(&single, name, crate::errors::INVALID_HEADER).unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{name}");
            assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&err).unwrap().code, crate::errors::INVALID_HEADER, "{name}");
        }
    }

    #[test]
    fn delegation_header_rejects_unknown_duplicate_and_non_ascii_with_invalid_header() {
        use rtdb_grpc::origin::{DELEGATION_HEADER, DelegationMode, ISOLATED_WATCH_FORWARD, parse_delegation_with};

        let empty = http::HeaderMap::new();
        assert_eq!(parse_delegation_with(&empty, crate::errors::INVALID_HEADER).unwrap(), None);

        let mut forward = http::HeaderMap::new();
        forward.insert(DELEGATION_HEADER, "forward".parse().unwrap());
        assert_eq!(
            parse_delegation_with(&forward, crate::errors::INVALID_HEADER).unwrap(),
            Some(DelegationMode::Forward),
        );

        let mut isolated = http::HeaderMap::new();
        isolated.insert(DELEGATION_HEADER, ISOLATED_WATCH_FORWARD.parse().unwrap());
        assert_eq!(
            parse_delegation_with(&isolated, crate::errors::INVALID_HEADER).unwrap(),
            Some(DelegationMode::IsolatedWatch),
        );

        let mut unknown = http::HeaderMap::new();
        unknown.insert(DELEGATION_HEADER, "bogus".parse().unwrap());
        let err = parse_delegation_with(&unknown, crate::errors::INVALID_HEADER).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&err).unwrap().code, crate::errors::INVALID_HEADER);

        let mut duplicate = forward;
        duplicate.append(DELEGATION_HEADER, "forward".parse().unwrap());
        let err = parse_delegation_with(&duplicate, crate::errors::INVALID_HEADER).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&err).unwrap().code, crate::errors::INVALID_HEADER);

        let mut non_ascii = http::HeaderMap::new();
        non_ascii.insert(DELEGATION_HEADER, http::HeaderValue::from_bytes(&[0xff]).unwrap());
        let err = parse_delegation_with(&non_ascii, crate::errors::INVALID_HEADER).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&err).unwrap().code, crate::errors::INVALID_HEADER);
    }

    #[test]
    fn static_analytical_router_assigns_uris_round_robin_and_handles_empty() {
        let db = rtdb_storage_encoding::coord::DatabaseId([0x42; 16]);
        let empty = StaticAnalyticalRouter::default();
        assert_eq!(empty.eligible_count(), 0);
        assert!(empty.assign_slice_uris(db, 3).is_empty());

        let router = StaticAnalyticalRouter::new(vec![
            "grpc+tls://r1:50051".into(),
            "grpc+tls://r2:50051".into(),
        ]);
        assert_eq!(router.eligible_count(), 2);
        assert!(router.assign_slice_uris(db, 0).is_empty());
        assert_eq!(
            router.assign_slice_uris(db, 3),
            vec![
                "grpc+tls://r1:50051".to_owned(),
                "grpc+tls://r2:50051".to_owned(),
                "grpc+tls://r1:50051".to_owned(),
            ],
        );
    }
}

#[cfg(test)]
#[test]
fn background_is_a_known_flight_header() {
    let mut headers = tonic::metadata::MetadataMap::new();
    headers.insert(rtdb_domain::traffic_lane::HEADER, "background".parse().unwrap());
    refuse_unknown_headers(&headers).unwrap();
    assert_eq!(rtdb_grpc::traffic_lane::parse(&headers), Ok(rtdb_budget::traffic_lane::TrafficLane::Background));
}
