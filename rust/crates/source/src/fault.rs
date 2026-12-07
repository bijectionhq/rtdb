//! Sealed per-site fault classification and closed `UpstreamOutage` (Pass F §2, §3.1,
//! cross-pass X12, X12', X12'', X12''', X12'''', X12-o, X12'''''', and binding Amendment 9).
//!
//! Key invariants enforced structurally:
//! - Every upstream operation is a closed typed site (`PgSite`, `KafkaSite`).
//! - Every non-transient fault comes ONLY from an explicit row keyed by `(site, code)`; every
//!   other code defaults to `SourceFault::Transient` (Kafka's `retriable` flag is never read).
//! - `Transient` carries no cause, only `Evidence` (no message text).
//! - Every variant except `Refused` carries `Evidence`; `Refused` carries `Refusal`.
//! - `UpstreamOutage` is a closed sum `Postgres { site, cause: PgOutage } | Kafka { site, cause: KafkaOutage }`
//!   whose cause variants are EXACTLY the kind's `outage(site, code)` predicate members; it is
//!   constructible ONLY by `pg_outage` and `kafka_outage` and converts totally into `Evidence`.
//! - `42501` is `Unauthorized` at EVERY Postgres site; HTTP `401` and `403` are `Unauthorized` at
//!   `KafkaSite::RegistryFetch`; `58P01` at `PgSite::ReplicationStream` has NO row (`Transient`).

use std::fmt;

use rtdb_record_decode::Refusal;
use rtdb_source_state::{
    ApplyStatus, Evidence, EvidenceDetail, HaltedReason, KafkaSite, PgSite, RtdbCheck,
};

/// Closed SQLSTATE class `08` (Connection Exception) codes — constructible only from valid `08xxx`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgClass08([u8; 5]);

impl PgClass08 {
    pub fn parse(code: &[u8; 5]) -> Option<Self> {
        if &code[..2] == b"08" && code.iter().all(u8::is_ascii_alphanumeric) {
            Some(Self(*code))
        } else {
            None
        }
    }

    pub const fn as_bytes(self) -> [u8; 5] {
        self.0
    }
}

/// Closed SQLSTATE class `53` (Insufficient Resources) codes — constructible only from valid `53xxx`
/// (including `53300 too_many_connections` and `53400 configuration_limit_exceeded`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgClass53([u8; 5]);

impl PgClass53 {
    pub fn parse(code: &[u8; 5]) -> Option<Self> {
        if &code[..2] == b"53" && code.iter().all(u8::is_ascii_alphanumeric) {
            Some(Self(*code))
        } else {
            None
        }
    }

    pub const fn as_bytes(self) -> [u8; 5] {
        self.0
    }
}

/// Exact members of the Postgres `outage(site, code)` predicate (X12''', X12'''', X12-o).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PgOutage {
    Transport,
    Connection(PgClass08),
    InsufficientResources(PgClass53),
    AdminShutdown,
    CrashShutdown,
    CannotConnectNow,
    SerializationFailure,
    DeadlockDetected,
}

impl PgOutage {
    pub const fn into_detail(self) -> EvidenceDetail {
        match self {
            Self::Transport => EvidenceDetail::Transport,
            Self::Connection(c) => EvidenceDetail::SqlState(c.as_bytes()),
            Self::InsufficientResources(c) => EvidenceDetail::SqlState(c.as_bytes()),
            Self::AdminShutdown => EvidenceDetail::SqlState(*b"57P01"),
            Self::CrashShutdown => EvidenceDetail::SqlState(*b"57P02"),
            Self::CannotConnectNow => EvidenceDetail::SqlState(*b"57P03"),
            Self::SerializationFailure => EvidenceDetail::SqlState(*b"40001"),
            Self::DeadlockDetected => EvidenceDetail::SqlState(*b"40P01"),
        }
    }
}

/// Exact members of the Kafka `outage(site, code)` predicate (X12''', X12'''', X12-o).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum KafkaOutage {
    Transport,
    RequestTimedOut,
    NetworkException,
    BrokerNotAvailable,
    LeaderNotAvailable,
    NotLeaderOrFollower,
    KafkaStorageError,
}

impl KafkaOutage {
    pub const fn into_detail(self) -> EvidenceDetail {
        match self {
            Self::Transport => EvidenceDetail::Transport,
            Self::RequestTimedOut => EvidenceDetail::KafkaErrorCode(7),
            Self::NetworkException => EvidenceDetail::KafkaErrorCode(13),
            Self::BrokerNotAvailable => EvidenceDetail::KafkaErrorCode(8),
            Self::LeaderNotAvailable => EvidenceDetail::KafkaErrorCode(5),
            Self::NotLeaderOrFollower => EvidenceDetail::KafkaErrorCode(6),
            Self::KafkaStorageError => EvidenceDetail::KafkaErrorCode(56),
        }
    }
}

/// Closed per-kind upstream outage value (Pass F X12'''', X12-o).
/// Distinct from `AnomalyCategory::Unavailable` and Pass C's feed `Unavailable{position}` end.
/// Constructible ONLY by [`pg_outage`] and [`kafka_outage`], and converts totally into [`Evidence`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UpstreamOutage {
    Postgres { site: PgSite, cause: PgOutage },
    Kafka { site: KafkaSite, cause: KafkaOutage },
}

impl From<UpstreamOutage> for Evidence {
    fn from(outage: UpstreamOutage) -> Self {
        match outage {
            UpstreamOutage::Postgres { site, cause } => Evidence::pg(site, cause.into_detail()),
            UpstreamOutage::Kafka { site, cause } => Evidence::kafka(site, cause.into_detail()),
        }
    }
}

impl fmt::Display for UpstreamOutage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&Evidence::from(*self), f)
    }
}

/// Input to the pure Postgres `pg_outage` and `classify_pg` functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgErrorInput {
    Transport,
    SqlState([u8; 5]),
    Check(RtdbCheck),
}

impl PgErrorInput {
    pub fn sqlstate(code: &str) -> Option<Self> {
        let bytes: [u8; 5] = code.as_bytes().try_into().ok()?;
        if !bytes.iter().all(u8::is_ascii_alphanumeric) {
            return None;
        }
        Some(Self::SqlState(bytes))
    }

    const fn into_detail(self) -> EvidenceDetail {
        match self {
            Self::Transport => EvidenceDetail::Transport,
            Self::SqlState(code) => EvidenceDetail::SqlState(code),
            Self::Check(check) => EvidenceDetail::Check(check),
        }
    }
}

/// Input to the pure Kafka `kafka_outage` and `classify_kafka` functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KafkaErrorInput {
    Transport,
    BrokerCode(i16),
    HttpStatus(u16),
    Check(RtdbCheck),
}

impl KafkaErrorInput {
    const fn into_detail(self) -> EvidenceDetail {
        match self {
            Self::Transport => EvidenceDetail::Transport,
            Self::BrokerCode(code) => EvidenceDetail::KafkaErrorCode(code),
            Self::HttpStatus(status) => EvidenceDetail::HttpStatus(status),
            Self::Check(check) => EvidenceDetail::Check(check),
        }
    }
}

/// Sealed binding-scoped source fault (Pass F §2, §3.1, X12–X12'''''', Amendment 9).
/// Every variant except `Refused` carries `Evidence` (closed site + parsed code/check, no message
/// text). `Transient` carries no cause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceFault {
    Transient(Evidence),
    Misconfigured(Evidence),
    Unauthorized(Evidence),
    MissingResource(Evidence),
    UpstreamBehind(Evidence),
    UpstreamChanged(Evidence),
    Protocol(Evidence),
    Refused(Refusal),
}

impl SourceFault {
    pub const fn is_transient(&self) -> bool {
        matches!(self, Self::Transient(_))
    }

    pub const fn code(&self) -> &'static str {
        match self {
            Self::Transient(_) => "rtdb/source-transient",
            Self::Misconfigured(_) => "rtdb/source-misconfigured",
            Self::Unauthorized(_) => "rtdb/source-unauthorized",
            Self::MissingResource(_) => "rtdb/source-missing-resource",
            Self::UpstreamBehind(_) => "rtdb/source-behind-upstream",
            Self::UpstreamChanged(_) => "rtdb/source-upstream-changed",
            Self::Protocol(_) => "rtdb/source-protocol",
            Self::Refused(r) => r.code.as_code(),
        }
    }

    pub const fn evidence(&self) -> Option<Evidence> {
        match self {
            Self::Transient(ev)
            | Self::Misconfigured(ev)
            | Self::Unauthorized(ev)
            | Self::MissingResource(ev)
            | Self::UpstreamBehind(ev)
            | Self::UpstreamChanged(ev)
            | Self::Protocol(ev) => Some(*ev),
            Self::Refused(_) => None,
        }
    }

    /// Amendment 9 apply status: upstream read/decode/config faults before write submission are
    /// `NotApplied`; interrupted/ambiguous transient faults may be `MayHaveApplied` when reported
    /// from an uncertain write path (for upstream read faults it is `NotApplied`).
    pub const fn apply_status(&self) -> ApplyStatus {
        match self {
            Self::Refused(r) => r.apply_status,
            _ => ApplyStatus::NotApplied,
        }
    }

    /// Converts every non-transient binding fault into its durable [`HaltedReason`]; returns
    /// `None` for `Transient` (which retries and never halts).
    pub fn into_halted_reason(self) -> Option<HaltedReason> {
        match self {
            Self::Transient(_) => None,
            Self::Misconfigured(ev) => Some(HaltedReason::Misconfigured(ev)),
            Self::Unauthorized(ev) => Some(HaltedReason::Unauthorized(ev)),
            Self::MissingResource(ev) => Some(HaltedReason::MissingResource(ev)),
            Self::UpstreamBehind(ev) => Some(HaltedReason::UpstreamBehind(ev)),
            Self::UpstreamChanged(ev) => Some(HaltedReason::UpstreamChanged(ev)),
            Self::Protocol(ev) => Some(HaltedReason::Protocol(ev)),
            Self::Refused(refusal) => Some(HaltedReason::Refused(refusal.to_summary())),
        }
    }
}

impl fmt::Display for SourceFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(r) => write!(f, "{r}"),
            other => {
                let ev = other.evidence().expect("non-Refused carries Evidence");
                write!(f, "{} [{ev}]", other.code())
            }
        }
    }
}

impl std::error::Error for SourceFault {}

/// Pure Postgres upstream-unavailability predicate shared by [`classify_pg`] and the Postgres
/// probe (Pass F X12''', X12'''', X12-o).
///
/// Exact members:
/// - `Transport`
/// - Class `08` (Connection Exception)
/// - Class `53` (Insufficient Resources, including `53300` and `53400`)
/// - `57P01` (`admin_shutdown`), `57P02` (`crash_shutdown`), `57P03` (`cannot_connect_now`)
/// - `40001` (`serialization_failure`), `40P01` (`deadlock_detected`)
pub fn pg_outage(site: PgSite, input: PgErrorInput) -> Option<UpstreamOutage> {
    let cause = match input {
        PgErrorInput::Transport => PgOutage::Transport,
        PgErrorInput::SqlState(code) => {
            if let Some(c08) = PgClass08::parse(&code) {
                PgOutage::Connection(c08)
            } else if let Some(c53) = PgClass53::parse(&code) {
                PgOutage::InsufficientResources(c53)
            } else {
                match &code {
                    b"57P01" => PgOutage::AdminShutdown,
                    b"57P02" => PgOutage::CrashShutdown,
                    b"57P03" => PgOutage::CannotConnectNow,
                    b"40001" => PgOutage::SerializationFailure,
                    b"40P01" => PgOutage::DeadlockDetected,
                    _ => return None,
                }
            }
        }
        PgErrorInput::Check(_) => return None,
    };
    Some(UpstreamOutage::Postgres { site, cause })
}

/// Pure per-site Postgres fault classifier (Pass F X12, X12', X12'', X12''', X12'''', X12'''''').
///
/// Every non-transient fault comes ONLY from an explicit `(site, code)` row below. Every other
/// `(site, code)` — including `58P01` at `ReplicationStream`, `42P01` at `Catalog`/`Snapshot`,
/// `XX000` anywhere, and `42601` outside `SlotCreate` — defaults to `SourceFault::Transient`.
pub fn classify_pg(site: PgSite, input: PgErrorInput, is_cursor_binding: bool) -> SourceFault {
    if let Some(outage) = pg_outage(site, input) {
        return SourceFault::Transient(outage.into());
    }
    let ev = Evidence::pg(site, input.into_detail());
    match (site, input) {
        // Lease slot contention is ALWAYS Transient (X12).
        (
            PgSite::SlotCreate | PgSite::SlotStartReplication | PgSite::SlotPeek | PgSite::SlotDrop,
            PgErrorInput::SqlState(code),
        ) if &code == b"55006" => SourceFault::Transient(ev),
        (PgSite::SlotCreate, PgErrorInput::SqlState(code)) if &code == b"42710" => {
            SourceFault::Transient(ev)
        }

        // Authorization: 42501 at EVERY Postgres site (X12''''), and class 28 at Session.
        (_, PgErrorInput::SqlState(code)) if &code == b"42501" => SourceFault::Unauthorized(ev),
        (PgSite::Session, PgErrorInput::SqlState(code)) if &code[..2] == b"28" => {
            SourceFault::Unauthorized(ev)
        }

        // MissingResource: 42704 at start replication of a cursor binding, or at publication catalog read.
        (PgSite::SlotStartReplication, PgErrorInput::SqlState(code))
            if &code == b"42704" && is_cursor_binding =>
        {
            SourceFault::MissingResource(ev)
        }
        (PgSite::Catalog, PgErrorInput::SqlState(code)) if &code == b"42704" => {
            SourceFault::MissingResource(ev)
        }

        // UpstreamBehind: 55000 at start replication (invalidated slot).
        // NOTE (X12''''''): 58P01 at ReplicationStream deliberately has NO row and falls through to Transient.
        (PgSite::SlotStartReplication, PgErrorInput::SqlState(code)) if &code == b"55000" => {
            SourceFault::UpstreamBehind(ev)
        }

        // Misconfigured: 55000, 42601, 0A000 at slot creation (PG < 17, standby, non-logical WAL).
        (PgSite::SlotCreate, PgErrorInput::SqlState(code))
            if matches!(&code, b"55000" | b"42601" | b"0A000") =>
        {
            SourceFault::Misconfigured(ev)
        }

        // RTDB-side checks.
        (_, PgErrorInput::Check(RtdbCheck::UpstreamIdChanged)) => SourceFault::UpstreamChanged(ev),
        (_, PgErrorInput::Check(RtdbCheck::CursorBelowConfirmedFlush)) => {
            SourceFault::UpstreamBehind(ev)
        }
        (
            _,
            PgErrorInput::Check(
                RtdbCheck::TupleRelationWidthMismatch | RtdbCheck::InvalidWireFrame,
            ),
        ) => SourceFault::Protocol(ev),
        (
            _,
            PgErrorInput::Check(
                RtdbCheck::InvalidSettings
                | RtdbCheck::MissingCredential
                | RtdbCheck::InvalidCredential
                | RtdbCheck::EgressDenied
                | RtdbCheck::TlsRequiredForPassword,
            ),
        ) => SourceFault::Misconfigured(ev),

        // Default: every unnamed (site, code) is Transient (X12').
        _ => SourceFault::Transient(ev),
    }
}

/// Pure Kafka upstream-unavailability predicate shared by [`classify_kafka`] and the Kafka probe
/// (Pass F X12''', X12'''', X12-o).
///
/// Exact members:
/// - `Transport`
/// - `REQUEST_TIMED_OUT` (7)
/// - `NETWORK_EXCEPTION` (13)
/// - `BROKER_NOT_AVAILABLE` (8)
/// - `LEADER_NOT_AVAILABLE` (5)
/// - `NOT_LEADER_OR_FOLLOWER` (6)
/// - `KAFKA_STORAGE_ERROR` (56)
pub fn kafka_outage(site: KafkaSite, input: KafkaErrorInput) -> Option<UpstreamOutage> {
    let cause = match input {
        KafkaErrorInput::Transport => KafkaOutage::Transport,
        KafkaErrorInput::BrokerCode(code) => match code {
            7 => KafkaOutage::RequestTimedOut,
            13 => KafkaOutage::NetworkException,
            8 => KafkaOutage::BrokerNotAvailable,
            5 => KafkaOutage::LeaderNotAvailable,
            6 => KafkaOutage::NotLeaderOrFollower,
            56 => KafkaOutage::KafkaStorageError,
            _ => return None,
        },
        KafkaErrorInput::HttpStatus(_) | KafkaErrorInput::Check(_) => return None,
    };
    Some(UpstreamOutage::Kafka { site, cause })
}

/// Pure per-site Kafka fault classifier (Pass F X12', X12'', X12''', X12'''').
/// Never consults the Kafka protocol table's `retriable` flag.
pub fn classify_kafka(site: KafkaSite, input: KafkaErrorInput) -> SourceFault {
    if let Some(outage) = kafka_outage(site, input) {
        return SourceFault::Transient(outage.into());
    }
    let ev = Evidence::kafka(site, input.into_detail());
    match (site, input) {
        // Authorization rows (X12'', X12''', X12'''').
        (KafkaSite::Sasl, KafkaErrorInput::BrokerCode(58)) => SourceFault::Unauthorized(ev),
        (
            KafkaSite::Metadata | KafkaSite::ListOffsets | KafkaSite::Fetch,
            KafkaErrorInput::BrokerCode(29 | 31),
        ) => SourceFault::Unauthorized(ev),
        (KafkaSite::RegistryFetch, KafkaErrorInput::HttpStatus(401 | 403)) => {
            SourceFault::Unauthorized(ev)
        }

        // UpstreamBehind: OFFSET_OUT_OF_RANGE (1) at Fetch or ListOffsets, or retained low > seek target.
        (KafkaSite::Fetch | KafkaSite::ListOffsets, KafkaErrorInput::BrokerCode(1)) => {
            SourceFault::UpstreamBehind(ev)
        }
        (_, KafkaErrorInput::Check(RtdbCheck::RetainedLowAboveSeekTarget)) => {
            SourceFault::UpstreamBehind(ev)
        }

        // UpstreamChanged: changed topic id at Metadata.
        (KafkaSite::Metadata, KafkaErrorInput::Check(RtdbCheck::UpstreamIdChanged)) => {
            SourceFault::UpstreamChanged(ev)
        }

        // MissingResource: unknown topic at Metadata (UNKNOWN_TOPIC_OR_PARTITION = 3 or explicit check).
        (KafkaSite::Metadata, KafkaErrorInput::Check(RtdbCheck::TopicNotFound)) => {
            SourceFault::MissingResource(ev)
        }

        // Protocol: negative Kafka offset/partition or invalid wire frame.
        (
            _,
            KafkaErrorInput::Check(
                RtdbCheck::NegativeKafkaOffset
                | RtdbCheck::NegativeKafkaPartition
                | RtdbCheck::InvalidWireFrame,
            ),
        ) => SourceFault::Protocol(ev),

        // Misconfigured: invalid settings/credential/egress/TLS.
        (
            _,
            KafkaErrorInput::Check(
                RtdbCheck::InvalidSettings
                | RtdbCheck::MissingCredential
                | RtdbCheck::InvalidCredential
                | RtdbCheck::EgressDenied
                | RtdbCheck::TlsRequiredForPassword,
            ),
        ) => SourceFault::Misconfigured(ev),

        // No row -> Transient (including UNSUPPORTED_VERSION = 35 and NoCommonApiVersion at ApiVersions, X12'').
        _ => SourceFault::Transient(ev),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql(code: &str) -> PgErrorInput {
        PgErrorInput::sqlstate(code).unwrap()
    }

    #[test]
    fn postgres_classification_obeys_all_x12_amendments() {
        // Lease contention (X12): 55006 at all 4 slot sites, 42710 at SlotCreate, 53300/53400.
        for site in [
            PgSite::SlotCreate,
            PgSite::SlotStartReplication,
            PgSite::SlotPeek,
            PgSite::SlotDrop,
        ] {
            assert!(classify_pg(site, sql("55006"), true).is_transient());
        }
        assert!(classify_pg(PgSite::SlotCreate, sql("42710"), false).is_transient());
        assert!(classify_pg(PgSite::SlotCreate, sql("53400"), false).is_transient());
        assert!(classify_pg(PgSite::Session, sql("53300"), false).is_transient());

        // 42501 is Unauthorized at EVERY Postgres site (X12'''').
        for site in [
            PgSite::Session,
            PgSite::Catalog,
            PgSite::Snapshot,
            PgSite::SlotCreate,
            PgSite::SlotStartReplication,
            PgSite::SlotPeek,
            PgSite::SlotDrop,
            PgSite::ReplicationStream,
        ] {
            assert!(
                matches!(classify_pg(site, sql("42501"), true), SourceFault::Unauthorized(_)),
                "42501 must be Unauthorized at {site:?}"
            );
            // Probe outage predicate must NOT classify 42501 as an outage!
            assert!(pg_outage(site, sql("42501")).is_none());
        }

        // 58P01 on ReplicationStream has NO row and is Transient (X12'''''').
        let wal_missing = classify_pg(PgSite::ReplicationStream, sql("58P01"), true);
        assert!(wal_missing.is_transient());
        assert_eq!(
            wal_missing.evidence(),
            Some(Evidence::pg(PgSite::ReplicationStream, EvidenceDetail::SqlState(*b"58P01")))
        );

        // 55000 at SlotStartReplication is UpstreamBehind; at SlotCreate is Misconfigured (X12').
        assert!(matches!(
            classify_pg(PgSite::SlotStartReplication, sql("55000"), true),
            SourceFault::UpstreamBehind(_)
        ));
        assert!(matches!(
            classify_pg(PgSite::SlotCreate, sql("55000"), false),
            SourceFault::Misconfigured(_)
        ));
        assert!(matches!(
            classify_pg(PgSite::SlotCreate, sql("42601"), false),
            SourceFault::Misconfigured(_)
        ));
        assert!(matches!(
            classify_pg(PgSite::SlotCreate, sql("0A000"), false),
            SourceFault::Misconfigured(_)
        ));
        // 42601 outside SlotCreate, 42P01 at Catalog/Snapshot, XX000 anywhere -> Transient (X12').
        assert!(classify_pg(PgSite::Catalog, sql("42601"), true).is_transient());
        assert!(classify_pg(PgSite::Catalog, sql("42P01"), true).is_transient());
        assert!(classify_pg(PgSite::Snapshot, sql("42P01"), true).is_transient());
        assert!(classify_pg(PgSite::ReplicationStream, sql("XX000"), true).is_transient());

        // 42704 at SlotStartReplication (cursor binding) and Catalog -> MissingResource.
        assert!(matches!(
            classify_pg(PgSite::SlotStartReplication, sql("42704"), true),
            SourceFault::MissingResource(_)
        ));
        assert!(matches!(
            classify_pg(PgSite::Catalog, sql("42704"), false),
            SourceFault::MissingResource(_)
        ));
        // Outage predicate members convert totally into Evidence.
        let outage = pg_outage(PgSite::SlotPeek, sql("08006")).unwrap();
        assert_eq!(
            Evidence::from(outage),
            Evidence::pg(PgSite::SlotPeek, EvidenceDetail::SqlState(*b"08006"))
        );
    }

    #[test]
    fn kafka_classification_and_outage_predicate_obey_all_x12_amendments() {
        // Outage predicate includes KAFKA_STORAGE_ERROR (56) (X12'''').
        for code in [5, 6, 7, 8, 13, 56] {
            let outage = kafka_outage(KafkaSite::ListOffsets, KafkaErrorInput::BrokerCode(code)).unwrap();
            assert_eq!(
                Evidence::from(outage),
                Evidence::kafka(KafkaSite::ListOffsets, EvidenceDetail::KafkaErrorCode(code))
            );
            assert!(classify_kafka(KafkaSite::Fetch, KafkaErrorInput::BrokerCode(code)).is_transient());
        }

        // Authorization: SASL 58, Topic/Cluster auth 29/31 at Metadata/ListOffsets/Fetch, HTTP 401/403 at RegistryFetch.
        assert!(matches!(
            classify_kafka(KafkaSite::Sasl, KafkaErrorInput::BrokerCode(58)),
            SourceFault::Unauthorized(_)
        ));
        for site in [KafkaSite::Metadata, KafkaSite::ListOffsets, KafkaSite::Fetch] {
            assert!(matches!(
                classify_kafka(site, KafkaErrorInput::BrokerCode(29)),
                SourceFault::Unauthorized(_)
            ));
            assert!(matches!(
                classify_kafka(site, KafkaErrorInput::BrokerCode(31)),
                SourceFault::Unauthorized(_)
            ));
        }
        assert!(matches!(
            classify_kafka(KafkaSite::RegistryFetch, KafkaErrorInput::HttpStatus(401)),
            SourceFault::Unauthorized(_)
        ));
        assert!(matches!(
            classify_kafka(KafkaSite::RegistryFetch, KafkaErrorInput::HttpStatus(403)),
            SourceFault::Unauthorized(_)
        ));

        // OFFSET_OUT_OF_RANGE at Fetch/ListOffsets -> UpstreamBehind.
        assert!(matches!(
            classify_kafka(KafkaSite::Fetch, KafkaErrorInput::BrokerCode(1)),
            SourceFault::UpstreamBehind(_)
        ));
        assert!(matches!(
            classify_kafka(KafkaSite::ListOffsets, KafkaErrorInput::BrokerCode(1)),
            SourceFault::UpstreamBehind(_)
        ));

        // UNSUPPORTED_VERSION (35) and NoCommonApiVersion -> Transient (X12', X12'').
        assert!(classify_kafka(KafkaSite::ApiVersions, KafkaErrorInput::BrokerCode(35)).is_transient());
        assert!(
            classify_kafka(
                KafkaSite::ApiVersions,
                KafkaErrorInput::Check(RtdbCheck::NoCommonApiVersion)
            )
            .is_transient()
        );
    }
}
