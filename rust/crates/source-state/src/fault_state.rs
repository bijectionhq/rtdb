use std::fmt;

use serde::{Deserialize, Serialize};

use crate::Position;
use rtdb_value::error::{Code, IncorrectKind, Kind};

/// Whether a refused or failed source operation was guaranteed not to have applied
/// or may have applied (binding Amendment 9, DEVIATIONS.md item 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ApplyStatus {
    NotApplied,
    MayHaveApplied,
}

/// Closed typed Postgres operation sites (Pass F X12, X12', X12'''').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgSite {
    Session,
    Catalog,
    Snapshot,
    SlotCreate,
    SlotStartReplication,
    SlotPeek,
    SlotDrop,
    ReplicationStream,
}

impl PgSite {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Session => "pg.session",
            Self::Catalog => "pg.catalog",
            Self::Snapshot => "pg.snapshot",
            Self::SlotCreate => "pg.slot_create",
            Self::SlotStartReplication => "pg.slot_start_replication",
            Self::SlotPeek => "pg.slot_peek",
            Self::SlotDrop => "pg.slot_drop",
            Self::ReplicationStream => "pg.replication_stream",
        }
    }
}

/// Closed typed Kafka operation sites (Pass F X12', X12'', X12''', X12'''').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaSite {
    ApiVersions,
    Sasl,
    Metadata,
    ListOffsets,
    Fetch,
    RegistryFetch,
}

impl KafkaSite {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ApiVersions => "kafka.api_versions",
            Self::Sasl => "kafka.sasl",
            Self::Metadata => "kafka.metadata",
            Self::ListOffsets => "kafka.list_offsets",
            Self::Fetch => "kafka.fetch",
            Self::RegistryFetch => "kafka.registry_fetch",
        }
    }
}

/// Closed sum of all upstream operation sites across kinds (Pass F X12', X12'').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum FaultSite {
    Postgres(PgSite),
    Kafka(KafkaSite),
}

impl fmt::Display for FaultSite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Postgres(site) => f.write_str(site.as_str()),
            Self::Kafka(site) => f.write_str(site.as_str()),
        }
    }
}

/// Closed RTDB-side checks that produce a fault when no upstream error code was reported (X12'').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RtdbCheck {
    UpstreamIdChanged,
    NegativeKafkaOffset,
    NegativeKafkaPartition,
    TupleRelationWidthMismatch,
    NoCommonApiVersion,
    InvalidWireFrame,
    FrontierUnfixed,
    CrossUpstreamPosition,
    InvalidSettings,
    MissingCredential,
    InvalidCredential,
    EgressDenied,
    TlsRequiredForPassword,
    CursorBelowConfirmedFlush,
    RetainedLowAboveSeekTarget,
    TopicNotFound,
}

/// Structured evidence detail carrying no free-form upstream message text (Pass F X12'').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EvidenceDetail {
    SqlState([u8; 5]),
    KafkaErrorCode(i16),
    HttpStatus(u16),
    Transport,
    Check(RtdbCheck),
}

impl EvidenceDetail {
    pub fn sqlstate(code: &str) -> Option<Self> {
        let bytes = code.as_bytes();
        let arr: [u8; 5] = bytes.try_into().ok()?;
        if !arr.iter().all(|b| b.is_ascii_alphanumeric()) {
            return None;
        }
        Some(Self::SqlState(arr))
    }
}

impl fmt::Display for EvidenceDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SqlState(bytes) => {
                let s = std::str::from_utf8(bytes).unwrap_or("?????");
                write!(f, "sqlstate:{s}")
            }
            Self::KafkaErrorCode(code) => write!(f, "kafka:{code}"),
            Self::HttpStatus(status) => write!(f, "http:{status}"),
            Self::Transport => f.write_str("transport"),
            Self::Check(check) => write!(f, "check:{check:?}"),
        }
    }
}

/// Typed evidence carried inside every non-`Refused` `SourceFault` and folded `Halted` (X12'').
/// Contains the closed typed site and the parsed upstream code or RTDB-side check, with NO message
/// text. Status, incidents and folded halts show it; nothing matches on it for control flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Evidence {
    pub site: FaultSite,
    pub detail: EvidenceDetail,
}

impl Evidence {
    pub const fn pg(site: PgSite, detail: EvidenceDetail) -> Self {
        Self { site: FaultSite::Postgres(site), detail }
    }

    pub const fn kafka(site: KafkaSite, detail: EvidenceDetail) -> Self {
        Self { site: FaultSite::Kafka(site), detail }
    }
}

impl fmt::Display for Evidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.site, self.detail)
    }
}

/// Closed refusal codes in the single `rtdb/source` code family (Pass F §3.3, I10-28, Amendment 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalCode {
    Overflow,
    PrecisionLoss,
    InvalidUtf8,
    InvalidCharset,
    InvalidTimestamp,
    InvalidDecimal,
    InvalidDefault,
    UnmappedType,
    MissingId,
    MissingTimestamp,
    SchemaMismatch,
    CastFailed,
    InvalidField,
    NullNotAllowed,
    SizeLimitExceeded,
}

impl RefusalCode {
    pub const fn as_code(self) -> &'static str {
        match self {
            Self::Overflow => "rtdb/source-overflow",
            Self::PrecisionLoss => "rtdb/source-precision-loss",
            Self::InvalidUtf8 => "rtdb/source-invalid-utf8",
            Self::InvalidCharset => "rtdb/source-invalid-charset",
            Self::InvalidTimestamp => "rtdb/source-invalid-timestamp",
            Self::InvalidDecimal => "rtdb/source-invalid-decimal",
            Self::InvalidDefault => "rtdb/source-invalid-default",
            Self::UnmappedType => "rtdb/source-unmapped-type",
            Self::MissingId => "rtdb/source-missing-id",
            Self::MissingTimestamp => "rtdb/source-missing-timestamp",
            Self::SchemaMismatch => "rtdb/source-schema-mismatch",
            Self::CastFailed => "rtdb/source-cast-failed",
            Self::InvalidField => "rtdb/source-invalid-field",
            Self::NullNotAllowed => "rtdb/source-null-not-allowed",
            Self::SizeLimitExceeded => "rtdb/source-size-limit",
        }
    }

    /// The code a refusal is raised with as an anomaly: its text, bound to `Incorrect` at declaration.
    pub const fn anomaly_code(self) -> Code {
        Code::new(self.as_code(), Kind::Incorrect(IncorrectKind::Invalid))
    }
}

impl fmt::Display for RefusalCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_code())
    }
}

/// Payload-free persisted summary of a value-admission refusal folded in `Halted(Refused(..))`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefusalSummary {
    pub code: RefusalCode,
    pub position: Option<Position>,
    pub field_path: Vec<String>,
    pub upstream_type: Option<String>,
    pub apply_status: ApplyStatus,
}

/// Durable binding-intrinsic halt reason folded into `BindingState::Halted` (Pass F §3.1, X12'').
/// `Transient` is unrepresentable here: transient faults retry and never fold a halt.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum HaltedReason {
    Misconfigured(Evidence),
    Unauthorized(Evidence),
    MissingResource(Evidence),
    UpstreamBehind(Evidence),
    UpstreamChanged(Evidence),
    Protocol(Evidence),
    Refused(RefusalSummary),
}

impl HaltedReason {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Misconfigured(_) => "rtdb/source-misconfigured",
            Self::Unauthorized(_) => "rtdb/source-unauthorized",
            Self::MissingResource(_) => "rtdb/source-missing-resource",
            Self::UpstreamBehind(_) => "rtdb/source-behind-upstream",
            Self::UpstreamChanged(_) => "rtdb/source-upstream-changed",
            Self::Protocol(_) => "rtdb/source-protocol",
            Self::Refused(refusal) => refusal.code.as_code(),
        }
    }

    pub const fn evidence(&self) -> Option<Evidence> {
        match self {
            Self::Misconfigured(ev)
            | Self::Unauthorized(ev)
            | Self::MissingResource(ev)
            | Self::UpstreamBehind(ev)
            | Self::UpstreamChanged(ev)
            | Self::Protocol(ev) => Some(*ev),
            Self::Refused(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_parses_five_char_sqlstates_and_carries_no_free_text() {
        let ev = Evidence::pg(PgSite::SlotStartReplication, EvidenceDetail::sqlstate("55000").unwrap());
        assert_eq!(ev.to_string(), "pg.slot_start_replication(sqlstate:55000)");
        assert!(EvidenceDetail::sqlstate("5500").is_none());
        assert!(EvidenceDetail::sqlstate("55000!").is_none());
        let halt = HaltedReason::UpstreamBehind(ev);
        assert_eq!(halt.code(), "rtdb/source-behind-upstream");
        assert_eq!(halt.evidence(), Some(ev));
    }
}
