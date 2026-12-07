use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt};

pub type Result<T> = std::result::Result<T, Anomaly>;

/// The dimension of the one overload class a tenant sees, `rtdb/overloaded-<dimension>` (Logkeeper endgame SPEC
/// §11.1). An overload is refused before any effect and charges nothing, so the caller may retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OverloadCause {
    /// The node's awake-state accounting (awake databases, their resident tables and read memory) is full.
    AwakeState,
    /// The node has its limit of activations in flight.
    WakesInFlight,
    /// The fork count or fork scope is at its limit.
    Forks,
    Connections,
    ShareStreams,
    ShareBytes,
    /// The database's unpublished bytes (`U`) are full.
    UnpublishedBytes,
    /// A table's level-0 backlog is full.
    CompactionBacklog,
    IoLane,
    /// The erase admission the database serves at once is full.
    Erase,
    /// The database's quota of pins is full.
    Pins,
}

impl OverloadCause {
    pub const ALL: [Self; 11] = [Self::AwakeState, Self::WakesInFlight, Self::Forks, Self::Connections, Self::ShareStreams,
        Self::ShareBytes, Self::UnpublishedBytes, Self::CompactionBacklog, Self::IoLane, Self::Erase, Self::Pins];

    /// The dimension's kebab-case name, as the activation verdict and the code carry it.
    pub const fn dimension(self) -> &'static str {
        match self {
            Self::AwakeState => "awake-state",
            Self::WakesInFlight => "wakes-in-flight",
            Self::Forks => "forks",
            Self::Connections => "connections",
            Self::ShareStreams => "share-streams",
            Self::ShareBytes => "share-bytes",
            Self::UnpublishedBytes => "unpublished-bytes",
            Self::CompactionBacklog => "compaction-backlog",
            Self::IoLane => "io-lane",
            Self::Erase => "erase",
            Self::Pins => "pins",
        }
    }

    pub const fn code(self) -> &'static str {
        match self {
            Self::AwakeState => "rtdb/overloaded-awake-state",
            Self::WakesInFlight => "rtdb/overloaded-wakes-in-flight",
            Self::Forks => "rtdb/overloaded-forks",
            Self::Connections => "rtdb/overloaded-connections",
            Self::ShareStreams => "rtdb/overloaded-share-streams",
            Self::ShareBytes => "rtdb/overloaded-share-bytes",
            Self::UnpublishedBytes => "rtdb/overloaded-unpublished-bytes",
            Self::CompactionBacklog => "rtdb/overloaded-compaction-backlog",
            Self::IoLane => "rtdb/overloaded-io-lane",
            Self::Erase => "rtdb/overloaded-erase",
            Self::Pins => "rtdb/overloaded-pins",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.code() == code)
    }

    pub fn from_dimension(dimension: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.dimension() == dimension)
    }
}

/// The code of the refusal that says the named database or database id no longer exists here: the caller
/// re-resolves the name (Logkeeper endgame SPEC §9.2 `Gone`).
pub const GONE: &str = "rtdb/gone";

/// The database's head cut does not match the caller's expected head.
pub const HEAD_MOVED: &str = "rtdb/head-moved";

/// An adapter submission's writer binding was superseded before its append; the `epoch` context names the current
/// writer epoch, when this database holds one.
pub const ADAPTER_FENCED: &str = "rtdb.adapter/fenced";

/// A call named a different writer epoch from the current scope.
pub const WRITER_EPOCH_STALE: &str = "rtdb/writer-epoch-stale";

/// The database is suspended: it admits no commit, and no call bound to a writer epoch, until a resume. The context
/// names the suspended scope (`database` in hex, `writer-epoch`) and, once the suspension is decided, its fence cut
/// (`fence-position`, `fence-time`).
pub const SUSPENDED: &str = "rtdb/suspended";

/// A writer equivocated and the database is awaiting operator resolution.
pub const WRITER_QUARANTINED: &str = "rtdb/writer-quarantined";

/// A terminal decision is waiting for evidence of its cut.
pub const TERMINAL_UNSEALED: &str = "rtdb/terminal-unsealed";

/// The table is not defined in the database.
pub const UNKNOWN_TABLE: &str = "rtdb/unknown-table";

/// An erase names a table that is not declared erasable.
pub const NOT_ERASABLE: &str = "rtdb/not-erasable";

/// An erase predicate has no ranges, or a range whose end is not above its start.
pub const INVALID_PREDICATE: &str = "rtdb/invalid-predicate";

/// A retry key whose request was answered once, but whose receipt is no longer retained: the request is not run again.
pub const KEY_EXPIRED: &str = "rtdb/idempotency-key-expired";

/// A family-wide erase from a database other than its lineage root.
pub const ERASE_FAMILY_FORBIDDEN: &str = "rtdb/erase-family-forbidden";

pub const REPLICA_BEHIND: &str = "rtdb.node/replica-behind";

/// The code a placed node refuses a command with when it no longer holds the command's database.
pub const NOT_HELD: &str = "rtdb.node/database-not-held";

/// A read below the history window its database retains.
pub const HISTORY_WINDOW: &str = "rtdb/history-window";

/// An adapter point read named a position below the published history floor.
pub const CUT_RETIRED: &str = "rtdb.adapter/cut-retired";

/// An adapter cut has no committed frame in this database's log and cannot acquire an Exact seal.
pub const CUT_UNSEALABLE: &str = "rtdb.adapter/cut-unsealable";

/// A read, change feed or fork named a position strictly inside `(cap, marker)` of an in-place restore.
pub const CUT_UNDONE: &str = "rtdb.adapter/cut-undone";

/// A pin's expiry is absent or beyond the history window.
pub const PIN_OUT_OF_WINDOW: &str = "rtdb/pin-out-of-window";

/// A pin's name is held at another time, or a feed hold's id names a hold from another cursor.
pub const PIN_CONFLICT: &str = "rtdb/pin-conflict";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AnomalyCategory {
    Incorrect,
    Unsupported,
    NotFound,
    Forbidden,
    Conflict,
    Busy,
    Unavailable,
    Interrupted,
    Fault,
}

/// What went wrong, for the anomalies a caller acts on by what happened rather than by whose fault it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AnomalyKind {
    /// A memory budget, byte limit or allocator had no room for the work.
    ResourceExhausted,
    /// The work outgrew a limit the operator configured, such as the query spill cap.
    ConfigurationLimitExceeded,
    /// The work outgrew a fixed limit of the implementation, such as the size a compiled pattern may reach.
    ProgramLimitExceeded,
    /// A number did not fit the type it was to be stored or sent as.
    NumericValueOutOfRange,
    /// A table name resolved to no table.
    TableNotFound,
    /// A transaction conflicted with data that changed under it: a failed `ASSERT`, or a write fenced by another work's grant.
    OptimisticConflict,
    /// The object store holds no object under the key, as when a read reaches a file collected after its block left the retention window.
    MissingObject,
    /// A stored object could not be decoded as the artefact it should hold.
    CorruptObject,
    /// An index build was handed rows outside the order it requires.
    InputOutOfOrder,
    /// A construct the vendor SQL parser admits but XTDB's grammar has no production for.
    GrammarRejected,
    /// A read asked for a basis this node has not applied yet.
    BasisAhead,
    /// A read asked for a basis this database never had, or one from another database id.
    UnknownBasis,
    /// This node is not the database's writer, so a write must go to the node that does.
    NoWriter,
    /// A read's lease or plaintext delivery grant expired before its answer was delivered.
    ReadExpired,
    InvalidEntityId,
}

impl AnomalyKind {
    /// The kind of an anomaly read from a format that carries only its code, such as XTDB's Transit errors.
    /// Every code listed here is raised only with its kind, so the code alone recovers it.
    pub fn from_wire_code(code: &str) -> Option<Self> {
        match code {
            "rtdb/memory-budget-exceeded" | "rtdb.storage/memory-limit"
            | "rtdb/allocation-failed" | "rtdb.expr/allocation-failed" => Some(Self::ResourceExhausted),
            "rtdb.query/spill-limit" | "rtdb.storage/message-too-large" | "rtdb.auth/response-too-large" => Some(Self::ConfigurationLimitExceeded),
            "rtdb.expr/regex-limit" | "rtdb.expr/regex-host-limit" | "rtdb.query/sort-size" | "rtdb.query/shared-plan-size"
            | "rtdb.sql/allocation-size" | "rtdb.sql/token-array-size" | "rtdb.sql/split-size" | "rtdb.sql/control-size" | "rtdb.sql/batch-size"
            | "rtdb/list-offset-overflow" | "rtdb/union-offset-overflow" | "rtdb/allocation-overflow" | "rtdb/decimal-width"
            | "rtdb.query/expression-size" | "rtdb.query/parameter-size" | "rtdb.expr/allocation-size" | "rtdb.flight-sql/lease-size"
            | "rtdb.index/schema-size" | "rtdb.index/snapshot-size" | "rtdb.metrics/allocation-overflow" | "rtdb.metrics/export-size"
            | "rtdb.metrics/render-limit" | "rtdb.multi/assertion-family-size" | "rtdb.multi/assertion-size" | "rtdb.multi/replay-broker-size"
            | "rtdb.node/preparation-size"
            | "rtdb.owned/replica-inline-bound"
            | "rtdb.pgwire/history-label-bound" | "rtdb.plan/aggregate-size" | "rtdb.plan/catalog-size" | "rtdb.plan/qualifier-size"
            | "rtdb.plan/regex-metadata-size" | "rtdb.plan/settings-size" | "rtdb.temporal/ceiling-size" | "rtdb.temporal/history-row-size"
            | "rtdb.tx/allocation-overflow" | "rtdb.types/clojure-index-size" | "rtdb.types/java-text-size" | "rtdb/allocation-bound"
            | "rtdb/classic-projection-size" | "rtdb/column-size" | "rtdb/decision-clock-record-size" | "rtdb/log-record-too-large"
            | "rtdb/reservation-size" | "rtdb/run-end-overflow" | "rtdb/run-end-selection-width" | "rtdb/trie-row-overflow" | "rtdb/trie-size"
            | "rtdb/type-size" | "rtdb/value-size-overflow" => Some(Self::ProgramLimitExceeded),
            "rtdb/decimal-precision" | "rtdb.pgwire/integer-out-of-range" | "rtdb/time-overflow" => Some(Self::NumericValueOutOfRange),
            "xtdb/table-not-found" => Some(Self::TableNotFound),
            "xtdb/assert-failed" | "rtdb.owned/footprint-grant-fenced" => Some(Self::OptimisticConflict),
            "rtdb.storage/missing-object" => Some(Self::MissingObject),
            "rtdb.vector/corrupt-generation" => Some(Self::CorruptObject),
            "rtdb.search/input-order" => Some(Self::InputOutOfOrder),
            "rtdb/basis-ahead" => Some(Self::BasisAhead),
            "rtdb/unknown-basis" => Some(Self::UnknownBasis),
            "rtdb/no-writer" => Some(Self::NoWriter),
            "rtdb.storage/read-lease-expired" | "rtdb.storage/plaintext-delivery-expired" => Some(Self::ReadExpired),
            "xtdb/invalid-id" => Some(Self::InvalidEntityId),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Anomaly {
    pub category: AnomalyCategory,
    pub code: String,
    pub message: Option<String>,
    #[serde(with = "context")]
    pub context: BTreeMap<String, Value>,
    #[serde(default)]
    pub kind: Option<AnomalyKind>,
}

/// Omits an absent `kind` in human-readable formats (such as JSON) so other errors
/// serialise as before, while always writing all fields in positional binary formats.
impl Serialize for Anomaly {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        struct Context<'a>(&'a BTreeMap<String, Value>);
        impl Serialize for Context<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
                context::serialize(self.0, serializer)
            }
        }

        let skip_kind = serializer.is_human_readable() && self.kind.is_none();
        let mut state = serializer.serialize_struct("Anomaly", if skip_kind { 4 } else { 5 })?;
        state.serialize_field("category", &self.category)?;
        state.serialize_field("code", &self.code)?;
        state.serialize_field("message", &self.message)?;
        state.serialize_field("context", &Context(&self.context))?;
        if !skip_kind {
            state.serialize_field("kind", &self.kind)?;
        }
        state.end()
    }
}

/// A JSON value decodes only from a self-describing format, so a binary
/// encoding carries each context value as its JSON text.
mod context {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
    use serde_json::Value;
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer>(context: &BTreeMap<String, Value>, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() { return context.serialize(serializer); }
        serializer.collect_map(context.iter().map(|(key, value)| (key, value.to_string())))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, Value>, D::Error> {
        if deserializer.is_human_readable() { return BTreeMap::deserialize(deserializer); }
        BTreeMap::<String, String>::deserialize(deserializer)?.into_iter()
            .map(|(key, text)| serde_json::from_str(&text).map(|value| (key, value)).map_err(D::Error::custom))
            .collect()
    }
}

impl Anomaly {
    pub fn new(category: AnomalyCategory, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new_nullable(category, code, Some(message.into()))
    }

    pub fn new_nullable(category: AnomalyCategory, code: impl Into<String>, message: Option<String>) -> Self {
        Self { category, code: code.into(), message, context: BTreeMap::new(), kind: None }
    }

    pub fn incorrect(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AnomalyCategory::Incorrect, code, message)
    }

    pub fn invalid_entity_id(message: impl Into<String>) -> Self {
        Self::incorrect("xtdb/invalid-id", message).with_kind(AnomalyKind::InvalidEntityId)
    }

    pub fn unsupported(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AnomalyCategory::Unsupported, code, message)
    }

    pub fn fault(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(AnomalyCategory::Fault, code, message)
    }

    pub fn overloaded(cause: OverloadCause) -> Self {
        let message = match cause {
            OverloadCause::UnpublishedBytes => "the database's unpublished bytes are at their limit; retry once a flush completes",
            OverloadCause::CompactionBacklog => "a table's level-0 file count is at its limit; retry once compaction catches up",
            OverloadCause::AwakeState => "this node's awake state is at its limit; retry",
            OverloadCause::WakesInFlight => "this node has its limit of activations in flight; retry",
            OverloadCause::Forks => "the fork limit is reached; retry once a fork is dropped",
            OverloadCause::Connections => "the connection limit is reached; retry",
            OverloadCause::ShareStreams => "the share's stream limit is reached; retry",
            OverloadCause::ShareBytes => "the share's byte limit is reached; retry",
            OverloadCause::IoLane => "the I/O lane is full; retry",
            OverloadCause::Erase => "the database's erase admission is full; retry",
            OverloadCause::Pins => "the database's pin quota is full; retry once a pin is released or expires",
        };
        Self::overloaded_with(cause, message)
    }

    /// An overload of `cause` with a more specific message. The code alone names the dimension.
    pub fn overloaded_with(cause: OverloadCause, message: impl Into<String>) -> Self {
        Self::new(AnomalyCategory::Busy, cause.code(), message)
    }

    pub fn ended() -> Self {
        Self::gone("The database has ended").with_context("cause", "ended".into())
    }

    /// The named database or database id no longer exists here; the caller re-resolves the name.
    pub fn gone(message: impl Into<String>) -> Self {
        Self::new(AnomalyCategory::NotFound, GONE, message)
    }

    /// The database `database` is suspended under `writer_epoch`, fenced at `fence` (position and recorded time) once
    /// the suspension is decided.
    pub fn suspended(database: [u8; 16], writer_epoch: u64, fence: Option<(u64, Option<i64>)>) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let suspended = Self::new(AnomalyCategory::Conflict, SUSPENDED, "The database is suspended until a resume")
            .with_context("database", hex.into())
            .with_context("writer-epoch", writer_epoch.into());
        match fence {
            Some((position, time)) => suspended
                .with_context("fence-position", position.into())
                .with_context("fence-time", time.map_or(Value::Null, Value::from)),
            None => suspended,
        }
    }

    pub fn head_moved(
        database: [u8; 16], position: u64, time: Option<i64>, head_version: u64,
        held: Option<(u64, &[u8], &str, &str)>,
    ) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let moved = Self::new(AnomalyCategory::Conflict, HEAD_MOVED, "The database head moved past the expected cut")
            .with_context("database", hex.into())
            .with_context("head-position", position.into())
            .with_context("head-time", time.map_or(Value::Null, Value::from))
            .with_context("head-version", head_version.into());
        match held {
            Some((writer_epoch, retry_key, pool, cell)) => {
                let key_hex: String = retry_key.iter().map(|byte| format!("{byte:02x}")).collect();
                moved
                    .with_context("writer-epoch", writer_epoch.into())
                    .with_context("suspension-retry-key", key_hex.into())
                    .with_context("pool", pool.into())
                    .with_context("cell", cell.into())
            }
            None => moved,
        }
    }

    pub fn cut_undone(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let cap_time = (cap > 0).then_some(cap_time).flatten();
        Self::new(
            AnomalyCategory::Conflict,
            CUT_UNDONE,
            "The requested position was undone by an in-place restore",
        )
        .with_context("database", hex.into())
        .with_context("restored-marker", marker.into())
        .with_context("cap-position", cap.into())
        .with_context("cap-time", cap_time.map_or(Value::Null, Value::from))
    }

    pub fn is_gone(&self) -> bool {
        self.category == AnomalyCategory::NotFound && self.code == GONE
    }

    pub fn overload_cause(&self) -> Option<OverloadCause> {
        if self.category != AnomalyCategory::Busy { return None; }
        OverloadCause::from_code(&self.code)
    }

    pub fn with_context(mut self, key: impl Into<String>, value: Value) -> Self {
        self.context.insert(key.into(), value);
        self
    }

    pub fn with_kind(mut self, kind: AnomalyKind) -> Self {
        self.kind = Some(kind);
        self
    }

    pub fn is(&self, kind: AnomalyKind) -> bool { self.kind == Some(kind) }

    pub fn is_caller_error(&self) -> bool {
        matches!(self.category, AnomalyCategory::Incorrect | AnomalyCategory::Unsupported
            | AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict)
    }
}

impl fmt::Display for Anomaly {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.code)?;
        if let Some(message) = &self.message { write!(f, ": {message}")?; }
        Ok(())
    }
}

impl std::error::Error for Anomaly {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructors_preserve_present_empty_and_absent_messages() {
        for error in [Anomaly::new(AnomalyCategory::Fault, "test/error", ""), Anomaly::fault("test/error", ""), Anomaly::incorrect("test/error", ""), Anomaly::unsupported("test/error", "")] {
            assert_eq!(error.message.as_deref(), Some(""));
        }
        for message in [None, Some(String::new()), Some("detail".into())] {
            let error = Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", message.clone());
            assert_eq!(error.message, message);
            assert_eq!(error.clone(), error);
            assert_eq!(serde_json::from_str::<Anomaly>(&serde_json::to_string(&error).unwrap()).unwrap(), error);
        }
        assert_ne!(Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", None), Anomaly::fault("test/error", ""));
    }

    #[test]
    fn a_kind_survives_serialisation_and_an_absent_kind_adds_no_field() {
        let exhausted = Anomaly::incorrect("test/error", "detail").with_kind(AnomalyKind::ResourceExhausted);
        assert!(exhausted.is(AnomalyKind::ResourceExhausted));
        let json = serde_json::to_value(&exhausted).unwrap();
        assert_eq!(json["kind"], "resource-exhausted");
        assert_eq!(serde_json::from_value::<Anomaly>(json).unwrap(), exhausted);

        let plain = Anomaly::incorrect("test/error", "detail");
        assert!(!plain.is(AnomalyKind::ResourceExhausted));
        let json = serde_json::to_value(&plain).unwrap();
        assert!(json.get("kind").is_none());
        assert_eq!(serde_json::from_value::<Anomaly>(json).unwrap(), plain);
    }

    #[test]
    fn wire_codes_of_exhausted_limits_decode_to_their_kind() {
        assert_eq!(AnomalyKind::from_wire_code("rtdb/memory-budget-exceeded"), Some(AnomalyKind::ResourceExhausted));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.storage/memory-limit"), Some(AnomalyKind::ResourceExhausted));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/allocation-failed"), Some(AnomalyKind::ResourceExhausted));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.query/spill-limit"), Some(AnomalyKind::ConfigurationLimitExceeded));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.expr/regex-limit"), Some(AnomalyKind::ProgramLimitExceeded));
        for code in ["rtdb.query/shared-plan-size", "rtdb.sql/allocation-size", "rtdb.sql/token-array-size", "rtdb.sql/split-size", "rtdb.sql/control-size",
            "rtdb.sql/batch-size", "rtdb/list-offset-overflow", "rtdb/union-offset-overflow", "rtdb/allocation-overflow", "rtdb/decimal-width"] {
            assert_eq!(AnomalyKind::from_wire_code(code), Some(AnomalyKind::ProgramLimitExceeded), "{code}");
        }
        assert_eq!(AnomalyKind::from_wire_code("rtdb.query/expression-size"), Some(AnomalyKind::ProgramLimitExceeded));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.storage/message-too-large"), Some(AnomalyKind::ConfigurationLimitExceeded));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/time-overflow"), Some(AnomalyKind::NumericValueOutOfRange));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/decimal-precision"), Some(AnomalyKind::NumericValueOutOfRange));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.pgwire/integer-out-of-range"), Some(AnomalyKind::NumericValueOutOfRange));
        assert_eq!(AnomalyKind::from_wire_code("xtdb/table-not-found"), Some(AnomalyKind::TableNotFound));
        assert_eq!(AnomalyKind::from_wire_code("xtdb/assert-failed"), Some(AnomalyKind::OptimisticConflict));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.owned/footprint-grant-fenced"), Some(AnomalyKind::OptimisticConflict));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.storage/missing-object"), Some(AnomalyKind::MissingObject));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.vector/corrupt-generation"), Some(AnomalyKind::CorruptObject));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.search/input-order"), Some(AnomalyKind::InputOutOfOrder));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/basis-ahead"), Some(AnomalyKind::BasisAhead));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/unknown-basis"), Some(AnomalyKind::UnknownBasis));
        assert_eq!(AnomalyKind::from_wire_code("rtdb/no-writer"), Some(AnomalyKind::NoWriter));
        assert_eq!(AnomalyKind::from_wire_code("rtdb.storage/read-lease-expired"), Some(AnomalyKind::ReadExpired));
        assert_eq!(AnomalyKind::from_wire_code("xtdb/invalid-id"), Some(AnomalyKind::InvalidEntityId));
        assert_eq!(AnomalyKind::from_wire_code("xtdb/sql-error"), None);
        assert_eq!(AnomalyKind::from_wire_code("xtdb.expression/overflow-error"), None);
    }

    #[test]
    fn every_kind_serialises_under_its_kebab_case_name() {
        for (kind, name) in [(AnomalyKind::ResourceExhausted, "resource-exhausted"), (AnomalyKind::ConfigurationLimitExceeded, "configuration-limit-exceeded"),
            (AnomalyKind::ProgramLimitExceeded, "program-limit-exceeded"), (AnomalyKind::NumericValueOutOfRange, "numeric-value-out-of-range"),
            (AnomalyKind::TableNotFound, "table-not-found"), (AnomalyKind::OptimisticConflict, "optimistic-conflict"),
            (AnomalyKind::MissingObject, "missing-object"), (AnomalyKind::CorruptObject, "corrupt-object"),
            (AnomalyKind::InputOutOfOrder, "input-out-of-order"), (AnomalyKind::GrammarRejected, "grammar-rejected"),
            (AnomalyKind::BasisAhead, "basis-ahead"), (AnomalyKind::UnknownBasis, "unknown-basis"), (AnomalyKind::NoWriter, "no-writer"),
            (AnomalyKind::ReadExpired, "read-expired"), (AnomalyKind::InvalidEntityId, "invalid-entity-id")] {
            assert_eq!(serde_json::to_value(kind).unwrap(), name);
            assert_eq!(serde_json::from_value::<AnomalyKind>(name.into()).unwrap(), kind);
        }
    }

    #[test]
    fn an_overload_round_trips_its_cause_through_category_and_code() {
        for (cause, code) in [(OverloadCause::UnpublishedBytes, "rtdb/overloaded-unpublished-bytes"),
            (OverloadCause::CompactionBacklog, "rtdb/overloaded-compaction-backlog"),
            (OverloadCause::AwakeState, "rtdb/overloaded-awake-state"),
            (OverloadCause::WakesInFlight, "rtdb/overloaded-wakes-in-flight"),
            (OverloadCause::Forks, "rtdb/overloaded-forks"),
            (OverloadCause::Connections, "rtdb/overloaded-connections"),
            (OverloadCause::ShareStreams, "rtdb/overloaded-share-streams"),
            (OverloadCause::ShareBytes, "rtdb/overloaded-share-bytes"),
            (OverloadCause::IoLane, "rtdb/overloaded-io-lane")] {
            let anomaly = Anomaly::overloaded(cause);
            assert_eq!(anomaly.category, AnomalyCategory::Busy);
            assert_eq!(anomaly.code, code);
            assert_eq!(anomaly.overload_cause(), Some(cause));
            assert_eq!(code, format!("rtdb/overloaded-{}", cause.dimension()));
            assert_eq!(OverloadCause::from_dimension(cause.dimension()), Some(cause));
        }
        let gone = Anomaly::gone("ended");
        assert!(gone.is_gone());
        assert_eq!(gone.code, "rtdb/gone");
        assert!(!Anomaly::new(AnomalyCategory::Busy, GONE, "").is_gone());
        assert_eq!(Anomaly::fault("rtdb/overloaded-unpublished-bytes", "").overload_cause(), None);
        assert_eq!(Anomaly::new(AnomalyCategory::Busy, "rtdb/other", "").overload_cause(), None);
    }

    #[test]
    fn display_omits_the_separator_only_for_absent_messages() {
        assert_eq!(Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", None).to_string(), "test/error");
        assert_eq!(Anomaly::fault("test/error", "").to_string(), "test/error: ");
        assert_eq!(Anomaly::fault("test/error", "detail").to_string(), "test/error: detail");
    }
}
