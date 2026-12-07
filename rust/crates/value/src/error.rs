use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, time::Duration};

pub type Result<T> = std::result::Result<T, Anomaly>;

/// The prefix of every overload error code (`rtdb/overloaded-<dimension>`, Logkeeper endgame SPEC §11.1).
/// Each admitting owner defines and emits its own overload dimension.
pub const OVERLOADED_PREFIX: &str = "rtdb/overloaded-";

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

/// Closed, payload-free action an automatic, key-agnostic retrier takes from `Kind` alone.
/// Never transmitted on a wire; clients compute it from the typed `Kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retry {
    /// Definite refusal or client-requested stop: do not retry automatically.
    Never,
    /// Re-run after caller backoff, floored by any diagnosed `retry_after`, within caller budget.
    Later,
    /// Outcome is unknown: do not re-run blindly; re-run under a held `Client` key, read status by key, or reconcile.
    ResolveFirst,
    /// Another node of the pool may take this request now; try the next candidate without reading `retry_after`.
    Now,
}

/// Whether a refused or interrupted operation may have mutated durable state (Amendment 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OutcomeEffect {
    #[default]
    NotApplied,
    MayHaveApplied,
}

/// Closed enum of resource and structural limits (Amendment 9: no limit meaning carried in free strings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LimitKind {
    MemoryBudget,
    Configuration,
    Program,
    MessageSize,
    RequestSize,
    QuerySpill,
    BatchSize,
    KeySize,
    RowCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IncorrectKind {
    Invalid,
    ProtocolViolation,
    TransactionCharacteristicsFixed,
    NumericValueOutOfRange,
    InputOutOfOrder,
    GrammarRejected,
    InvalidEntityId,
    UnindexedTx,
    InvalidArgText,
    InvalidArgBinary,
    UnknownBasis,
    LimitExceeded(LimitKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NotFoundKind {
    NotFound,
    Database,
    Table,
    MissingObject,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ForbiddenKind {
    PermissionDenied,
    AuthenticationFailed,
    NoMatchingRule,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConflictKind {
    Conflict,
    OptimisticConflict,
    SerializationFailure,
    AssertFailed,
    PreparedQueryOutOfDate,
    ReadExpired,
    KeyConflict,
    Suspended,
    HeadMoved,
    CutUndone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BusyKind {
    Busy,
    Overloaded,
    ResourceExhausted,
    BasisAhead,
    ErasurePending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UnavailableKind {
    Unavailable,
    Stopping,
    PeerIo,
    TerminalUnsealed,
    ReadRestartsExhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InterruptedKind {
    Cancelled,
    DeadlineExceeded,
    CompletionUnknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FaultKind {
    Internal,
    CorruptObject,
}

/// The only payload-bearing anomaly kind, carrying Foundation routing values only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RouteRefusal {
    Gone { rescope: Option<String> },
    NotHere { redirect: Option<String> },
    WriterClosing,
    NoWriter,
}

impl RouteRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Gone { .. } => GONE,
            Self::NotHere { .. } => NOT_HELD,
            Self::WriterClosing => "rtdb.session/writer-closing",
            Self::NoWriter => "rtdb/no-writer",
        }
    }
}

/// Closed hierarchical Foundation anomaly kind.
/// Category, retry action, and default outcome effect are total derived functions of `Kind`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    Incorrect(IncorrectKind),
    Unsupported,
    NotFound(NotFoundKind),
    Forbidden(ForbiddenKind),
    Conflict(ConflictKind),
    Busy(BusyKind),
    Unavailable(UnavailableKind),
    Interrupted(InterruptedKind),
    Fault(FaultKind),
    Route(RouteRefusal),
}

impl Kind {
    pub fn default_for(category: AnomalyCategory) -> Self {
        match category {
            AnomalyCategory::Incorrect => Self::Incorrect(IncorrectKind::Invalid),
            AnomalyCategory::Unsupported => Self::Unsupported,
            AnomalyCategory::NotFound => Self::NotFound(NotFoundKind::NotFound),
            AnomalyCategory::Forbidden => Self::Forbidden(ForbiddenKind::PermissionDenied),
            AnomalyCategory::Conflict => Self::Conflict(ConflictKind::Conflict),
            AnomalyCategory::Busy => Self::Busy(BusyKind::Busy),
            AnomalyCategory::Unavailable => Self::Unavailable(UnavailableKind::Unavailable),
            AnomalyCategory::Interrupted => Self::Interrupted(InterruptedKind::Cancelled),
            AnomalyCategory::Fault => Self::Fault(FaultKind::Internal),
        }
    }

    pub fn from_legacy(category: AnomalyCategory, legacy: AnomalyKind) -> Self {
        match legacy {
            AnomalyKind::ResourceExhausted => Self::Busy(BusyKind::ResourceExhausted),
            AnomalyKind::ConfigurationLimitExceeded => Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)),
            AnomalyKind::ProgramLimitExceeded => Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
            AnomalyKind::NumericValueOutOfRange => Self::Incorrect(IncorrectKind::NumericValueOutOfRange),
            AnomalyKind::TableNotFound => Self::NotFound(NotFoundKind::Table),
            AnomalyKind::OptimisticConflict => Self::Conflict(ConflictKind::OptimisticConflict),
            AnomalyKind::MissingObject => Self::NotFound(NotFoundKind::MissingObject),
            AnomalyKind::CorruptObject => Self::Fault(FaultKind::CorruptObject),
            AnomalyKind::InputOutOfOrder => Self::Incorrect(IncorrectKind::InputOutOfOrder),
            AnomalyKind::GrammarRejected => Self::Incorrect(IncorrectKind::GrammarRejected),
            AnomalyKind::BasisAhead => Self::Busy(BusyKind::BasisAhead),
            AnomalyKind::UnknownBasis => Self::Incorrect(IncorrectKind::UnknownBasis),
            AnomalyKind::NoWriter => Self::Route(RouteRefusal::NoWriter),
            AnomalyKind::ReadExpired => Self::Conflict(ConflictKind::ReadExpired),
            AnomalyKind::InvalidEntityId => Self::Incorrect(IncorrectKind::InvalidEntityId),
        }
        .preserving_fault(category)
    }

    fn preserving_fault(self, category: AnomalyCategory) -> Self {
        if category == AnomalyCategory::Fault && matches!(self, Self::Incorrect(_) | Self::Busy(_)) {
            Self::Fault(FaultKind::Internal)
        } else {
            self
        }
    }

    pub fn category(&self) -> AnomalyCategory {
        match self {
            Self::Incorrect(_) => AnomalyCategory::Incorrect,
            Self::Unsupported => AnomalyCategory::Unsupported,
            Self::NotFound(_) => AnomalyCategory::NotFound,
            Self::Forbidden(_) => AnomalyCategory::Forbidden,
            Self::Conflict(_) => AnomalyCategory::Conflict,
            Self::Busy(_) => AnomalyCategory::Busy,
            Self::Unavailable(_) => AnomalyCategory::Unavailable,
            Self::Interrupted(_) => AnomalyCategory::Interrupted,
            Self::Fault(_) => AnomalyCategory::Fault,
            Self::Route(RouteRefusal::Gone { .. }) => AnomalyCategory::NotFound,
            Self::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter) => {
                AnomalyCategory::Unavailable
            }
        }
    }

    pub fn retry(&self) -> Retry {
        match self {
            Self::Incorrect(_) | Self::Unsupported | Self::NotFound(_) | Self::Forbidden(_) | Self::Fault(_) => Retry::Never,
            Self::Conflict(ConflictKind::SerializationFailure | ConflictKind::OptimisticConflict | ConflictKind::ReadExpired) => {
                Retry::Later
            }
            Self::Conflict(
                ConflictKind::Conflict
                | ConflictKind::AssertFailed
                | ConflictKind::PreparedQueryOutOfDate
                | ConflictKind::KeyConflict
                | ConflictKind::Suspended
                | ConflictKind::HeadMoved
                | ConflictKind::CutUndone,
            ) => Retry::Never,
            Self::Busy(BusyKind::Overloaded) => Retry::Now,
            Self::Busy(BusyKind::Busy | BusyKind::ResourceExhausted | BusyKind::BasisAhead | BusyKind::ErasurePending) => {
                Retry::Later
            }
            Self::Unavailable(UnavailableKind::Stopping | UnavailableKind::PeerIo | UnavailableKind::TerminalUnsealed) => {
                Retry::Now
            }
            Self::Unavailable(UnavailableKind::Unavailable | UnavailableKind::ReadRestartsExhausted) => Retry::Later,
            Self::Interrupted(InterruptedKind::Cancelled) => Retry::Never,
            Self::Interrupted(InterruptedKind::DeadlineExceeded) => Retry::Later,
            Self::Interrupted(InterruptedKind::CompletionUnknown) => Retry::ResolveFirst,
            Self::Route(RouteRefusal::Gone { .. }) => Retry::Never,
            Self::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter) => {
                Retry::Now
            }
        }
    }

    pub fn effect(&self) -> OutcomeEffect {
        match self {
            Self::Interrupted(InterruptedKind::CompletionUnknown) | Self::Unavailable(_) | Self::Fault(_) => {
                OutcomeEffect::MayHaveApplied
            }
            Self::Incorrect(_)
            | Self::Unsupported
            | Self::NotFound(_)
            | Self::Forbidden(_)
            | Self::Conflict(_)
            | Self::Busy(_)
            | Self::Interrupted(InterruptedKind::Cancelled | InterruptedKind::DeadlineExceeded)
            | Self::Route(_) => OutcomeEffect::NotApplied,
        }
    }

    pub fn limit(&self) -> Option<LimitKind> {
        match self {
            Self::Incorrect(IncorrectKind::LimitExceeded(limit)) => Some(*limit),
            Self::Busy(BusyKind::ResourceExhausted) => Some(LimitKind::MemoryBudget),
            _ => None,
        }
    }
}

/// An owner-declared error code bound to its `Kind` at declaration time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Code {
    pub name: &'static str,
    pub kind: Kind,
}

impl Code {
    pub const fn new(name: &'static str, kind: Kind) -> Self {
        Self { name, kind }
    }
}

/// Structured, typed diagnostics carried by an `Anomaly`.
/// Diagnostics never choose an action; `retry_after` is only the floor of a `Retry::Later` wait.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostics {
    pub retry_after: Option<Duration>,
    pub limit: Option<LimitKind>,
    pub effect: OutcomeEffect,
}

impl Diagnostics {
    pub fn for_kind(kind: &Kind) -> Self {
        Self {
            retry_after: None,
            limit: kind.limit(),
            effect: kind.effect(),
        }
    }
}

/// Legacy flat kind enum retained for non-wire callers until crate-local error sweeps complete.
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

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Anomaly {
    pub category: AnomalyCategory,
    pub code: String,
    pub message: Option<String>,
    #[serde(with = "context")]
    pub context: BTreeMap<String, Value>,
    #[serde(default)]
    pub kind: Option<AnomalyKind>,
    #[serde(default = "default_typed_kind")]
    pub typed_kind: Kind,
    #[serde(default)]
    pub diagnostics: Diagnostics,
}

fn default_typed_kind() -> Kind {
    Kind::Fault(FaultKind::Internal)
}

/// Omits an absent legacy `kind` in human-readable formats (such as JSON), while always
/// writing all fields in positional binary formats.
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
        let mut state = serializer.serialize_struct("Anomaly", if skip_kind { 6 } else { 7 })?;
        state.serialize_field("category", &self.category)?;
        state.serialize_field("code", &self.code)?;
        state.serialize_field("message", &self.message)?;
        state.serialize_field("context", &Context(&self.context))?;
        if !skip_kind {
            state.serialize_field("kind", &self.kind)?;
        }
        state.serialize_field("typed_kind", &self.typed_kind)?;
        state.serialize_field("diagnostics", &self.diagnostics)?;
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
    /// One typed construction point binding an owner-declared `Code` (and its fixed `Kind`) to a message.
    pub fn from_code(code: Code, message: impl Into<String>) -> Self {
        let category = code.kind.category();
        let diagnostics = Diagnostics::for_kind(&code.kind);
        Self {
            category,
            code: code.name.into(),
            message: Some(message.into()),
            context: BTreeMap::new(),
            kind: legacy_kind_for(&code.kind),
            typed_kind: code.kind,
            diagnostics,
        }
    }

    /// Constructs a routing refusal anomaly with its fixed code and payload-bearing `RouteRefusal`.
    pub fn route(route: RouteRefusal, message: impl Into<String>) -> Self {
        let code = route.code();
        let kind = Kind::Route(route);
        let category = kind.category();
        let diagnostics = Diagnostics::for_kind(&kind);
        Self {
            category,
            code: code.into(),
            message: Some(message.into()),
            context: BTreeMap::new(),
            kind: legacy_kind_for(&kind),
            typed_kind: kind,
            diagnostics,
        }
    }

    pub fn new(category: AnomalyCategory, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new_nullable(category, code, Some(message.into()))
    }

    pub fn new_nullable(category: AnomalyCategory, code: impl Into<String>, message: Option<String>) -> Self {
        let code = code.into();
        let typed_kind = Kind::default_for(category);
        let diagnostics = Diagnostics::for_kind(&typed_kind);
        Self { category, code, message, context: BTreeMap::new(), kind: None, typed_kind, diagnostics }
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

    pub fn ended() -> Self {
        Self::gone("The database has ended").with_context("cause", "ended".into())
    }

    /// The named database or database id no longer exists here; the caller re-resolves the name.
    pub fn gone(message: impl Into<String>) -> Self {
        Self::route(RouteRefusal::Gone { rescope: None }, message)
    }

    /// The database `database` is suspended under `writer_epoch`, fenced at `fence` (position and recorded time) once
    /// the suspension is decided.
    pub fn suspended(database: [u8; 16], writer_epoch: u64, fence: Option<(u64, Option<i64>)>) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let suspended = Self::from_code(
            Code::new(SUSPENDED, Kind::Conflict(ConflictKind::Suspended)),
            "The database is suspended until a resume",
        )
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
        let moved = Self::from_code(
            Code::new(HEAD_MOVED, Kind::Conflict(ConflictKind::HeadMoved)),
            "The database head moved past the expected cut",
        )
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
        Self::from_code(
            Code::new(CUT_UNDONE, Kind::Conflict(ConflictKind::CutUndone)),
            "The requested position was undone by an in-place restore",
        )
        .with_context("database", hex.into())
        .with_context("restored-marker", marker.into())
        .with_context("cap-position", cap.into())
        .with_context("cap-time", cap_time.map_or(Value::Null, Value::from))
    }

    pub fn is_gone(&self) -> bool {
        matches!(self.typed_kind, Kind::Route(RouteRefusal::Gone { .. }))
            || (self.category == AnomalyCategory::NotFound && self.code == GONE)
    }

    pub fn is_overloaded(&self) -> bool {
        matches!(self.typed_kind, Kind::Busy(BusyKind::Overloaded))
            || (self.category == AnomalyCategory::Busy && self.code.starts_with(OVERLOADED_PREFIX))
    }

    pub fn with_context(mut self, key: impl Into<String>, value: Value) -> Self {
        self.context.insert(key.into(), value);
        self
    }

    pub fn with_kind(mut self, kind: AnomalyKind) -> Self {
        self.kind = Some(kind);
        self.typed_kind = Kind::from_legacy(self.category, kind);
        self.diagnostics.limit = self.typed_kind.limit().or(self.diagnostics.limit);
        self.diagnostics.effect = self.typed_kind.effect();
        self
    }

    pub fn with_typed_kind(mut self, kind: Kind) -> Self {
        self.category = kind.category();
        self.kind = legacy_kind_for(&kind);
        self.diagnostics.limit = kind.limit().or(self.diagnostics.limit);
        self.diagnostics.effect = kind.effect();
        self.typed_kind = kind;
        self
    }

    /// Sets the diagnosed minimum delay floor for a `Retry::Later` retrier.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.diagnostics.retry_after = Some(retry_after);
        self
    }

    pub fn with_limit(mut self, limit: LimitKind) -> Self {
        self.diagnostics.limit = Some(limit);
        self
    }

    pub fn with_effect(mut self, effect: OutcomeEffect) -> Self {
        self.diagnostics.effect = effect;
        self
    }

    pub fn typed_kind(&self) -> &Kind {
        &self.typed_kind
    }

    pub fn retry(&self) -> Retry {
        self.typed_kind.retry()
    }

    pub fn retry_after(&self) -> Option<Duration> {
        self.diagnostics.retry_after
    }

    pub fn effect(&self) -> OutcomeEffect {
        self.diagnostics.effect
    }

    pub fn limit(&self) -> Option<LimitKind> {
        self.diagnostics.limit
    }

    pub fn is(&self, kind: AnomalyKind) -> bool { self.kind == Some(kind) }

    pub fn is_caller_error(&self) -> bool {
        matches!(self.typed_kind.category(), AnomalyCategory::Incorrect | AnomalyCategory::Unsupported
            | AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict)
    }
}

fn legacy_kind_for(kind: &Kind) -> Option<AnomalyKind> {
    match kind {
        Kind::Busy(BusyKind::ResourceExhausted) => Some(AnomalyKind::ResourceExhausted),
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)) => {
            Some(AnomalyKind::ConfigurationLimitExceeded)
        }
        Kind::Incorrect(IncorrectKind::LimitExceeded(_)) => Some(AnomalyKind::ProgramLimitExceeded),
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => Some(AnomalyKind::NumericValueOutOfRange),
        Kind::NotFound(NotFoundKind::Table) => Some(AnomalyKind::TableNotFound),
        Kind::Conflict(ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure | ConflictKind::AssertFailed) => {
            Some(AnomalyKind::OptimisticConflict)
        }
        Kind::NotFound(NotFoundKind::MissingObject) => Some(AnomalyKind::MissingObject),
        Kind::Fault(FaultKind::CorruptObject) => Some(AnomalyKind::CorruptObject),
        Kind::Incorrect(IncorrectKind::InputOutOfOrder) => Some(AnomalyKind::InputOutOfOrder),
        Kind::Incorrect(IncorrectKind::GrammarRejected) => Some(AnomalyKind::GrammarRejected),
        Kind::Busy(BusyKind::BasisAhead) => Some(AnomalyKind::BasisAhead),
        Kind::Incorrect(IncorrectKind::UnknownBasis) => Some(AnomalyKind::UnknownBasis),
        Kind::Route(RouteRefusal::NoWriter) => Some(AnomalyKind::NoWriter),
        Kind::Conflict(ConflictKind::ReadExpired) => Some(AnomalyKind::ReadExpired),
        Kind::Incorrect(IncorrectKind::InvalidEntityId) => Some(AnomalyKind::InvalidEntityId),
        _ => None,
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
    fn a_kind_survives_serialisation_and_an_absent_legacy_kind_adds_no_field() {
        let exhausted = Anomaly::incorrect("test/error", "detail").with_kind(AnomalyKind::ResourceExhausted);
        assert!(exhausted.is(AnomalyKind::ResourceExhausted));
        assert_eq!(exhausted.typed_kind(), &Kind::Busy(BusyKind::ResourceExhausted));
        assert_eq!(exhausted.limit(), Some(LimitKind::MemoryBudget));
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
    fn hierarchical_kind_derives_category_retry_and_outcome_effect() {
        let cancelled = Anomaly::from_code(
            Code::new("rtdb.session/cancelled", Kind::Interrupted(InterruptedKind::Cancelled)),
            "cancelled",
        );
        assert_eq!(cancelled.category, AnomalyCategory::Interrupted);
        assert_eq!(cancelled.retry(), Retry::Never);
        assert_eq!(cancelled.effect(), OutcomeEffect::NotApplied);

        let deadline = Anomaly::from_code(
            Code::new("rtdb.session/deadline-exceeded", Kind::Interrupted(InterruptedKind::DeadlineExceeded)),
            "budget exhausted before write decided",
        )
        .with_retry_after(Duration::from_millis(25));
        assert_eq!(deadline.category, AnomalyCategory::Interrupted);
        assert_eq!(deadline.retry(), Retry::Later);
        assert_eq!(deadline.effect(), OutcomeEffect::NotApplied);
        assert_eq!(deadline.retry_after(), Some(Duration::from_millis(25)));
        assert!(!deadline.context.contains_key("retry_after_micros"));
        assert!(!deadline.context.contains_key("retry-after-millis"));

        let unknown = Anomaly::from_code(
            Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
            "send fate unknown",
        );
        assert_eq!(unknown.category, AnomalyCategory::Interrupted);
        assert_eq!(unknown.retry(), Retry::ResolveFirst);
        assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);

        let not_here = Anomaly::route(RouteRefusal::NotHere { redirect: Some("node-2".into()) }, "moved");
        assert_eq!(not_here.category, AnomalyCategory::Unavailable);
        assert_eq!(not_here.retry(), Retry::Now);
        assert_eq!(not_here.effect(), OutcomeEffect::NotApplied);

        let gone = Anomaly::route(RouteRefusal::Gone { rescope: Some("pool-b".into()) }, "gone");
        assert!(gone.is_gone());
        assert_eq!(gone.category, AnomalyCategory::NotFound);
        assert_eq!(gone.retry(), Retry::Never);
        assert_eq!(gone.effect(), OutcomeEffect::NotApplied);
    }

    #[test]
    fn every_legacy_kind_serialises_under_its_kebab_case_name() {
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
    fn overload_and_gone_predicates_check_category_and_code() {
        let overloaded = Anomaly::new(AnomalyCategory::Busy, "rtdb/overloaded-unpublished-bytes", "full");
        assert!(overloaded.is_overloaded());
        assert!(!Anomaly::fault("rtdb/overloaded-unpublished-bytes", "").is_overloaded());
        assert!(!Anomaly::new(AnomalyCategory::Busy, "rtdb/other", "").is_overloaded());
        let gone = Anomaly::gone("ended");
        assert!(gone.is_gone());
        assert_eq!(gone.code, "rtdb/gone");
        assert!(!Anomaly::new(AnomalyCategory::Busy, GONE, "").is_gone());
    }

    #[test]
    fn display_omits_the_separator_only_for_absent_messages() {
        assert_eq!(Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", None).to_string(), "test/error");
        assert_eq!(Anomaly::fault("test/error", "").to_string(), "test/error: ");
        assert_eq!(Anomaly::fault("test/error", "detail").to_string(), "test/error: detail");
    }
}
