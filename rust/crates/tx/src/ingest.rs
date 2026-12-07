//! Writer-declared external source ingest contract (Pass F §1.1, §2, §3.1, M1, M5, M10, M16,
//! X12, and binding Amendment 9).
//!
//! The writer depends on neither `rtdb-source` nor any source adapter. The process root injects
//! `Arc<dyn SourceRuntime>` (implemented by `rtdb-source`), and the writer hands it an
//! `Arc<dyn IngestPort>` backed by `Request::Source` through the single `decide` pipeline.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaView};
use rtdb_source_state::{
    ApplyStatus, Cursor, FrontierFixed, HaltedReason, Lane, MapperSpec, Mark, Position,
    RefusalCode, SourceBinding, SourceKindId, SourcePhase, UpstreamId,
};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::{EntityId, TableRef},
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::transact::Receipt;

/// One upstream change mapped to a database write at its typed [`Position`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IngestRow {
    pub position: Position,
    pub write: SourceWrite,
}

/// Payload-free quarantine record written atomically in the same log record as the cursor advance
/// when `RefusalPolicy::Quarantine` is active (Pass F §3.3, M16).
/// Holds NO record payload and nothing derived from record content so erasure never needs to reach it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineRow {
    pub upstream: UpstreamId,
    pub lane: Lane,
    pub mark: Mark,
    pub refusal_code: RefusalCode,
    pub field_path: Vec<String>,
    pub target_table: Option<TableRef>,
    pub upstream_type: Option<String>,
}

/// A row a mapper produces for an upstream change.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SourceWrite {
    Put {
        table: TableRef,
        id: EntityId,
        doc: StructFields<Value>,
        valid_from: Timestamp,
        valid_to: Option<Timestamp>,
    },
    Delete {
        table: TableRef,
        id: EntityId,
        valid_from: Timestamp,
        valid_to: Option<Timestamp>,
    },
}

/// One ingest batch exchanged across [`IngestPort`].
/// The first batch of a from-start binding carries `frontier_fixed`, folded atomically with it (M5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IngestBatch {
    pub bound_at: u64,
    pub frontier_fixed: Option<FrontierFixed>,
    pub rows: Vec<IngestRow>,
    pub quarantine: Vec<QuarantineRow>,
    pub end: Cursor,
}

/// The sole acknowledgement token an upstream reader may confirm through (Pass F §2, M10, I10-31).
/// Constructible ONLY inside `rtdb-tx::ingest` from [`Ingested::committed`] or
/// [`Ingested::already_ingested`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedThrough {
    cursor: Cursor,
}

impl CommittedThrough {
    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }
}

/// Result of submitting an [`IngestBatch`] to [`IngestPort::ingest`].
#[derive(Debug)]
pub enum Ingested {
    /// Rows above the folded cursor, quarantine rows, optional `FrontierFixed`, and the cursor
    /// advance committed in one record; upstream may be acknowledged through `through`.
    Committed {
        receipt: Receipt,
        through: CommittedThrough,
    },
    /// The folded cursor already covered `batch.end` (a redelivery); nothing was appended, and
    /// upstream may be acknowledged through `through`.
    AlreadyIngested { through: CommittedThrough },
}

impl Ingested {
    /// Constructs a `Committed` outcome carrying the sealed [`CommittedThrough`] permit.
    pub fn committed(receipt: Receipt, cursor: Cursor) -> Self {
        Self::Committed {
            receipt,
            through: CommittedThrough { cursor },
        }
    }

    /// Constructs an `AlreadyIngested` outcome carrying the sealed [`CommittedThrough`] permit.
    pub fn already_ingested(cursor: Cursor) -> Self {
        Self::AlreadyIngested {
            through: CommittedThrough { cursor },
        }
    }

    pub fn through(&self) -> &CommittedThrough {
        match self {
            Self::Committed { through, .. } | Self::AlreadyIngested { through } => through,
        }
    }
}

/// Where a binding starts or restarts reading after [`IngestPort::restart`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceStart {
    pub bound_at: u64,
    pub cursor: Option<Cursor>,
}

impl SourceStart {
    /// Captures the running binding and its folded cursor from the same metadata head.
    pub fn running(meta: &FoldMeta) -> Option<(SourceBinding, Self)> {
        let running = meta.running_source()?;
        let binding = SourceBinding::Owned(running.clone());
        let start = Self {
            bound_at: running.bound_at,
            cursor: meta.source_cursor().cloned(),
        };
        Some((binding, start))
    }
}

/// Core-fixed quarantine table name: `rtdb_source.refused` (Pass F §3.3, M16).
pub fn quarantine_table() -> TableRef {
    TableRef::new("rtdb_source", "refused")
}

/// Converts a payload-free [`QuarantineRow`] into a deterministic [`SourceWrite::Put`] into
/// `rtdb_source.refused`, written atomically in the same log record as the cursor advance (M16).
pub fn quarantine_write(row: &QuarantineRow, at: Timestamp) -> SourceWrite {
    let id = EntityId::String(format!(
        "{}:{}:{}",
        row.upstream.dedupe_key(),
        row.lane,
        row.mark.at,
    ));
    let mut doc = StructFields::new();
    doc.insert("upstream".into(), Value::Utf8(row.upstream.dedupe_key()));
    doc.insert("lane".into(), Value::Utf8(row.lane.to_string()));
    doc.insert("position_at".into(), Value::I64(row.mark.at as i64));
    doc.insert("refusal_code".into(), Value::Utf8(row.refusal_code.as_code().into()));
    doc.insert(
        "field_path".into(),
        Value::Utf8(row.field_path.join(".")),
    );
    if let Some(table) = &row.target_table {
        doc.insert("target_table".into(), Value::Utf8(format!("{}.{}", table.schema, table.table)));
    }
    if let Some(ty) = &row.upstream_type {
        doc.insert("upstream_type".into(), Value::Utf8(ty.clone()));
    }
    SourceWrite::Put {
        table: quarantine_table(),
        id,
        doc,
        valid_from: at,
        valid_to: None,
    }
}

/// Passive ingest port declared by the writer and implemented over `Request::Source` through the
/// single `decide` pipeline (Pass F §1.1, §2, M1, M5, X12).
///
/// Every call whose `bound_at` does not match the folded binding is refused as stale
/// (`rtdb/source-rebound`, `ApplyStatus::NotApplied`) and folds nothing.
#[async_trait]
pub trait IngestPort: Send + Sync {
    /// Trims to admitted positions, refuses row-bearing batches while the frontier is unfixed or
    /// cross-upstream, and folds rows, quarantine rows, `FrontierFixed`, and cursor advance as one
    /// record via `Request::Source`.
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested>;

    /// Rebinds the running source at `bound_at` from-start (new `bound_at`, unfixed frontier,
    /// new lease generation above high-water, superseding the old lease into `pending_releases`).
    async fn restart(&self, bound_at: u64) -> Result<SourceStart>;

    /// Folds durable `BindingState::Halted(reason)` for `bound_at` via `Request::Source`.
    /// A stale `bound_at` is refused and folds nothing (X12).
    async fn halt(&self, bound_at: u64, reason: HaltedReason) -> Result<()>;

    /// Folds `LeaseReleased { generation }` via `Request::Source` when a writer serves (X7-k).
    async fn lease_released(&self, generation: u64) -> Result<()>;
}

/// Node-local unrunnable condition (Pass F M7): not a binding fault, never retries, never halts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnrunnableReason {
    KindNotInstalled,
}

/// Health view exposed by `SourceStatus` to metrics, idle-park, and lifecycle status.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceHealthState {
    Healthy,
    Degraded {
        since_micros: i64,
        last_fault: String,
    },
    Halted(HaltedReason),
    Unrunnable(UnrunnableReason),
}

/// Point-in-time snapshot read from the `SourceStatus` Monitor Object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceStatusSnapshot {
    pub phase: Option<SourcePhase>,
    pub committed_cursor: Option<Cursor>,
    pub lag_micros: Option<i64>,
    pub health: SourceHealthState,
    pub quarantine_count: u64,
}

/// Read-only status view returned by [`SourceRuntime::start`] for metrics, idle-park, and
/// lifecycle status without coupling the writer to `rtdb-source`.
pub trait SourceStatusView: Send + Sync {
    /// Whether no batch committed in the last `after` on the injected monotonic clock.
    fn quiet_for(&self, after: Duration) -> bool;
    fn snapshot(&self) -> SourceStatusSnapshot;
}

/// Handle returned by [`SourceRuntime::start`] inside the writer's serving region.
pub struct SourceRunHandle {
    pub task: JoinHandle<()>,
    pub status: Arc<dyn SourceStatusView>,
}

/// Passive runtime port declared by the writer and implemented by `rtdb-source` (Pass F §1.1, M1).
/// The root injects `Arc<dyn SourceRuntime>` into the writer.
pub trait SourceRuntime: Send + Sync {
    /// Validates kind-specific secret-free settings and mapper spec before folding a bind (M4, M7).
    fn validate(&self, kind: SourceKindId, settings: &[u8], mapper: &MapperSpec) -> Result<()>;

    fn start(
        &self,
        database_id: [u8; 16],
        binding: SourceBinding,
        cursor: Option<Cursor>,
        port: Arc<dyn IngestPort>,
        cancellation: CancellationToken,
    ) -> SourceRunHandle;
}

/// Source runtime with no installed kinds (for nodes/tests without source adapters).
/// Refuses binds as uninstalled kind (M7) and marks started bindings `Unrunnable(KindNotInstalled)`
/// without halting or retrying.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopSourceRuntime;

struct UnrunnableStatusView;

impl SourceStatusView for UnrunnableStatusView {
    fn quiet_for(&self, _after: Duration) -> bool {
        true
    }

    fn snapshot(&self) -> SourceStatusSnapshot {
        SourceStatusSnapshot {
            phase: None,
            committed_cursor: None,
            lag_micros: None,
            health: SourceHealthState::Unrunnable(UnrunnableReason::KindNotInstalled),
            quarantine_count: 0,
        }
    }
}

impl SourceRuntime for NoopSourceRuntime {
    fn validate(&self, kind: SourceKindId, _settings: &[u8], _mapper: &MapperSpec) -> Result<()> {
        Err(unknown_source_kind(kind))
    }

    fn start(
        &self,
        _database_id: [u8; 16],
        _binding: SourceBinding,
        _cursor: Option<Cursor>,
        _port: Arc<dyn IngestPort>,
        _cancellation: CancellationToken,
    ) -> SourceRunHandle {
        SourceRunHandle {
            task: tokio::spawn(async {}),
            status: Arc::new(UnrunnableStatusView),
        }
    }
}

pub fn unknown_source_kind(kind: SourceKindId) -> Anomaly {
    source_refusal(
        AnomalyCategory::Unsupported,
        "rtdb/source-kind",
        format!("Source kind '{kind}' is not installed on this node"),
        ApplyStatus::NotApplied,
    )
}

/// Helper building an Amendment 9 compliant source refusal anomaly carrying `NOT_APPLIED` or
/// `MAY_HAVE_APPLIED`.
pub fn source_refusal(
    category: AnomalyCategory,
    code: &'static str,
    message: impl Into<String>,
    apply_status: ApplyStatus,
) -> Anomaly {
    Anomaly::new(category, code, message).with_context(
        "apply_status",
        match apply_status {
            ApplyStatus::NotApplied => "NOT_APPLIED",
            ApplyStatus::MayHaveApplied => "MAY_HAVE_APPLIED",
        }
        .into(),
    )
}

pub fn source_not_running() -> Anomaly {
    source_refusal(
        AnomalyCategory::Conflict,
        "rtdb/source-not-running",
        "The database runs no external source",
        ApplyStatus::NotApplied,
    )
}

pub fn frontier_unfixed() -> Anomaly {
    source_refusal(
        AnomalyCategory::Incorrect,
        "rtdb/source-frontier",
        "Row-bearing ingest batch refused while the binding frontier is unfixed",
        ApplyStatus::NotApplied,
    )
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{LaneCursor, Mark, UpstreamId};
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    use super::*;
    use crate::transaction_api::settlement::Outcome;

    #[test]
    fn committed_through_is_sealed_to_ingested_constructors_and_refusals_state_apply_status() {
        let up = UpstreamId::postgres("sys-1", "db").unwrap();
        let cur = Cursor::single(up, LaneCursor::Through(Mark::stream(42)));
        let receipt = Receipt {
            key: vec![1],
            basis: Cut::new([1; 16], 5),
            system_time: Timestamp(100),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            decision_clock: None,
            adapter: None,
            not_after: None,
        };
        let committed = Ingested::committed(receipt, cur.clone());
        assert_eq!(committed.through().cursor(), &cur);
        let already = Ingested::already_ingested(cur.clone());
        assert_eq!(already.through().cursor(), &cur);

        let err = source_not_running();
        assert_eq!(err.code, "rtdb/source-not-running");
        assert_eq!(err.context.get("apply_status").map(String::as_str), Some("NOT_APPLIED"));
    }
}
