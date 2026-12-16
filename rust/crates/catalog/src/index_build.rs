//! Pure Sans-IO state machine and deterministic checkpoint codec for online, resumable index builds with atomic cutover.
//!
//! Object role: Passive pure value and state machine (no I/O, no clocks, no locks).
//! Every transition validates monotonic progress and phase legality so illegal states — such as activating an index
//! before delta catch-up reaches the current head, regressing a resume cursor, or serving reads before atomic
//! cutover — are unrepresentable.

use std::fmt;

use rtdb_value::{
    coord::Version,
    error::{Anomaly, Code, ConflictKind, IncorrectKind, Kind, Result},
    hash::Digest,
    id::TableRef,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// Magic prefix for canonical binary [`IndexBuildCheckpoint`] encodings.
const CHECKPOINT_MAGIC: &[u8; 8] = b"RTDBIDXB";

/// Canonical schema version for [`IndexBuildCheckpoint`].
pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;

pub const INVALID_TRANSITION: Code =
    Code::new("rtdb.index-build/invalid-transition", Kind::Incorrect(IncorrectKind::Invalid));
pub const CURSOR_REGRESSION: Code =
    Code::new("rtdb.index-build/cursor-regression", Kind::Incorrect(IncorrectKind::InputOutOfOrder));
pub const CUT_REGRESSION: Code =
    Code::new("rtdb.index-build/cut-regression", Kind::Incorrect(IncorrectKind::InputOutOfOrder));
pub const CATCHUP_INCOMPLETE: Code =
    Code::new("rtdb.index-build/catchup-incomplete", Kind::Conflict(ConflictKind::Conflict));
pub const CUTOVER_BEHIND_HEAD: Code =
    Code::new("rtdb.index-build/cutover-behind-head", Kind::Conflict(ConflictKind::HeadMoved));
pub const INVALID_CHECKPOINT: Code =
    Code::new("rtdb.index-build/invalid-checkpoint", Kind::Incorrect(IncorrectKind::Invalid));
pub const INDEX_NOT_ACTIVE: Code =
    Code::new("rtdb.index-build/not-active", Kind::Conflict(ConflictKind::Conflict));

/// Stable logical identity of an index build.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IndexId(pub String);

impl IndexId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn try_new(id: impl Into<String>) -> Result<Self> {
        let id = id.into();
        if id.is_empty() {
            return Err(Anomaly::from_code(INVALID_CHECKPOINT, "IndexId must not be empty"));
        }
        Ok(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IndexId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for IndexId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for IndexId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

/// Sealed lifecycle phase of an online, resumable index build.
///
/// Legal forward lifecycle:
/// `Planned -> Backfilling* -> CatchingUp* -> ReadyForCutover -> Active`
/// (with `ReadyForCutover -> CatchingUp` strictly preserving `tail_cut = cutover_cut` when concurrent writes
/// advance head during cutover preparation, and any non-terminal phase able to transition to `Aborted`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexBuildPhase {
    Planned {
        index_id: IndexId,
        table: TableRef,
        start_cut: Version,
    },
    Backfilling {
        index_id: IndexId,
        table: TableRef,
        start_cut: Version,
        cursor: Option<Vec<u8>>,
        rows_indexed: u64,
        bytes_indexed: u64,
        chunks_completed: u64,
    },
    CatchingUp {
        index_id: IndexId,
        table: TableRef,
        start_cut: Version,
        tail_cut: Version,
        delta_events_applied: u64,
    },
    ReadyForCutover {
        index_id: IndexId,
        table: TableRef,
        cutover_cut: Version,
        index_root_digest: Digest,
    },
    Active {
        index_id: IndexId,
        table: TableRef,
        active_since_cut: Version,
    },
    Aborted {
        index_id: IndexId,
        reason: String,
    },
}

impl IndexBuildPhase {
    pub fn index_id(&self) -> &IndexId {
        match self {
            Self::Planned { index_id, .. }
            | Self::Backfilling { index_id, .. }
            | Self::CatchingUp { index_id, .. }
            | Self::ReadyForCutover { index_id, .. }
            | Self::Active { index_id, .. }
            | Self::Aborted { index_id, .. } => index_id,
        }
    }

    pub fn table(&self) -> Option<&TableRef> {
        match self {
            Self::Planned { table, .. }
            | Self::Backfilling { table, .. }
            | Self::CatchingUp { table, .. }
            | Self::ReadyForCutover { table, .. }
            | Self::Active { table, .. } => Some(table),
            Self::Aborted { .. } => None,
        }
    }

    pub fn phase_name(&self) -> &'static str {
        match self {
            Self::Planned { .. } => "Planned",
            Self::Backfilling { .. } => "Backfilling",
            Self::CatchingUp { .. } => "CatchingUp",
            Self::ReadyForCutover { .. } => "ReadyForCutover",
            Self::Active { .. } => "Active",
            Self::Aborted { .. } => "Aborted",
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Active { .. } | Self::Aborted { .. })
    }

    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active { .. })
    }

    /// Returns `true` if and only if the index is [`IndexBuildPhase::Active`] and `cut >= active_since_cut`.
    /// Reads at any cut before `active_since_cut` or in any non-active phase MUST NOT observe this index.
    pub fn is_serving_at(&self, cut: Version) -> bool {
        matches!(self, Self::Active { active_since_cut, .. } if cut >= *active_since_cut)
    }

    pub fn cursor(&self) -> Option<&[u8]> {
        match self {
            Self::Backfilling { cursor, .. } => cursor.as_deref(),
            _ => None,
        }
    }

    pub fn tail_cut(&self) -> Option<Version> {
        match self {
            Self::CatchingUp { tail_cut, .. } => Some(*tail_cut),
            Self::ReadyForCutover { cutover_cut, .. } => Some(*cutover_cut),
            Self::Active { active_since_cut, .. } => Some(*active_since_cut),
            _ => None,
        }
    }
}

/// Deterministic, self-authenticating checkpoint persisted between chunks and phase transitions so a
/// crashed or restarted maintenance worker resumes from the exact persisted cursor without restarting from zero.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexBuildCheckpoint {
    pub format_version: u32,
    pub checkpoint_seq: u64,
    pub table: TableRef,
    pub start_cut: Version,
    pub rows_indexed: u64,
    pub bytes_indexed: u64,
    pub chunks_completed: u64,
    pub delta_events_applied: u64,
    pub phase: IndexBuildPhase,
}

impl IndexBuildCheckpoint {
    /// Validates every internal invariant of the checkpoint.
    pub fn validate(&self) -> Result<()> {
        if self.format_version != CHECKPOINT_FORMAT_VERSION {
            return Err(Anomaly::from_code(
                INVALID_CHECKPOINT,
                format!(
                    "Unsupported index build checkpoint format version {} (expected {})",
                    self.format_version, CHECKPOINT_FORMAT_VERSION
                ),
            ));
        }
        if self.phase.index_id().as_str().is_empty() {
            return Err(Anomaly::from_code(INVALID_CHECKPOINT, "Checkpoint IndexId must not be empty"));
        }
        if self.table.table.is_empty() {
            return Err(Anomaly::from_code(INVALID_CHECKPOINT, "Checkpoint table name must not be empty"));
        }
        if let Some(phase_table) = self.phase.table()
            && phase_table != &self.table
        {
            return Err(Anomaly::from_code(
                INVALID_CHECKPOINT,
                "Checkpoint table disagrees with phase table",
            ));
        }

        match &self.phase {
            IndexBuildPhase::Planned { start_cut, .. } => {
                if *start_cut != self.start_cut {
                    return Err(invalid_checkpoint("Planned start_cut disagrees with checkpoint start_cut"));
                }
                if self.rows_indexed != 0
                    || self.bytes_indexed != 0
                    || self.chunks_completed != 0
                    || self.delta_events_applied != 0
                {
                    return Err(invalid_checkpoint("Planned checkpoint must have zero progress counters"));
                }
            }
            IndexBuildPhase::Backfilling {
                start_cut,
                cursor,
                rows_indexed,
                bytes_indexed,
                chunks_completed,
                ..
            } => {
                if *start_cut != self.start_cut {
                    return Err(invalid_checkpoint("Backfilling start_cut disagrees with checkpoint start_cut"));
                }
                if *rows_indexed != self.rows_indexed
                    || *bytes_indexed != self.bytes_indexed
                    || *chunks_completed != self.chunks_completed
                {
                    return Err(invalid_checkpoint("Backfilling counters disagree with checkpoint totals"));
                }
                if self.delta_events_applied != 0 {
                    return Err(invalid_checkpoint("Backfilling checkpoint must have zero delta events"));
                }
                if *rows_indexed > 0 && cursor.is_none() {
                    return Err(invalid_checkpoint("Backfilling checkpoint with indexed rows must persist a cursor"));
                }
            }
            IndexBuildPhase::CatchingUp {
                start_cut,
                tail_cut,
                delta_events_applied,
                ..
            } => {
                if *start_cut != self.start_cut {
                    return Err(invalid_checkpoint("CatchingUp start_cut disagrees with checkpoint start_cut"));
                }
                if *tail_cut < *start_cut {
                    return Err(invalid_checkpoint("CatchingUp tail_cut cannot precede start_cut"));
                }
                if *delta_events_applied != self.delta_events_applied {
                    return Err(invalid_checkpoint("CatchingUp delta count disagrees with checkpoint total"));
                }
            }
            IndexBuildPhase::ReadyForCutover { cutover_cut, .. } => {
                if *cutover_cut < self.start_cut {
                    return Err(invalid_checkpoint("ReadyForCutover cutover_cut cannot precede start_cut"));
                }
            }
            IndexBuildPhase::Active { active_since_cut, .. } => {
                if *active_since_cut < self.start_cut {
                    return Err(invalid_checkpoint("Active active_since_cut cannot precede start_cut"));
                }
            }
            IndexBuildPhase::Aborted { reason, .. } => {
                if reason.is_empty() {
                    return Err(invalid_checkpoint("Aborted checkpoint must record a non-empty reason"));
                }
            }
        }
        Ok(())
    }

    /// Encodes the checkpoint deterministically into canonical binary bytes with a trailing SHA-256 integrity tag.
    pub fn encode_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(192);
        buf.extend_from_slice(CHECKPOINT_MAGIC);
        buf.extend_from_slice(&self.format_version.to_be_bytes());
        buf.extend_from_slice(&self.checkpoint_seq.to_be_bytes());
        write_str(&mut buf, &self.table.schema);
        write_str(&mut buf, &self.table.table);
        buf.extend_from_slice(&self.start_cut.0.to_be_bytes());
        buf.extend_from_slice(&self.rows_indexed.to_be_bytes());
        buf.extend_from_slice(&self.bytes_indexed.to_be_bytes());
        buf.extend_from_slice(&self.chunks_completed.to_be_bytes());
        buf.extend_from_slice(&self.delta_events_applied.to_be_bytes());

        match &self.phase {
            IndexBuildPhase::Planned { index_id, table, start_cut } => {
                buf.push(0);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, &table.schema);
                write_str(&mut buf, &table.table);
                buf.extend_from_slice(&start_cut.0.to_be_bytes());
            }
            IndexBuildPhase::Backfilling {
                index_id,
                table,
                start_cut,
                cursor,
                rows_indexed,
                bytes_indexed,
                chunks_completed,
            } => {
                buf.push(1);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, &table.schema);
                write_str(&mut buf, &table.table);
                buf.extend_from_slice(&start_cut.0.to_be_bytes());
                match cursor {
                    None => buf.push(0),
                    Some(bytes) => {
                        buf.push(1);
                        write_bytes(&mut buf, bytes);
                    }
                }
                buf.extend_from_slice(&rows_indexed.to_be_bytes());
                buf.extend_from_slice(&bytes_indexed.to_be_bytes());
                buf.extend_from_slice(&chunks_completed.to_be_bytes());
            }
            IndexBuildPhase::CatchingUp {
                index_id,
                table,
                start_cut,
                tail_cut,
                delta_events_applied,
            } => {
                buf.push(2);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, &table.schema);
                write_str(&mut buf, &table.table);
                buf.extend_from_slice(&start_cut.0.to_be_bytes());
                buf.extend_from_slice(&tail_cut.0.to_be_bytes());
                buf.extend_from_slice(&delta_events_applied.to_be_bytes());
            }
            IndexBuildPhase::ReadyForCutover {
                index_id,
                table,
                cutover_cut,
                index_root_digest,
            } => {
                buf.push(3);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, &table.schema);
                write_str(&mut buf, &table.table);
                buf.extend_from_slice(&cutover_cut.0.to_be_bytes());
                buf.extend_from_slice(index_root_digest);
            }
            IndexBuildPhase::Active { index_id, table, active_since_cut } => {
                buf.push(4);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, &table.schema);
                write_str(&mut buf, &table.table);
                buf.extend_from_slice(&active_since_cut.0.to_be_bytes());
            }
            IndexBuildPhase::Aborted { index_id, reason } => {
                buf.push(5);
                write_str(&mut buf, index_id.as_str());
                write_str(&mut buf, reason);
            }
        }

        let tag: [u8; 32] = Sha256::digest(&buf).into();
        buf.extend_from_slice(&tag);
        buf
    }

    /// Decodes a canonical binary checkpoint, verifying its SHA-256 integrity tag and every invariant.
    pub fn decode_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < CHECKPOINT_MAGIC.len() + 32 {
            return Err(invalid_checkpoint("Truncated index build checkpoint"));
        }
        let (payload, tag) = bytes.split_at(bytes.len() - 32);
        let expected_tag: [u8; 32] = Sha256::digest(payload).into();
        if tag != expected_tag {
            return Err(invalid_checkpoint("Index build checkpoint integrity tag mismatch"));
        }

        let mut cursor = ByteCursor::new(payload);
        let magic = cursor.read_exact(8)?;
        if magic != CHECKPOINT_MAGIC {
            return Err(invalid_checkpoint("Invalid index build checkpoint magic"));
        }
        let format_version = cursor.read_u32()?;
        let checkpoint_seq = cursor.read_u64()?;
        let schema = cursor.read_str()?;
        let table_name = cursor.read_str()?;
        let table = TableRef::new(schema, table_name);
        let start_cut = Version(cursor.read_u64()?);
        let rows_indexed = cursor.read_u64()?;
        let bytes_indexed = cursor.read_u64()?;
        let chunks_completed = cursor.read_u64()?;
        let delta_events_applied = cursor.read_u64()?;

        let tag_byte = cursor.read_u8()?;
        let phase = match tag_byte {
            0 => {
                let index_id = IndexId(cursor.read_str()?);
                let p_table = TableRef::new(cursor.read_str()?, cursor.read_str()?);
                let p_start = Version(cursor.read_u64()?);
                IndexBuildPhase::Planned { index_id, table: p_table, start_cut: p_start }
            }
            1 => {
                let index_id = IndexId(cursor.read_str()?);
                let p_table = TableRef::new(cursor.read_str()?, cursor.read_str()?);
                let p_start = Version(cursor.read_u64()?);
                let has_cursor = cursor.read_u8()?;
                let resume_cursor = match has_cursor {
                    0 => None,
                    1 => Some(cursor.read_bytes()?),
                    _ => return Err(invalid_checkpoint("Invalid cursor option tag in checkpoint")),
                };
                let p_rows = cursor.read_u64()?;
                let p_bytes = cursor.read_u64()?;
                let p_chunks = cursor.read_u64()?;
                IndexBuildPhase::Backfilling {
                    index_id,
                    table: p_table,
                    start_cut: p_start,
                    cursor: resume_cursor,
                    rows_indexed: p_rows,
                    bytes_indexed: p_bytes,
                    chunks_completed: p_chunks,
                }
            }
            2 => {
                let index_id = IndexId(cursor.read_str()?);
                let p_table = TableRef::new(cursor.read_str()?, cursor.read_str()?);
                let p_start = Version(cursor.read_u64()?);
                let tail_cut = Version(cursor.read_u64()?);
                let p_deltas = cursor.read_u64()?;
                IndexBuildPhase::CatchingUp {
                    index_id,
                    table: p_table,
                    start_cut: p_start,
                    tail_cut,
                    delta_events_applied: p_deltas,
                }
            }
            3 => {
                let index_id = IndexId(cursor.read_str()?);
                let p_table = TableRef::new(cursor.read_str()?, cursor.read_str()?);
                let cutover_cut = Version(cursor.read_u64()?);
                let digest_slice = cursor.read_exact(32)?;
                let mut index_root_digest = [0u8; 32];
                index_root_digest.copy_from_slice(digest_slice);
                IndexBuildPhase::ReadyForCutover {
                    index_id,
                    table: p_table,
                    cutover_cut,
                    index_root_digest,
                }
            }
            4 => {
                let index_id = IndexId(cursor.read_str()?);
                let p_table = TableRef::new(cursor.read_str()?, cursor.read_str()?);
                let active_since_cut = Version(cursor.read_u64()?);
                IndexBuildPhase::Active {
                    index_id,
                    table: p_table,
                    active_since_cut,
                }
            }
            5 => {
                let index_id = IndexId(cursor.read_str()?);
                let reason = cursor.read_str()?;
                IndexBuildPhase::Aborted { index_id, reason }
            }
            _ => return Err(invalid_checkpoint("Unknown phase tag in index build checkpoint")),
        };

        if !cursor.is_empty() {
            return Err(invalid_checkpoint("Trailing bytes in index build checkpoint"));
        }

        let checkpoint = Self {
            format_version,
            checkpoint_seq,
            table,
            start_cut,
            rows_indexed,
            bytes_indexed,
            chunks_completed,
            delta_events_applied,
            phase,
        };
        checkpoint.validate()?;
        Ok(checkpoint)
    }
}

/// Pure Sans-IO state machine governing one online index build from `Planned` through `Active` (or `Aborted`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexBuildStateMachine {
    checkpoint: IndexBuildCheckpoint,
}

impl IndexBuildStateMachine {
    /// Plans a new online index build anchored at snapshot version `start_cut`.
    pub fn plan(index_id: IndexId, table: TableRef, start_cut: Version) -> Result<Self> {
        let checkpoint = IndexBuildCheckpoint {
            format_version: CHECKPOINT_FORMAT_VERSION,
            checkpoint_seq: 0,
            table: table.clone(),
            start_cut,
            rows_indexed: 0,
            bytes_indexed: 0,
            chunks_completed: 0,
            delta_events_applied: 0,
            phase: IndexBuildPhase::Planned { index_id, table, start_cut },
        };
        checkpoint.validate()?;
        Ok(Self { checkpoint })
    }

    /// Restores a state machine from a persisted [`IndexBuildCheckpoint`], rejecting any malformed or
    /// invariant-violating checkpoint.
    pub fn from_checkpoint(checkpoint: IndexBuildCheckpoint) -> Result<Self> {
        checkpoint.validate()?;
        Ok(Self { checkpoint })
    }

    pub fn phase(&self) -> &IndexBuildPhase {
        &self.checkpoint.phase
    }

    pub fn checkpoint(&self) -> IndexBuildCheckpoint {
        self.checkpoint.clone()
    }

    pub fn index_id(&self) -> &IndexId {
        self.checkpoint.phase.index_id()
    }

    pub fn table(&self) -> &TableRef {
        &self.checkpoint.table
    }

    pub fn start_cut(&self) -> Version {
        self.checkpoint.start_cut
    }

    pub fn checkpoint_seq(&self) -> u64 {
        self.checkpoint.checkpoint_seq
    }

    pub fn rows_indexed(&self) -> u64 {
        self.checkpoint.rows_indexed
    }

    pub fn bytes_indexed(&self) -> u64 {
        self.checkpoint.bytes_indexed
    }

    pub fn chunks_completed(&self) -> u64 {
        self.checkpoint.chunks_completed
    }

    pub fn delta_events_applied(&self) -> u64 {
        self.checkpoint.delta_events_applied
    }

    /// Returns `true` only when the index is `Active` and `cut >= active_since_cut`.
    pub fn is_serving_at(&self, cut: Version) -> bool {
        self.checkpoint.phase.is_serving_at(cut)
    }

    /// Enforces that reads cannot serve from an index before it becomes `Active` at `active_since_cut`.
    pub fn require_serving_at(&self, cut: Version) -> Result<()> {
        if self.is_serving_at(cut) {
            return Ok(());
        }
        Err(Anomaly::from_code(
            INDEX_NOT_ACTIVE,
            format!(
                "Index {} is not active for reads at cut {} (phase: {})",
                self.index_id(),
                cut,
                self.phase().phase_name()
            ),
        ))
    }

    /// Records completion of one backfill chunk from `Planned` or `Backfilling`.
    ///
    /// Enforces strict forward monotonicity of `next_cursor`:
    /// - Whenever `rows > 0`, `next_cursor` MUST be `Some(key)`.
    /// - Whenever a previous cursor exists and `next_cursor` is `Some(next)`, `next` MUST be strictly greater than
    ///   the previous cursor so resumable scans never regress or loop infinitely.
    pub fn advance_chunk(
        &mut self,
        next_cursor: Option<Vec<u8>>,
        rows: u64,
        bytes: u64,
    ) -> Result<&IndexBuildPhase> {
        let (index_id, table, start_cut, prev_cursor, prev_rows, prev_bytes, prev_chunks) = match &self.checkpoint.phase {
            IndexBuildPhase::Planned { index_id, table, start_cut } => {
                (index_id.clone(), table.clone(), *start_cut, None, 0, 0, 0)
            }
            IndexBuildPhase::Backfilling {
                index_id,
                table,
                start_cut,
                cursor,
                rows_indexed,
                bytes_indexed,
                chunks_completed,
            } => (
                index_id.clone(),
                table.clone(),
                *start_cut,
                cursor.as_ref(),
                *rows_indexed,
                *bytes_indexed,
                *chunks_completed,
            ),
            other => {
                return Err(invalid_transition(other.phase_name(), "advance_chunk"));
            }
        };

        if rows > 0 && next_cursor.is_none() {
            return Err(Anomaly::from_code(
                INVALID_TRANSITION,
                "Non-empty backfill chunk must advance cursor to a concrete key",
            ));
        }

        let resolved_cursor = match (prev_cursor, next_cursor) {
            (Some(prev), Some(next)) => {
                if next.as_slice() <= prev.as_slice() {
                    return Err(Anomaly::from_code(
                        CURSOR_REGRESSION,
                        "Backfill cursor must advance strictly monotonically",
                    ));
                }
                Some(next)
            }
            (Some(prev), None) => Some(prev.clone()),
            (None, next) => next,
        };

        let rows_indexed = prev_rows.saturating_add(rows);
        let bytes_indexed = prev_bytes.saturating_add(bytes);
        let chunks_completed = prev_chunks.saturating_add(1);

        self.checkpoint.rows_indexed = rows_indexed;
        self.checkpoint.bytes_indexed = bytes_indexed;
        self.checkpoint.chunks_completed = chunks_completed;
        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::Backfilling {
            index_id,
            table,
            start_cut,
            cursor: resolved_cursor,
            rows_indexed,
            bytes_indexed,
            chunks_completed,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Transitions from `Planned` (e.g. empty snapshot) or `Backfilling` into `CatchingUp`, starting delta
    /// tailing at `tail_cut = start_cut`.
    pub fn begin_catchup(&mut self) -> Result<&IndexBuildPhase> {
        let (index_id, table, start_cut) = match &self.checkpoint.phase {
            IndexBuildPhase::Planned { index_id, table, start_cut }
            | IndexBuildPhase::Backfilling { index_id, table, start_cut, .. } => {
                (index_id.clone(), table.clone(), *start_cut)
            }
            other => {
                return Err(invalid_transition(other.phase_name(), "begin_catchup"));
            }
        };

        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::CatchingUp {
            index_id,
            table,
            start_cut,
            tail_cut: start_cut,
            delta_events_applied: self.checkpoint.delta_events_applied,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Applies one batch of live delta mutations during `CatchingUp`, enforcing monotonic `tail_cut` progression.
    pub fn apply_tail_delta(
        &mut self,
        new_tail_cut: Version,
        events_applied: u64,
    ) -> Result<&IndexBuildPhase> {
        let (index_id, table, start_cut, tail_cut, prev_deltas) = match &self.checkpoint.phase {
            IndexBuildPhase::CatchingUp {
                index_id,
                table,
                start_cut,
                tail_cut,
                delta_events_applied,
            } => (index_id.clone(), table.clone(), *start_cut, *tail_cut, *delta_events_applied),
            other => {
                return Err(invalid_transition(other.phase_name(), "apply_tail_delta"));
            }
        };

        if new_tail_cut < tail_cut {
            return Err(Anomaly::from_code(
                CUT_REGRESSION,
                format!("Tail cut cannot regress from {tail_cut} to {new_tail_cut}"),
            ));
        }

        let delta_events_applied = prev_deltas.saturating_add(events_applied);
        self.checkpoint.delta_events_applied = delta_events_applied;
        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::CatchingUp {
            index_id,
            table,
            start_cut,
            tail_cut: new_tail_cut,
            delta_events_applied,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Marks the build `ReadyForCutover` at `current_head` with its canonical `index_root_digest`.
    ///
    /// Refuses unless the build is in `CatchingUp` and `tail_cut == current_head`.
    pub fn mark_ready_for_cutover(
        &mut self,
        current_head: Version,
        index_root_digest: Digest,
    ) -> Result<&IndexBuildPhase> {
        let (index_id, table, tail_cut) = match &self.checkpoint.phase {
            IndexBuildPhase::CatchingUp { index_id, table, tail_cut, .. } => {
                (index_id.clone(), table.clone(), *tail_cut)
            }
            other => {
                return Err(invalid_transition(other.phase_name(), "mark_ready_for_cutover"));
            }
        };

        if tail_cut < current_head {
            return Err(Anomaly::from_code(
                CATCHUP_INCOMPLETE,
                format!(
                    "Cannot mark index {} ready for cutover at head {current_head}: tail_cut is only {tail_cut}",
                    index_id
                ),
            ));
        }
        if tail_cut > current_head {
            return Err(Anomaly::from_code(
                CUT_REGRESSION,
                format!(
                    "Observed head {current_head} precedes caught-up tail_cut {tail_cut} for index {}",
                    index_id
                ),
            ));
        }

        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::ReadyForCutover {
            index_id,
            table,
            cutover_cut: current_head,
            index_root_digest,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Returns from `ReadyForCutover` to `CatchingUp` when concurrent foreground writes advanced the head
    /// during cutover preparation. Preserves `tail_cut = cutover_cut` so re-tailing is strictly incremental.
    pub fn resume_catchup(&mut self) -> Result<&IndexBuildPhase> {
        let (index_id, table, cutover_cut) = match &self.checkpoint.phase {
            IndexBuildPhase::ReadyForCutover { index_id, table, cutover_cut, .. } => {
                (index_id.clone(), table.clone(), *cutover_cut)
            }
            other => {
                return Err(invalid_transition(other.phase_name(), "resume_catchup"));
            }
        };

        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::CatchingUp {
            index_id,
            table,
            start_cut: self.checkpoint.start_cut,
            tail_cut: cutover_cut,
            delta_events_applied: self.checkpoint.delta_events_applied,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Atomically flips a `ReadyForCutover` index to `Active` at `cutover_cut`.
    ///
    /// Refuses with [`CUTOVER_BEHIND_HEAD`] if `current_head > cutover_cut`, ensuring an index can never
    /// become active while missing concurrent writes.
    pub fn commit_atomic_cutover(&mut self, current_head: Version) -> Result<&IndexBuildPhase> {
        let (index_id, table, cutover_cut) = match &self.checkpoint.phase {
            IndexBuildPhase::ReadyForCutover { index_id, table, cutover_cut, .. } => {
                (index_id.clone(), table.clone(), *cutover_cut)
            }
            other => {
                return Err(invalid_transition(other.phase_name(), "commit_atomic_cutover"));
            }
        };

        if current_head > cutover_cut {
            return Err(Anomaly::from_code(
                CUTOVER_BEHIND_HEAD,
                format!(
                    "Cannot cut over index {} at {cutover_cut}: head moved to {current_head}",
                    index_id
                ),
            ));
        }
        if current_head < cutover_cut {
            return Err(Anomaly::from_code(
                CUT_REGRESSION,
                format!(
                    "Cannot cut over index {} at {cutover_cut}: observed head {current_head} precedes cutover_cut",
                    index_id
                ),
            ));
        }

        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::Active {
            index_id,
            table,
            active_since_cut: cutover_cut,
        };
        Ok(&self.checkpoint.phase)
    }

    /// Aborts any non-terminal index build with a recorded reason. Terminal phases (`Active`, `Aborted`) refuse.
    pub fn abort(&mut self, reason: impl Into<String>) -> Result<&IndexBuildPhase> {
        let reason = reason.into();
        if reason.is_empty() {
            return Err(Anomaly::from_code(INVALID_TRANSITION, "Abort reason must not be empty"));
        }
        if self.checkpoint.phase.is_terminal() {
            return Err(invalid_transition(self.checkpoint.phase.phase_name(), "abort"));
        }
        let index_id = self.checkpoint.phase.index_id().clone();
        self.checkpoint.checkpoint_seq = self.checkpoint.checkpoint_seq.saturating_add(1);
        self.checkpoint.phase = IndexBuildPhase::Aborted { index_id, reason };
        Ok(&self.checkpoint.phase)
    }
}

fn invalid_transition(from: &str, action: &str) -> Anomaly {
    Anomaly::from_code(
        INVALID_TRANSITION,
        format!("Illegal index build transition: cannot perform {action} from phase {from}"),
    )
}

fn invalid_checkpoint(message: &str) -> Anomaly {
    Anomaly::from_code(INVALID_CHECKPOINT, message)
}

fn write_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    let len = u32::try_from(data.len()).expect("checkpoint field length fits in u32");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(data);
}

fn write_str(buf: &mut Vec<u8>, text: &str) {
    write_bytes(buf, text.as_bytes());
}

struct ByteCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.offset.checked_add(len).ok_or_else(|| invalid_checkpoint("Checkpoint offset overflow"))?;
        if end > self.bytes.len() {
            return Err(invalid_checkpoint("Unexpected end of index build checkpoint"));
        }
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        let bytes: [u8; 4] = self.read_exact(4)?.try_into().expect("4 bytes");
        Ok(u32::from_be_bytes(bytes))
    }

    fn read_u64(&mut self) -> Result<u64> {
        let bytes: [u8; 8] = self.read_exact(8)?.try_into().expect("8 bytes");
        Ok(u64::from_be_bytes(bytes))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.read_u32()? as usize;
        Ok(self.read_exact(len)?.to_vec())
    }

    fn read_str(&mut self) -> Result<String> {
        let raw = self.read_bytes()?;
        String::from_utf8(raw).map_err(|_| invalid_checkpoint("Non-UTF-8 text in index build checkpoint"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> TableRef {
        TableRef::new("public", "orders")
    }

    fn id() -> IndexId {
        IndexId::new("idx_orders_customer_ts")
    }

    #[test]
    fn happy_path_lifecycle_enforces_serving_visibility_and_checkpoint_roundtrip() {
        let mut sm = IndexBuildStateMachine::plan(id(), table(), Version(100)).unwrap();
        assert!(!sm.is_serving_at(Version(100)));
        assert_eq!(sm.require_serving_at(Version(100)).unwrap_err().code, INDEX_NOT_ACTIVE);

        sm.advance_chunk(Some(b"k0100".to_vec()), 100, 4_096).unwrap();
        sm.advance_chunk(Some(b"k0200".to_vec()), 100, 4_096).unwrap();
        assert_eq!(sm.rows_indexed(), 200);
        assert_eq!(sm.bytes_indexed(), 8_192);
        assert_eq!(sm.chunks_completed(), 2);
        assert!(!sm.is_serving_at(Version(200)));

        // Crash & restore from canonical binary checkpoint mid-backfill.
        let encoded = sm.checkpoint().encode_bytes();
        let decoded = IndexBuildCheckpoint::decode_bytes(&encoded).unwrap();
        assert_eq!(decoded, sm.checkpoint());
        let json = serde_json::to_string(&decoded).unwrap();
        let json_roundtrip: IndexBuildCheckpoint = serde_json::from_str(&json).unwrap();
        assert_eq!(json_roundtrip, decoded);

        let mut sm = IndexBuildStateMachine::from_checkpoint(decoded).unwrap();
        assert_eq!(sm.phase().cursor(), Some(b"k0200".as_slice()));

        sm.begin_catchup().unwrap();
        assert_eq!(sm.phase().tail_cut(), Some(Version(100)));
        sm.apply_tail_delta(Version(115), 25).unwrap();
        sm.apply_tail_delta(Version(120), 10).unwrap();
        assert_eq!(sm.delta_events_applied(), 35);

        let digest = [0xAB; 32];
        sm.mark_ready_for_cutover(Version(120), digest).unwrap();
        assert!(!sm.is_serving_at(Version(120)));

        // Concurrent write arrives during cutover prep -> commit refused, incremental re-tail succeeds!
        assert_eq!(
            sm.commit_atomic_cutover(Version(125)).unwrap_err().code,
            CUTOVER_BEHIND_HEAD
        );
        sm.resume_catchup().unwrap();
        assert_eq!(sm.phase().tail_cut(), Some(Version(120)));
        sm.apply_tail_delta(Version(125), 5).unwrap();
        assert_eq!(sm.delta_events_applied(), 40);

        sm.mark_ready_for_cutover(Version(125), [0xCD; 32]).unwrap();
        sm.commit_atomic_cutover(Version(125)).unwrap();

        assert!(!sm.is_serving_at(Version(124)));
        assert!(sm.is_serving_at(Version(125)));
        assert!(sm.is_serving_at(Version(500)));
        sm.require_serving_at(Version(125)).unwrap();
        assert_eq!(sm.require_serving_at(Version(124)).unwrap_err().code, INDEX_NOT_ACTIVE);

        // Final Active checkpoint round-trips deterministically.
        let active_bytes = sm.checkpoint().encode_bytes();
        assert_eq!(IndexBuildCheckpoint::decode_bytes(&active_bytes).unwrap(), sm.checkpoint());
    }

    #[test]
    fn illegal_phase_transitions_and_regressions_are_refused() {
        let mut sm = IndexBuildStateMachine::plan(id(), table(), Version(50)).unwrap();

        // Cannot skip directly to ReadyForCutover or Active from Planned.
        assert_eq!(sm.apply_tail_delta(Version(51), 1).unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.mark_ready_for_cutover(Version(50), [1; 32]).unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.commit_atomic_cutover(Version(50)).unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.resume_catchup().unwrap_err().code, INVALID_TRANSITION);

        // Non-empty chunk without cursor is rejected.
        assert_eq!(sm.advance_chunk(None, 5, 100).unwrap_err().code, INVALID_TRANSITION);

        // Cursor must advance strictly monotonically.
        sm.advance_chunk(Some(b"k050".to_vec()), 50, 1_000).unwrap();
        assert_eq!(sm.advance_chunk(Some(b"k050".to_vec()), 1, 20).unwrap_err().code, CURSOR_REGRESSION);
        assert_eq!(sm.advance_chunk(Some(b"k010".to_vec()), 1, 20).unwrap_err().code, CURSOR_REGRESSION);

        // Cannot skip catchup from Backfilling.
        assert_eq!(sm.mark_ready_for_cutover(Version(50), [2; 32]).unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.commit_atomic_cutover(Version(50)).unwrap_err().code, INVALID_TRANSITION);

        // Enter CatchingUp: cannot regress tail_cut, cannot activate without ReadyForCutover,
        // cannot mark ReadyForCutover before tail_cut reaches current_head.
        sm.begin_catchup().unwrap();
        assert_eq!(sm.advance_chunk(Some(b"k099".to_vec()), 1, 20).unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.apply_tail_delta(Version(49), 1).unwrap_err().code, CUT_REGRESSION);
        assert_eq!(sm.commit_atomic_cutover(Version(50)).unwrap_err().code, INVALID_TRANSITION);

        sm.apply_tail_delta(Version(60), 3).unwrap();
        assert_eq!(sm.mark_ready_for_cutover(Version(65), [3; 32]).unwrap_err().code, CATCHUP_INCOMPLETE);
        assert_eq!(sm.mark_ready_for_cutover(Version(59), [3; 32]).unwrap_err().code, CUT_REGRESSION);

        sm.mark_ready_for_cutover(Version(60), [3; 32]).unwrap();
        assert_eq!(sm.commit_atomic_cutover(Version(59)).unwrap_err().code, CUT_REGRESSION);
        sm.commit_atomic_cutover(Version(60)).unwrap();

        // Active is strictly terminal: cannot abort, advance, or re-cutover.
        assert_eq!(sm.abort("too late").unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.resume_catchup().unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.commit_atomic_cutover(Version(60)).unwrap_err().code, INVALID_TRANSITION);
    }

    #[test]
    fn abort_is_terminal_and_corrupted_checkpoints_are_rejected() {
        let mut sm = IndexBuildStateMachine::plan(id(), table(), Version(10)).unwrap();
        sm.advance_chunk(Some(b"k01".to_vec()), 1, 64).unwrap();
        sm.abort("table dropped during backfill").unwrap();
        assert!(sm.phase().is_terminal());
        assert!(!sm.is_serving_at(Version(100)));
        assert_eq!(sm.abort("again").unwrap_err().code, INVALID_TRANSITION);
        assert_eq!(sm.begin_catchup().unwrap_err().code, INVALID_TRANSITION);

        // Tampering with a single byte of an encoded checkpoint fails integrity verification.
        let mut bytes = sm.checkpoint().encode_bytes();
        bytes[12] ^= 0xFF;
        assert_eq!(IndexBuildCheckpoint::decode_bytes(&bytes).unwrap_err().code, INVALID_CHECKPOINT);

        // Constructing a semantically invalid checkpoint fails validation.
        let bogus = IndexBuildCheckpoint {
            format_version: CHECKPOINT_FORMAT_VERSION,
            checkpoint_seq: 1,
            table: table(),
            start_cut: Version(50),
            rows_indexed: 10,
            bytes_indexed: 100,
            chunks_completed: 1,
            delta_events_applied: 0,
            phase: IndexBuildPhase::Backfilling {
                index_id: id(),
                table: table(),
                start_cut: Version(50),
                cursor: None,
                rows_indexed: 10,
                bytes_indexed: 100,
                chunks_completed: 1,
            },
        };
        assert_eq!(IndexBuildStateMachine::from_checkpoint(bogus).unwrap_err().code, INVALID_CHECKPOINT);
    }
}
