//! Lifecycle acts on the wire: what the control process asks a node of a pool to run on its [`CellLifecycle`], and
//! the answer. Every act is idempotent (SPEC r4 §3.3 "Safe by"), so the control process resends one after any
//! unknown outcome, and follows `Redirect` to the writer and `Elsewhere` to another pool.
//!
//! Only certificates of the cell's control pool may send an act (`peer::admits`); a node runs it in its own pool, under its
//! own IAM grants, so the control process never writes `head/` or `name/` itself.

use std::time::Duration;

use rtdb_directory::{Db, Pool, SurvivingCut};
use rtdb_logkeeper::log::WriterKey;
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::edge::writer_digest;
use super::decide::{LossEvidence, Outcome};
use super::lifecycle::CellLifecycle;
use super::seam::{ForkAt, RestoreMark, RestorePoints, SourceDeclaration};

/// One lifecycle act a node runs on its own pool's lifecycle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "act", rename_all = "snake_case", deny_unknown_fields)]
pub enum Act {
    /// Create (born `Cold{empty}`) and bind `name`, keeping `window_secs` of history, or the route's tier's default.
    Create {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        /// The new database's id, when the caller planned it ([`CellLifecycle::create_as`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        db: Option<Db>,
        /// The source the new database is born bound to, which needs a planned `db`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<SourceDeclaration>,
    },
    /// Drop: `dispose` timer, `seal(End)`, then the name `Dropped`.
    Drop { name: String },
    /// Fork `parent → child`, as of `as_of_micros` or at the head. The child is born keeping `window_secs` of history,
    /// or the parent's window, at most the child's tier's cap.
    Fork {
        parent: String,
        child: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        /// Fork exactly at this commit position of the parent instead (the adapter's `ForkRequest.at`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at_position: Option<u64>,
        /// The child's id, when the caller planned it ([`CellLifecycle::fork_as`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        db: Option<Db>,
    },
    /// Restore in place to `as_of_micros`; with `keep_as`, the undone head is first forked to a database bound to it.
    Restore {
        name: String,
        as_of_micros: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_as: Option<String>,
        /// The kept fork's id, when the caller planned it ([`CellLifecycle::restore_as`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// Pool move steps 1 and 2, in the old pool.
    MoveOut { name: String, to: Pool },
    /// Pool move steps 3 and 4, in the new pool.
    AdoptMoved { name: String, from: Pool, db: Db },
    /// Pool move step 6, in the old pool, once the route moved.
    MarkMoved { name: String, to: Pool },
    /// Declared loss, on the operator's evidence that the lost keepers' instances are terminated. `keepers` are the
    /// lost members' keeper ids in hex, as the segment's genesis names them. `successor` is the caller's planned `D′`;
    /// `step` is which half of the declaration this act runs.
    DeclareLost {
        name: String,
        keepers: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
        successor: Db,
        step: LossStep,
    },
    /// O7: set the history window to `window_secs`, on the writer (waking a parked database).
    SetHistoryWindow { name: String, window_secs: u64 },
    /// O7: the readable floor and restorable range, read on the writer (waking a parked database).
    RestorePoints { name: String },
    /// Bind the external source on the writer (waking a parked database), at `cursor` or from upstream's start, as the
    /// writer's own `BindSource` under `retry_key`.
    BindSource {
        name: String,
        retry_key: Vec<u8>,
        source: SourceDeclaration,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<rtdb_db::SourceCursor>,
    },
    /// Stop the external source on the writer (waking a parked database), as its own `UnbindSource` under `retry_key`.
    UnbindSource { name: String, retry_key: Vec<u8> },
}

/// The halves of a declared loss, which the control process records the loss between.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStep {
    /// Make `D′` and answer the prefix it shares with `D` ([`CellLifecycle::prepare_loss`]); decides nothing.
    Prepare,
    /// Seal `D` lost to `D′` and move the name ([`CellLifecycle::seal_loss`]).
    Seal,
}

impl Act {
    /// The name the act is about: the edge ranks the pool's nodes for its database.
    pub fn name(&self) -> &str {
        match self {
            Self::Create { name, .. } | Self::Drop { name } | Self::Restore { name, .. } | Self::MoveOut { name, .. }
            | Self::AdoptMoved { name, .. } | Self::MarkMoved { name, .. } | Self::DeclareLost { name, .. }
            | Self::SetHistoryWindow { name, .. } | Self::RestorePoints { name } | Self::BindSource { name, .. }
            | Self::UnbindSource { name, .. } => name,
            Self::Fork { parent, .. } => parent,
        }
    }
}

/// [`Outcome`] on the wire: a writer is named by its key digest, as member records advertise it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Answered {
    Done,
    Created { db: Db },
    Writing { db: Db },
    Redirect { writer: String },
    Elsewhere { pool: Pool },
    Gone,
}

/// A node's answer to an [`Act`]: the outcome; for a restore with `keep_as`, the database that keeps the undone head;
/// for `RestorePoints`, the points; for a restore, its marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acted {
    pub outcome: Answered,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Db>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub points: Option<RestorePoints>,
    /// For a restore that changed the database, its marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<RestoreMark>,
    /// For a fork at a position, the system time of the parent's cut there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut_time_micros: Option<i64>,
    /// For a declared loss that made a successor, the prefix the lost database and the successor share.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surviving: Option<SurvivingCut>,
    /// For a source binding, the position of the record that bound it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_at: Option<u64>,
}

impl From<Outcome> for Answered {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Done => Self::Done,
            Outcome::Created { db } => Self::Created { db },
            Outcome::Writing { db } => Self::Writing { db },
            Outcome::Redirect { writer } => Self::Redirect { writer: writer_digest(writer) },
            Outcome::Elsewhere { pool } => Self::Elsewhere { pool },
            Outcome::Gone => Self::Gone,
        }
    }
}

impl Answered {
    /// Back to the lifecycle's [`Outcome`]; a malformed writer digest is refused.
    pub fn outcome(&self) -> Result<Outcome> {
        Ok(match self {
            Self::Done => Outcome::Done,
            Self::Created { db } => Outcome::Created { db: *db },
            Self::Writing { db } => Outcome::Writing { db: *db },
            Self::Redirect { writer } => Outcome::Redirect {
                writer: parse_writer(writer)
                    .ok_or_else(|| Anomaly::incorrect("rtdb.multi/writer-key", format!("{writer} is not a writer key digest")))?,
            },
            Self::Elsewhere { pool } => Outcome::Elsewhere { pool: pool.clone() },
            Self::Gone => Outcome::Gone,
        })
    }
}

/// The writer key a member record's `key_digest` names.
pub fn parse_writer(hex: &str) -> Option<WriterKey> {
    if hex.len() != 64 { return None; }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(WriterKey(key))
}

/// A keeper id as an operator writes it: the hex of its 128-bit id, with or without hyphens.
pub fn parse_keeper(text: &str) -> Result<u128> {
    u128::from_str_radix(&text.replace('-', ""), 16)
        .map_err(|_| Anomaly::incorrect("rtdb.multi/keeper-id", format!("{text} is not a keeper id")))
}

/// Runs one act on this node's lifecycle.
pub async fn run(lifecycle: &CellLifecycle, act: Act) -> Result<Acted> {
    let plain = |outcome: Outcome| Acted {
        outcome: outcome.into(), kept: None, points: None, restored: None, cut_time_micros: None, surviving: None, bound_at: None,
    };
    Ok(match act {
        Act::Create { name, window_secs, db, source } => {
            plain(lifecycle.create_windowed_as(&name, window_secs.map(Duration::from_secs), db, source).await?)
        }
        Act::Drop { name } => plain(lifecycle.drop_name(&name).await?),
        Act::Fork { parent, child, as_of_micros, window_secs, at_position, db } => {
            let from = at_position.map_or_else(|| ForkAt::as_of(as_of_micros), ForkAt::Position);
            let outcome = lifecycle.fork_windowed_as(&parent, &child, from, window_secs.map(Duration::from_secs), db).await?;
            let cut_time_micros = match (&outcome, at_position) {
                (Outcome::Created { .. }, Some(position)) => lifecycle.cut_time(&parent, position).await?,
                _ => None,
            };
            Acted { cut_time_micros, ..plain(outcome) }
        }
        Act::Restore { name, as_of_micros, keep_as, kept } => {
            let (outcome, kept, restored) = lifecycle.restore_as(&name, as_of_micros, keep_as.as_deref(), kept).await?;
            Acted { kept, restored, ..plain(outcome) }
        }
        Act::MoveOut { name, to } => plain(lifecycle.move_out(&name, &to).await?),
        Act::AdoptMoved { name, from, db } => plain(lifecycle.adopt_moved(&name, &from, db).await?),
        Act::MarkMoved { name, to } => plain(lifecycle.mark_moved(&name, &to).await?),
        Act::DeclareLost { name, keepers, terminated, statement, confirmed, successor, step } => {
            let keepers = keepers.iter().map(|keeper| parse_keeper(keeper)).collect::<Result<Vec<_>>>()?;
            let evidence = LossEvidence { keepers, terminated, statement, confirmed };
            match step {
                LossStep::Prepare => {
                    let (outcome, surviving) = lifecycle.prepare_loss(&name, &evidence, successor).await?;
                    Acted { surviving, ..plain(outcome) }
                }
                LossStep::Seal => plain(lifecycle.seal_loss(&name, &evidence, successor).await?),
            }
        }
        Act::SetHistoryWindow { name, window_secs } => plain(lifecycle.set_history_window(&name, Duration::from_secs(window_secs)).await?),
        Act::RestorePoints { name } => {
            let (outcome, points) = lifecycle.restore_points(&name).await?;
            Acted { points, ..plain(outcome) }
        }
        Act::BindSource { name, retry_key, source, cursor } => {
            let (outcome, bound_at) = lifecycle.bind_source(&name, retry_key, source, cursor).await?;
            Acted { bound_at, ..plain(outcome) }
        }
        Act::UnbindSource { name, retry_key } => plain(lifecycle.unbind_source(&name, retry_key).await?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_round_trip_with_the_writer_as_its_digest() {
        let writer = WriterKey([7; 32]);
        for outcome in [
            Outcome::Done, Outcome::Gone, Outcome::Redirect { writer }, Outcome::Elsewhere { pool: Pool::new("b") },
            Outcome::Created { db: Db(uuid::Uuid::from_u128(1)) },
        ] {
            let wire = serde_json::to_string(&Answered::from(outcome.clone())).unwrap();
            assert_eq!(serde_json::from_str::<Answered>(&wire).unwrap().outcome().unwrap(), outcome);
        }
        assert!(Answered::Redirect { writer: "zz".into() }.outcome().is_err());
    }

    #[test]
    fn a_create_or_fork_without_a_window_keeps_its_old_wire_shape() {
        let act: Act = serde_json::from_str(r#"{"act":"create","name":"n"}"#).unwrap();
        assert_eq!(act, Act::Create { name: "n".into(), window_secs: None, db: None, source: None });
        assert_eq!(serde_json::to_string(&act).unwrap(), r#"{"act":"create","name":"n"}"#);
        let act: Act = serde_json::from_str(r#"{"act":"fork","parent":"p","child":"c","window_secs":3600}"#).unwrap();
        assert_eq!(act, Act::Fork { parent: "p".into(), child: "c".into(), as_of_micros: None, window_secs: Some(3_600), at_position: None, db: None });
    }
}
