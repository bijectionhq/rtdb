//! What the name lifecycle needs from this node's agent, as narrow ports.
//!
//! The lifecycle reads and writes P4 through `rtdb_directory::names` and
//! observes and creates logs through the node's `Keepers` directly. Every act
//! on an existing incarnation goes through its holder: this node's `activate`
//! ([`Holders`]) and the holding it returns ([`Holding`]), which the agent
//! implements.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use rtdb_db::ForkFrom;
use rtdb_lineage::{Digest, Inc};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};

pub type Fut<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The outcome of `activate(inc)` on this node (SPEC §5.1 A5 to A8).
pub enum Activation {
    /// This node holds the `Writer` tenure and has installed the database.
    Held(Arc<dyn Holding>),
    /// Another node holds it, or was released to (`released_to`,
    /// `holder_node`); run the request there.
    Redirect(Option<String>),
    /// The log ended or never existed.
    Gone,
}

/// One of this node's holdings, as lifecycle steps act through it. Every act
/// is under the holding's own tenure, so a fenced holder's act is refused by
/// the keepers.
pub trait Holding: Send + Sync {
    /// Opens the fork edge to `child` in this database's lineage manifest,
    /// then reads the root the fork starts from (IDEAL §7 steps 1 and 2): its
    /// position, top-page digest and, for a fork as of a time below the head,
    /// the cap in microseconds. The root is held until the edge closes; with
    /// none retained the call refuses `rtdb/basis-retired`.
    fn fork_root(&self, child: &str, from: ForkFrom) -> Fut<'_, (u64, Digest, Option<i64>)>;
    /// Releases the root's hold and closes the fork edge to `child` once its
    /// pin or its abort settled it.
    fn close_fork_edge(&self, child: &str) -> Fut<'_, ()>;
    /// Pins the root announced at exactly `at` for `child`: registers the
    /// pin in the parent's root registry and appends `Fork{child, at, root}`
    /// (SPEC §5.7 step 3). Returns the pin; a repeat for the child returns its
    /// first pin, and a different `at` refuses `rtdb/fork-conflict`.
    fn fork(&self, child: Inc, at: u64) -> Fut<'_, (u64, Digest)>;
    /// Closes the view, stops appends, then `end(dispose = true)` at the
    /// head: the final grant of the incarnation (SPEC §5.8 step 2).
    fn end(&self) -> Fut<'_, ()>;
    /// `extend` onto `Placement{same journal, writer_scope = reader_scope =
    /// {cell, pool}}` under this tenure, then `release(None)` (SPEC §5.12
    /// step 2).
    fn extend(&self, cell: &str, pool: &str) -> Fut<'_, ()>;
    /// O7: appends `HistoryWindow` under this tenure unless the log's window
    /// already is `window`; refuses `rtdb.multi/history-window` past 35 days.
    fn set_history_window(&self, window: Duration) -> Fut<'_, ()>;
    /// Read only: how far back an as-of read reaches, and, separately, the
    /// points a restore or fork can land on now (SPEC §5.9, limit 12). Until
    /// EG-W4 these are two different sets: reads reach back to
    /// `history_floor()`, restore and fork land only on a retained `Announce`
    /// with `through ≤ cut`. The window is never a restore range.
    fn restore_points(&self) -> Fut<'_, RestorePoints>;
    /// The system time, in microseconds, of the newest retained root at or
    /// below the position `cut`: what `Request::Restore{cut}` restores to.
    /// Refuses `rtdb/basis-retired` as `fork_root` does.
    fn cut_time(&self, cut: u64) -> Fut<'_, i64>;
    /// SPEC §5.9, in place: restores the same incarnation, on the same
    /// journal with the same keys, as of its system time `as_of_micros`,
    /// appending `Restored{cap, at, root, kept}` with the masking bit
    /// (CONTRACT §5a), then seals this holding's tenure. With `keep_undone`,
    /// the name for a fork keeping the pre-restore head, the same record pins
    /// that head's root for the fork, whose incarnation is derived from this
    /// one and the name, so no kept fork exists without its name; `kept`
    /// reports both. Idempotent: when the head's last `Restored` is already
    /// at `as_of_micros`, it answers that record and changes nothing. The
    /// holding ends: the next activation installs the restored head.
    fn restore_to(&self, as_of_micros: i64, keep_undone: Option<String>) -> Fut<'_, Restored>;
}

/// The answer to an in-place restore: the head's `Restored` record.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Restored {
    /// The system time, in microseconds, the database now reads as of.
    pub cap: i64,
    /// The `through` of the root the restore starts from.
    pub at: u64,
    /// That root's top-page digest.
    pub root: Digest,
    /// With `keep_undone`, the fork that holds the pre-restore head and the
    /// name to bind it to. Its basis is `{parent: the restored incarnation,
    /// at, root, cap: None}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Kept>,
}

/// The fork an in-place restore keeps the undone head in, and its name.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Kept {
    pub inc: Inc,
    pub name: String,
}

/// The answer to `Request::RestorePoints`: the readable floor and the
/// restorable range, reported apart (SPEC §5.9).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RestorePoints {
    /// How far back an as-of read reaches.
    pub readable_floor: ReadableFloor,
    /// The system times a fork or restore can land on now (EG-W4: any cut in
    /// the range, as a fork of the current root capped at the cut).
    pub restorable: RestorableRange,
}

/// `MultiDatabase::history_floor()` and the window in effect (O7).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReadableFloor {
    /// The earliest system time an as-of read can reach, UTC microseconds.
    pub system_time_micros: i64,
    /// The history window the log holds, in seconds.
    pub history_window_secs: u64,
}

/// `MultiDatabase::restorable_range()`: every system time from `from` to
/// `through` (UTC microseconds, inclusive) is restorable.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RestorableRange {
    pub from_micros: i64,
    pub through_micros: i64,
}

/// This node's agent: the one `activate` path.
pub trait Holders: Send + Sync {
    fn activate(&self, inc: Inc) -> Fut<'_, Activation>;
    /// Records in the storage domain that `from` was declared lost and is succeeded by `successor`
    /// (`DomainStorage::declare_lost`, `lost/<from>`): erasure scope then follows the loss. Idempotent for the same
    /// successor; refuses `rtdb.multi/lost-successor` for another. A declared loss writes it before its decision.
    fn declare_lost(&self, from: Inc, successor: Inc) -> Fut<'_, ()>;
}
