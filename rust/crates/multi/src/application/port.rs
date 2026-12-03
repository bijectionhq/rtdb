//! What the name lifecycle needs from this node's agent, as narrow ports.
//!
//! The lifecycle reads and writes P4 through `rtdb_directory::names` and
//! observes and creates logs through the node's `Keepers` directly. Every act
//! on an existing incarnation goes through its holder: this node's `activate`
//! ([`Holders`]) and the holding it returns ([`Holding`]), which the agent
//! implements.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use rtdb_lineage::{Digest, Inc};
use rtdb_types::Result;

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
    /// The newest retained root at or below `at`, or the head's after a
    /// flush when `None`: its position and top-page digest (SPEC §5.7 fork
    /// step 2). The root is held for 15 minutes; with none retained the call
    /// refuses `rtdb/basis-retired` before any effect (SPEC §5.9 step 0).
    fn retained_root(&self, at: Option<u64>) -> Fut<'_, (u64, Digest)>;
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
}

/// This node's agent: the one `activate` path.
pub trait Holders: Send + Sync {
    fn activate(&self, inc: Inc) -> Fut<'_, Activation>;
}
