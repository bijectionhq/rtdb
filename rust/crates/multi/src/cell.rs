//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<pool>/<hh>/<db>`, through Logkeeper's seal
//! (`rtdb_journal_logkeeper::log::Log`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_directory::registers` around it:
//!
//! | Event | Head | Around it |
//! | --- | --- | --- |
//! | create | `Log::create` → `Cold{empty}` | `unbound` timer before; bind the name after; re-check the head |
//! | wake | `Cold → Hot{me}` | `awake` timer before the CAS; install and append only after it |
//! | park | `Hot → Cold{root, through = E}` | folded obligations armed before the CAS |
//! | planned move, failover | `Hot → Hot{other}` | the old writer fences first (move); `orphan` timer with the fenced segment's members and `awake` timer before the CAS |
//! | self-seal | `Hot{S, me} → Hot{S′, me}` | the writer saw `Fenced` or lost a member; withdraw, `Won::reseal`, fresh residence |
//! | drop | `→ End{}` | `dispose` timer before; name `Dropped` after |
//! | pool move | `→ End{root, successor: B}` | B adopts the head from the `End`, binds the name; control updates the route |
//! | fork | (parent's edge and root by storage) | `fork` timer before; child `Cold{ForkRoot}`; name; close the edge |
//! | restore | hot: an append under the writer; cold: `Cold{R} → Cold{R′}` | `keep_as` forks first |
//! | declared loss | `Hot → End{successor: D′, lost}` | operator evidence, `D′` as a fork, `lost/<D>` before the CAS |
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision's CAS. Timers are
//! create-only, never seal, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act under the seal rules ([`timers`]).
//!
//! The registers and timers are inert (T9): every act re-reads the head it depends on, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.

pub mod edge;
pub mod fresh;
pub mod lifecycle;
pub mod rank;
pub mod seam;
pub mod timers;
pub mod wire;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use rtdb_directory::{Db, Pool};
use rtdb_journal_logkeeper::log::{DbId, Log, PoolId};
use rtdb_types::{Anomaly, Result};

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
pub trait Logs: Send + Sync {
    fn of(&self, pool: &Pool) -> Result<Arc<dyn Log>>;
}

pub(crate) fn db_id(db: Db) -> DbId { DbId(db.0) }

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))
}

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.as_str()) }

/// The production head registers, through Logkeeper. TODO(r4-api): Logkeeper's r4 `Log` landed (`e296a974`); until the
/// journal-logkeeper mirror (storage's) passes it straight through, every head-register act answers `Unavailable`,
/// so a node starts and serves nothing it would need a head for.
pub fn logkeeper_logs() -> Arc<dyn Logs> { Arc::new(Unshipped) }

struct Unshipped;

impl Logs for Unshipped {
    fn of(&self, _pool: &Pool) -> Result<Arc<dyn Log>> { Ok(Arc::new(Unshipped)) }
}

mod unshipped {
    use bytes::Bytes;
    use rtdb_journal_logkeeper::log::{
        Appended, BoxFuture, DbId, Fresh, HeadVersion, Log, LogError, LogLimits, LogResult, Lsn, Member, Next, Page, Query, Record, SegmentId, SegmentRef,
        Versioned,
    };

    fn unavailable<'a, T: Send + 'a>() -> BoxFuture<'a, LogResult<T>> { Box::pin(async { Err(LogError::Unavailable) }) }

    impl Log for super::Unshipped {
        fn head(&self, _: DbId) -> BoxFuture<'_, LogResult<Versioned>> { unavailable() }
        fn create(&self, _: DbId, _: Bytes) -> BoxFuture<'_, LogResult<Versioned>> { unavailable() }
        fn adopt(&self, _: DbId, _: Bytes, _: Lsn, _: Lsn) -> BoxFuture<'_, LogResult<Versioned>> { unavailable() }
        fn seal(&self, _: DbId, _: HeadVersion, _: Next) -> BoxFuture<'_, LogResult<Versioned>> { unavailable() }
        fn reseal(&self, _: DbId) -> BoxFuture<'_, LogResult<Versioned>> { unavailable() }
        fn limits(&self) -> Option<LogLimits> { None }
        fn needs_reseal(&self, _: SegmentId) -> bool { false }
        fn append<'a>(&'a self, _: &'a SegmentRef, _: Lsn, _: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> { unavailable() }
        fn query<'a>(&'a self, _: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> { unavailable() }
        fn fresh(&self, _: DbId) -> BoxFuture<'_, LogResult<Fresh>> { unavailable() }
        fn genesis<'a>(&'a self, _: SegmentId, _: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> { unavailable() }
        fn predecessor<'a>(&'a self, _: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> { unavailable() }
        fn read<'a>(&'a self, _: &'a SegmentRef, _: Lsn, _: usize) -> BoxFuture<'a, LogResult<Page>> { unavailable() }
        fn fence<'a>(&'a self, _: &'a SegmentRef) -> BoxFuture<'a, LogResult<Lsn>> { unavailable() }
        fn trim<'a>(&'a self, _: &'a SegmentRef, _: Lsn) -> BoxFuture<'a, LogResult<()>> { unavailable() }
        fn drop_segment<'a>(&'a self, _: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> { unavailable() }
    }
}
