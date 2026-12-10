//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<pool>/<hh>/<db>`, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_store::directory::registers` around it:
//!
//! | Event | Head | Around it |
//! | --- | --- | --- |
//! | create | `Heads::birth` → `Cold(Empty)` | `unbound` timer before; bind the name after; re-check the head |
//! | wake | `Cold → Hot{me}` | `awake` timer before the CAS; install and append only after it |
//! | park | `Hot → Cold{root, through = E}` | folded obligations armed before the CAS |
//! | planned move, failover | `Hot → Hot{other}` | the old writer fences first (move); `orphan` timer with the fenced segment's members and `awake` timer before the CAS |
//! | adapter handoff | `Hot{old}@v → Hot{successor}@v+1` | the old writer withdraws (storage); the successor's seal expects `v` and covers itself as a takeover does |
//! | self-seal | `Hot{S, me} → Hot{S′, me}` | the writer saw `Fenced` or lost a member; withdraw its capability, `Withdrawn::reseal`, fresh writer |
//! | drop | `→ End{Terminal, memo: empty}` | `dispose` timer before; name `Dropped` after |
//! | pool move | `→ End{root, Moved{to: B}}` | B adopts the head from the `End`, binds the name; control updates the route |
//! | fork | (parent's edge and root by storage) | `fork` timer before; child `Cold{ForkRoot}`; name; close the edge |
//! | restore | hot: an append under the writer; cold: `Cold{R} → Cold{R′}` | `keep_as` forks first |
//! | declared loss | `Hot → End{Lost{successor: D′}}` | operator evidence, `D′` as a `DeclaredLoss` fork before the CAS |
//!
//! Each event's decision is a pure function of the head and evidence it read ([`decide`]); [`lifecycle`] executes it.
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision's CAS. Timers are
//! create-only, never seal, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act under the seal rules ([`timers`]).
//!
//! The registers and timers are inert (T9): every act re-reads the head it depends on, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.

#![recursion_limit = "256"]

pub const DEFAULT_EXECUTION_MEMORY_BYTES: usize = 512 * 1024 * 1024;

pub(crate) fn wall_millis(wall: &dyn rtdb_effects::WallClock) -> i64 {
    wall.now().as_millis().max(0)
}

pub mod errors;
pub mod adapter_lifecycle;
pub(crate) mod admin;
pub mod agent;
pub mod control;
pub mod grant_roots;
pub mod database_handle;
pub mod databases;
pub mod decide;
pub mod due;
pub mod due_queue;
pub mod due_runner;
pub mod fired_dues;
mod erasure_bridge;
pub use erasure_bridge::{CollectionParts, DomainCollection, ReadOnlyReclaim, TerminalRetentionReader, erasure_options};
pub(crate) mod fresh;
pub mod head_access;
pub mod head_evidence;
pub mod handoff;
pub mod pool_envelope;
pub mod pool_feed;
pub mod seal_history;
pub mod shard_node;
pub mod seat;
pub mod standing;
pub mod lifecycle;
pub mod log_registers;
pub use adapter_lifecycle::{ErasureState, PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState};
pub use rtdb_writer::{FloorClamp, FloorHolder, FloorRaise};
mod local_catalog;
pub use local_catalog::{LocalAttachment, LocalCatalog, LocalCatalogDriver, LocalPlacement, PlacedOpenPermit, OpenDatabases, PlacementAt, PlacementToken, Reopen};
pub mod followers;
pub mod pool_reads;
pub mod peer;
pub mod peer_protocol;
pub(crate) mod rank;
pub mod records;
pub mod registers;
pub mod replica;
pub mod residency;
pub mod routing;
pub mod membership;
pub mod zone_peers;

use logkeeper_contract::PoolId;
use rtdb_log::PoolLog;
use rtdb_store::register::Pool;
use rtdb_value::error::{Anomaly, Result};

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
pub trait PoolLogs: Send + Sync {
    fn of(&self, pool: &Pool) -> Result<PoolLog>;
}

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::from_code(crate::errors::POOL, format!("{pool} is not a pool name")))
}

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.as_str()) }

pub mod name;
pub use name::DatabaseName;
#[cfg(test)]
pub(crate) mod test_support;
