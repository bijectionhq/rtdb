//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<scope>/<hh>/<log:032x>`, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_log::terminal_register` around it:
//!
//! | Event | Head | Around it |
//! | --- | --- | --- |
//! | create | `Heads::birth` → `Sealed` at position 0 | `unbound` timer before; bind the name after; re-check the head |
//! | wake | `Sealed → Open{me}` | `awake` timer before the CAS; install and append only after it |
//! | park | `Open → Sealed{root digest, through = E}` | the root object is stored and read back, and folded obligations are armed, before the CAS |
//! | planned move, failover | `Open → Open{other}` | the old writer fences first (move); `awake` timer before the CAS; Logkeeper's sweep destroys a displaced segment's key |
//! | adapter handoff | `Open{old}@v → Open{successor}@v+1` | the old writer withdraws (storage); the successor's seal expects `v` and covers itself as a takeover does |
//! | self-seal | `Open{S, me} → Open{S′, me}` | the writer saw `Fenced` or lost a member; withdraw its capability, `Withdrawn::reseal`, fresh writer |
//! | drop | `→ Ended{Closed, memo: empty}` | `dispose` timer before; name `Dropped` after |
//! | pool move | `Sealed`, owner A → owner B | A selects the move, B takes the head and binds the name; control updates the route |
//! | fork | (parent's edge and root by storage) | `fork` timer before; child `Sealed` at position 0 of its own log, on its stored fork root; name; close the edge |
//! | restore | hot: an append under the writer; cold: `Sealed{R} → Sealed{R′}` | `keep_as` forks first |
//! | split | `→ Ended{Closed}`, the children in the annex | every child is born on its stored root before the CAS |
//! | declared loss | `Open → Ended{Lost}`, `D′` in the annex | operator evidence, `D′` as a `DeclaredLoss` fork before the CAS |
//!
//! Each event's decision is a pure function of the head and evidence it read ([`decide`]); [`lifecycle`] executes it.
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision's CAS. Timers are
//! create-only, never seal, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act under the seal rules ([`rtdb_cell_due::due_runner`]).
//!
//! The registers and timers are inert (T9): every act re-reads the head it depends on, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod due_signing;
pub mod edge;
pub mod errors;
pub mod head_objects;
pub mod logkeeper_logs;
#[cfg(any(test, feature = "sim"))]
pub mod recovery_key_bucket;
pub mod second_key_bucket;
pub mod admin;
pub mod agent;
pub mod analytical_pool;
pub mod control;
pub mod cut_views;
pub mod damaged_receipts;
pub mod databases;
pub mod decide;
mod disposal;
pub use disposal::destroyed_store_answers;
pub(crate) mod fresh;
pub mod floor_evidence;
pub mod seal_history;
pub mod head_access;
pub mod keeper_releases;
pub mod pool_feed;
pub mod head_evidence;
pub mod handoff;
pub mod kept_seal;
pub mod seat;
pub mod lifecycle;
pub mod followers;
mod passes;
pub mod pool_kek;
pub mod pool_reads;
pub mod read_only_reclaim;
pub mod peer;
pub mod probe;
pub mod residency;
pub mod store_admission;
pub mod zone_peers;

use rtdb_log::PoolLog;
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

fn fresh_uuid(entropy: &dyn logkeeper_effects::Entropy) -> Result<uuid::Uuid> {
    rtdb_effects::entropy::uuid_from(entropy).map(uuid::Uuid::from_bytes).map_err(|_| rtdb_value::errors::entropy_failed())
}

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
#[async_trait::async_trait]
pub trait PoolLogs: Send + Sync {
    async fn of(&self, pool: &Pool) -> Result<PoolLog>;
}

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod serving_tests;

pub mod node_dues;
#[cfg(test)]
mod row_deadline_tests;
