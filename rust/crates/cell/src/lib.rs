//! Names, routes, members, timers and the lifecycle of the databases of one cell.
//!
//! The standing that the cell records of a database decides who it belongs to, who has its seat and how it ended. The log decides
//! who can append and where it is parked. Every event reads the standing first and then the log, and writes over the standing that
//! it read ([`observed`]). Around that it writes create-only and compare-and-set registers:
//!
//! | Event | Log | Standing, and what is around it |
//! | --- | --- | --- |
//! | create | born parked on the empty root | `unbound` timer before; the standing is created last; then the name |
//! | wake, failover | a writer opens and takes the log over | `awake` timer before; the seat is recorded before the writer serves |
//! | park | the writer parks it on the root of its end | the root is stored and the folded obligations are armed before; the seat is taken off after |
//! | planned move | the old writer withdraws, the next one opens | the next seat replaces exactly the one that was handed over |
//! | drop | parked | `dispose` timer before; the standing ends; then the name |
//! | pool move | parked by A, then owned by B | A records the cut, B takes the log and binds the name; control updates the route |
//! | fork | the child is born parked on its fork root | `fork` timer before; the child's standing; its name; the edge is closed |
//! | restore | a record under a writer that serves nobody else | the standing admits one restore at a time; same name and id |
//! | declared loss | lost, on the word of an operator | the successor is born first; then the standing ends and names it |
//!
//! Each event's decision is a pure function of what it read ([`decide`]); [`lifecycle`] executes it.
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision is written. Timers are
//! create-only, decide nothing, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act ([`crate::maintenance::due_runner`]).
//!
//! The registers and timers are inert (T9): every act reads the standing it depends on again, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
mod act_begun;
pub mod admin;
pub mod agent;
pub mod analytical_pool;
mod cell_bridge;
pub mod control;
pub mod cut_views;
pub mod damaged_receipts;
pub mod databases;
pub mod decide;
pub mod disposable;
pub mod disposal;
mod family_founder;
pub mod floor_evidence;
pub mod seal_history;
pub mod stored_seal_history;
pub mod head_access;
pub mod head_evidence;
pub mod handoff;
pub mod kept_seal;
pub mod seat;
pub mod lifecycle;
pub mod followers;
mod passes;
mod observed_line;
mod pool_ceiling;
pub mod pool_reads;
pub mod peer;
pub mod observed;
pub mod residency;
mod stage;
pub mod standings;
pub mod store_admission;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod tenure;
pub mod zone_peers;

use rtdb_value::error::Result;

fn fresh_uuid(entropy: &dyn bijection_effects::Entropy) -> Result<uuid::Uuid> {
    rtdb_effects::entropy::uuid_from(entropy).map(uuid::Uuid::from_bytes).map_err(|_| rtdb_value::errors::entropy_failed())
}

#[cfg(any(test, feature = "test-support"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, reason = "Only tests link it, and a fixture that cannot stand ends its test.")]
pub mod test_support;
#[cfg(test)]
mod serving_tests;


mod dues;
pub mod maintenance;
