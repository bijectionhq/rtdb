//! The N-shard testkit (SHARD-v1 §10, §11 F11): N shard writers in one process over home's single stage-1 log, the
//! faults a sharded database must survive, the laws its histories must keep, the matrix that runs a scenario at
//! N ∈ {1, 2, 4}, and the N = 1 differential against today's frames, keyring names and roots.
//!
//! - [`harness`] runs a seeded workload over N shards: a home sequencer that grants versions and times to arrived
//!   work (V2), shards that resolve serially at their grants and send their frames to home, and home appending each
//!   frame to the shared log only while both its epochs are current (V9). Faults: a slow shard (pause and resume), a
//!   dead shard, dropped frames and acknowledgements, home failover, and late frames after an epoch bump. A seed
//!   replays the same run, and a failing run's action plan shrinks to a shorter one that breaks the same law.
//! - [`laws`] checks a recorded [`history::History`]: V1, V2 (strict serializability), V3, V5, V9 and L-Serial (the
//!   applied state is the serial fold in version order). The checks read only the history, so they apply unchanged to
//!   a history the runtime's `ShardWriter` records.
//! - [`runtime`] records a history from the real stage-1 runtime (home over a log in memory and one `ShardWriter` per
//!   shard) under the same fault plans, splits and merges, so the laws judge the runtime as they judge the model.
//! - [`matrix`] runs one scenario at every shard count with random placements of the declared `PLACE BY` tables.
//! - [`differential`] records N = 1 workloads and compares their frames, keyring unit names and root units against
//!   golden fixtures captured from a build before the SHARD changes.
//!
//! Every frame the harness appends is a real v3 frame header (`rtdb_log::frame_header`), and every placed row's iid
//! and place come from the lineage keys (`rtdb_keys::lineage`), so the model exercises the formats the runtime writes.

pub mod differential;
pub mod harness;
pub mod history;
pub mod laws;
pub mod matrix;
pub mod placement;
pub mod rng;
pub mod runtime;
pub mod workload;

#[cfg(test)]
mod runtime_tests;
#[cfg(test)]
mod tests;
