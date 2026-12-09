//! The N-shard model (SHARD-v1 §10, §11 F11, SHARD-v2 §2), moved here from rtdb-testkit with the testkit split (Pass O
//! §3.2): N shard writers in one process over one database each, the faults a sharded database must survive, the laws
//! its histories must keep, and the matrix that runs a scenario at N ∈ {1, 2, 4}.
//!
//! - [`harness`] runs a seeded single-place workload over N shards: a home sequencer that grants versions and times to
//!   arrived work (V2), shards that resolve serially at their grants and append their frames to their own databases only
//!   while both their epochs are current (V9). Faults: a slow shard (pause and resume), a
//!   dead shard, dropped frames and acknowledgements, home failover, and late frames after an epoch bump. A seed
//!   replays the same run, and a failing run's action plan shrinks to a shorter one that breaks the same law.
//! - [`protocol`] runs the SHARD-v2 protocol over the same history type: the cross-shard `Xact` (X1 to X8), home's `Mark`
//!   and the readers that check completeness against it, the V6' gate and its lost global appends, and home failover with
//!   a zombie old home and a shard that never registers, with a deliberate defect per law.
//! - [`laws`] checks a recorded [`history::History`]: V1, V2 (strict serializability), V3, V4, V5, V5', V6', V7', V9,
//!   V9', V10, V11 and L-Serial (the applied state is the serial fold in version order). The checks read only the history, so they apply unchanged to
//!   a history the runtime's `ShardWriter` records.
//! - [`runtime`] records a history from the real runtime (home over a log in memory that holds home's stream alone, and
//!   one `ShardWriter` per shard, each shard other than home over its own database in memory, SHARD-v2 §2) under the same
//!   fault plans, splits and merges, so the laws judge the runtime as they judge the model. Its history's log merges the
//!   databases' frames in the order they landed. The [`harness`] stays a model of the sequencing protocol: it simulates
//!   one arrival-ordered log, which orders the frames of every stream the way the merged log of a run does.
//! - [`matrix`] runs one scenario at every shard count with random placements of the declared `PLACE BY` tables.
//!
//! - [`differential`] holds the N = 1 differential against today's frames, keyring names and roots (SHARD-v1 §10),
//!   with golden fixtures in `rust/crates/writer/tests/fixtures/shard-n1`.
//!
//! Every frame the harness appends is a real v3 frame header (`rtdb_log::frame_header`), and every placed row's iid
//! and place come from the lineage keys (`rtdb_keys::lineage`), so the model exercises the formats the runtime writes.

pub mod differential;
pub mod harness;
pub mod history;
pub mod laws;
pub mod matrix;
pub mod placement;
pub mod protocol;
pub mod rng;
pub mod runtime;
pub mod workload;

mod differential_tests;
mod protocol_tests;
mod runtime_tests;
mod tests;
