//! The N-shard model (SHARD-v1 §10, §11 F11, SHARD-v2 §2 to §9), moved here from rtdb-testkit with the testkit split (Pass O
//! §3.2): N shard writers over one database each, the faults a sharded database must survive, the laws its histories must
//! keep, and the matrix that runs a scenario at N ∈ {1, 2, 4}.
//!
//! - [`protocol`] runs the SHARD-v2 protocol over a seeded workload and one in-memory database per shard: a home sequencer
//!   that grants versions and times (V1, V2, V11), shards that append their frames to their own databases only while their
//!   epochs are current (V9), the cross-shard `Xact` (X1 to X8) coordinated by any shard, home included, home's `Mark` and
//!   the readers that check completeness against it (V5'), the V6' gate with random placements and `Place` handoffs
//!   between shards (V3), and home failover with a zombie old home and a shard that never registers (V9', §7 condition 5).
//!   Slow, dead and silent shards, lost appends, replies, holds and decisions, and a coordinator or home crashing between
//!   an `Xact` append and its decisions are drawn from the seed; a run replays from its plan and a failing plan shrinks. A
//!   deliberate defect per law is its mutation control. At N = 1 nothing runs but plain grants: no `Mark`, `Xact`, beacon
//!   or epoch record is written.
//! - [`laws`] checks a recorded [`history::History`]: V1, V2 (strict serializability), V3, V4, V5, V5', V6', V7', V9,
//!   V9', V10, V11 and L-Serial (the applied state is the serial fold in version order). The checks read only the history, so they apply unchanged to
//!   a history the runtime's `ShardWriter` records.
//! - [`runtime`] records a history from the real runtime (home over a log in memory that holds home's stream alone, and
//!   one `ShardWriter` per shard, each shard other than home over its own database in memory, SHARD-v2 §2) under fault
//!   plans, splits and merges, so the laws judge the runtime as they judge the model. Its history's log merges the
//!   databases' frames in the order they landed. It carries the row workload: a read of the placed rows (V5), and the
//!   applied state of every shard (L-Serial), which the protocol model, whose transactions fold no rows, does not.
//! - [`matrix`] runs one scenario at every shard count with random placements of the declared `PLACE BY` tables.
//!
//! - [`differential`] holds the N = 1 differential against today's frames, keyring names and roots (SHARD-v1 §10),
//!   with golden fixtures in `rust/crates/writer/tests/fixtures/shard-n1`.
//!
//! Every frame the protocol model appends is a real v3 frame header (`rtdb_history::frame_header`), and every placed row's iid
//! and place come from the lineage keys (`rtdb_keys::lineage`), so the model exercises the formats the runtime writes.

pub mod differential;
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
