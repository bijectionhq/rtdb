//! The one list of Logkeeper's contract that crates above the log may name.
//!
//! A crate that `tools/crate-graph/ideal.py` quarantines has no edge to `logkeeper-contract` in production, so whatever it
//! reads of a head, a checkpoint or a seal is named here. These are Logkeeper's own types and not copies of them: a Logkeeper
//! change still reaches whoever names one. Add nothing here that an RTDB type can say. [`crate::head_snapshot`] is that
//! type for a caller that decides by a head's revision and annex alone.

/// Versions, keys and positions. RTDB names a database by [`rtdb_domain::placement::DbRef`].
pub use logkeeper_contract::{HeadVersion, KeyDigest, Lsn, SegmentId};
/// Heads, and the cuts and endings they record. [`crate::ended`] says what an end is to RTDB, and [`crate::RootBasis`] what a
/// root stands on.
pub use {logkeeper_proto::{DurablePoint, EndCause, Head, Predecessor, SealedCut, Versioned}, logkeeper_contract::NO_ROOT};
/// Signed evidence of segments, batches and checkpoints.
pub use {logkeeper_contract::{
    BATCH_SEAL_BYTES, BatchSeal, Checkpoint, CheckpointEvidence, Digest32, EMPTY_CHAIN, EvidenceVerifier, MAX_APPEND_RECORDS,
    PlainCommitmentPath, Replication, chain_base, root_digest,
}, logkeeper_law::DurableTimeFact, logkeeper_proto::{SegmentGenesis, SegmentRef}, logkeeper_primitives::digest_eq};
/// The port that heads are read through.
pub use logkeeper_proto::{AcceptedPage, BoxFuture, CommitPage, CommittedSeal, HeadReads, MAX_COMMITS, ReadResult, StorageAccess};
pub use logkeeper_contract::{KeeperId, LogId, StoreIncarnation};
/// Refusals, which [`crate::refusal`] maps to anomalies.
pub use logkeeper_proto::{Cause, WriteFailure};
/// What a test support module needs to seat a writer.
#[cfg(any(test, feature = "test-fixtures"))]
pub use logkeeper_proto::{Next, SealEnvelope, Sealed};
