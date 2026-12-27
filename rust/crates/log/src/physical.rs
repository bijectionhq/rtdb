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
pub use logkeeper_contract::{DurablePoint, EndCause, Head, NO_ROOT, Predecessor, SealedCut, Versioned};
/// Signed evidence of segments, batches and checkpoints.
pub use logkeeper_contract::{
    BATCH_SEAL_BYTES, BatchSeal, Checkpoint, CheckpointEvidence, Digest32, DurableTimeFact, EMPTY_CHAIN, EvidenceVerifier,
    MAX_APPEND_RECORDS, PlainCommitmentPath, Replication, SegmentGenesis, SegmentRef, chain_base, digest_eq, root_digest,
};
/// The port that heads are read through.
pub use logkeeper_contract::{AcceptedPage, BoxFuture, HeadReads, ReadResult};
/// Refusals, which [`crate::refusal`] maps to anomalies.
pub use logkeeper_contract::{ObjectOperation, Refusal, WriteError};
/// What a test support module needs to seat a writer.
#[cfg(any(test, feature = "test-fixtures"))]
pub use logkeeper_contract::{Next, SealEnvelope, Sealed};
