//! The one list of Logkeeper's contract that crates above the log may name.
//!
//! A crate that `tools/crate-graph/ideal.py` quarantines has no edge to `logkeeper-contract` in production, so whatever it
//! reads of a head, a checkpoint or a seal is named here. These are Logkeeper's own types and not copies of them: a Logkeeper
//! change still reaches whoever names one. Add nothing here that an RTDB type can say. [`crate::head_snapshot`] is that
//! type for a caller that decides by a head's revision and annex alone.

/// Addresses and positions.
pub use logkeeper_contract::{DbId, DbRef, HeadVersion, KeyDigest, Lsn, PoolId, PoolName, SegmentId};
/// Heads, and the cuts and endings they record.
pub use logkeeper_contract::{ColdImage, Cut, DurablePoint, EndCause, Head, MAX_SPLIT_SUCCESSORS, Predecessor, RootBasis, Versioned};
/// Signed evidence of segments, batches and checkpoints.
pub use logkeeper_contract::{
    BATCH_SEAL_BYTES, BatchSeal, Checkpoint, CheckpointEvidence, Digest32, DurableTimeFact, EMPTY_CHAIN, EvidenceVerifier,
    MAX_APPEND_RECORDS, PlainCommitmentPath, Replication, SegmentGenesis, SegmentRef, chain_base, digest_eq, root_digest,
};
/// The port through which Logkeeper asks for a root, and its answers.
pub use logkeeper_contract::{BoxFuture, FetchedRoot, HeadReads, RootFetch, RootLookup, RootReference};
/// Refusals, which [`crate::refusal`] maps to anomalies.
pub use logkeeper_contract::{Refusal, WriteError};
/// What a test support module needs to seat a writer.
#[cfg(any(test, feature = "test-fixtures"))]
pub use logkeeper_contract::{Next, SealEnvelope, Sealed};
