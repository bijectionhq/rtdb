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
/// Writer installation, append and recovery evidence.
pub use logkeeper_contract::{FenceCertificate, Generation, Member, PlainBatch, Record, SignedPosition};
pub use logkeeper_proto::{
    AppendExpectation, HeldVotes, LossEvidence, NamedCheckpoint, Next, Pending, Sealed, Unknown, UnknownCause,
    VerifiedAppendError, Writer,
};
/// Test fixtures construct keeper evidence and drive the underlying ports.
#[cfg(any(test, feature = "test-fixtures"))]
pub use logkeeper_contract::{
    GroupRef, IdentitySignature, LOG_FORMAT, LogNode, LogRef, MAX_SEGMENT_RECORDS, NodeId, PositionState, Signer,
    SignerCredential, ZERO_NONCE, Zone, chain_step, plain_root,
};
#[cfg(any(test, feature = "test-fixtures"))]
pub use logkeeper_proto::{
    AppendSettlement, Clock, CommitBound, Disposed, Ending, Feed, Fresh, Heads, LeaseStart, LiveSettlement,
    LossCertificate, Maintenance, ResealFailed, SealEnvelope, SealedRun, SegState, SegmentKeyError, SegmentKeys,
    SegmentReads, ShredAttestation, Stamps, StateRound, StoreDestroyed, Trimmed, UnreadableProof, Witnessed,
    WriteResult, seal_record_payload,
};
