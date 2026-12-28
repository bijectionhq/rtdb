#![feature(proc_macro_hygiene)]

// The dependency runner mounts these law and contract modules from
// the commit selected jointly by Cargo and Lake.
extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;
extern crate self as rtdb_frame_evidence;
extern crate self as rtdb_history;
mod acceptance;
mod acknowledged;
mod append_checks;
mod append_claim;
mod append_packet;
mod append_path;
mod batch_seal;
mod batch_wire;
mod big_endian;
mod clock_bounds;
mod cut_seal;
mod duration;
mod equality;
mod fence_check;
mod head;
mod identity_fields;
mod installation;
mod installed;
mod lease;
mod lineage;
mod member_votes;
mod natives;
mod positions;
mod roll;
mod segment;
mod settlement;
mod sign_kind;
mod signed_payload;
mod signed_positions;
mod witnessed_time;

use clock_bounds as clock;
use identity_fields as identity;
pub use acceptance::{
    CommittedVerdict, FenceEnd, FenceReply, certificate_admits, committed_verdict, digest_eq,
    fence_end, store_answer_counts,
};
pub use head::held_fence_reply;
pub use append_claim::{AppendCommitment, AppendExpectation, Digest32, MAX_APPEND_RECORDS};
pub use natives::{Checkpoint, CheckpointEvidence, SegmentGenesis, SegmentHeader, chain_base, verify_signature};
pub use append_packet::{Appended, VerifiedPacket};
pub use batch_wire::{BATCH_SEAL_BYTES, BatchSeal};
pub use identity::Replication;
pub use lease::head_lease_holds;
pub use positions::{Lsn, SegmentId};
pub use segment::{
    AppendEvidence, AppendSettled, ResealAdmission, SealSpan, accepted_coverage, accepted_seal_end,
    advances, commit_after, readable_spans, settle_append,
    reseal_admission, seal_holds, seal_link, seal_span_valid, seals_equivocate, stamp_in_ends, stamp_on_path,
    stored_coverage,
};
pub use settlement::*;
pub use sign_kind::SignKind;
pub use signed_positions::{SignedPosition, Stamps, ZERO_NONCE};
pub use witnessed_time::*;

extern crate self as rtdb_storage_encoding;

#[path = "../../../../rust/crates/log/src/segment_log/cover.rs"]
mod cover;
#[path = "../../../../rust/crates/log/src/seat/selection.rs"]
mod selection;
#[path = "../../../../rust/crates/log/src/clock_envelope.rs"]
mod clock_envelope;
#[path = "../../../../rust/crates/log/src/segment_continuity/carried.rs"]
mod carried;
#[path = "../../../../rust/crates/frame-evidence/src/frame_header/commitment.rs"]
pub(crate) mod commitment;
mod frame_header { pub(crate) use crate::commitment; }
#[path = "../../../../rust/crates/frame-evidence/src/writer_evidence/batch.rs"]
mod batch;
#[path = "../../../../rust/crates/frame-evidence/src/writer_evidence/path.rs"]
mod path;
use path as writer_evidence;
#[path = "../../../../rust/crates/frame-evidence/src/writer_evidence/commit.rs"]
mod commit;
use commit::{Standing, Unsettled, settle};
#[path = "../../../../rust/crates/frame-evidence/src/writer_evidence/check.rs"]
mod check;
#[path = "../../../../rust/crates/pool-feed/src/advance.rs"]
mod advance;
#[path = "../../../../rust/crates/log/src/writer_seal/codec.rs"]
mod codec;
#[path = "../../../../rust/crates/log/src/seal_pack/window.rs"]
mod window;
#[path = "../../../../rust/crates/log/src/seal_pack/seek.rs"]
mod seek;
mod seek_laws;
#[path = "../../../../rust/crates/log/src/seal_pack/cuts.rs"]
mod cuts;
mod cuts_laws;
#[path = "../../../../rust/crates/log/src/seal_pack/header.rs"]
mod header;
mod handoff;

extern crate self as rtdb_value;
#[path = "../../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_cut as cut; pub use crate::algebra_join as join; }

fn main() {}
