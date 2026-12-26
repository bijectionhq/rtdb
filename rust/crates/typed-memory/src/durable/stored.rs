//! Fixed durable prefixes. Integer fields retain their little-endian wire bytes.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::{CanonicalCodec, ImageError};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(CanonicalCodec)]
pub struct CheckpointHeader {
    pub format: [u8; 8],
    pub database: [u8; 16],
    pub host_key: [u8; 32],
    pub metadata_size: [u8; 8],
}

#[derive(CanonicalCodec)]
pub struct CheckpointSequence {
    pub sequence: [u8; 8],
}

#[derive(CanonicalCodec)]
pub struct FrameHeader {
    pub size: [u8; 8],
    pub position: [u8; 8],
    pub digest: [u8; 32],
    pub payload_crc: [u8; 4],
}

/// Both checkpoints and edits carry the ordered key before the encoded body length.
#[derive(CanonicalCodec)]
pub struct FamilyRecordHeader {
    pub index: [u8; 25],
    pub size: [u8; 4],
}

/// The decoded length is present even when the delta contains no runs.
#[derive(CanonicalCodec)]
pub struct FamilyDeltaSize {
    pub decoded: [u8; 4],
}

/// The literal marker occupies the same word as a predecessor offset.
#[derive(CanonicalCodec)]
pub struct FamilyDeltaRun {
    pub source: [u8; 4],
    pub count: [u8; 4],
}

/// This byte precedes the five borrowed fields of a journal decision.
#[derive(Clone, Copy, CanonicalCodec)]
pub enum DecisionKind {
    #[codec(tag = 1)]
    Submit,
    #[codec(tag = 2)]
    Register,
    #[codec(tag = 3)]
    Answers,
    #[codec(tag = 4)]
    Firing,
    #[codec(tag = 5)]
    Collection,
    #[codec(tag = 6)]
    Witness,
    #[codec(tag = 7)]
    Publication,
}

pub enum InvalidDecision {
    SubmitEffects,
    ControlMetadata,
    UnknownOrEmpty,
}

/// A submit owns both trailing effects, and only submits and registers carry host metadata.
/// Check those fields before reporting an unknown tag or a malformed witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if kind != Ok(DecisionKind::Submit) && (after@.len() > 0 || collection@.len() > 0) {
        Err(InvalidDecision::SubmitEffects)
    } else if kind != Ok(DecisionKind::Submit) && kind != Ok(DecisionKind::Register) && host@.len() > 0 {
        Err(InvalidDecision::ControlMetadata)
    } else if kind == Ok(DecisionKind::Witness) && (clock@.len() == 0 || body@.len() > 0) {
        Err(InvalidDecision::UnknownOrEmpty)
    } else {
        match kind {
            Ok(tag) => Ok(tag),
            Err(_) => Err(InvalidDecision::UnknownOrEmpty),
        }
    },
))]
pub fn checked_kind(
    kind: Result<DecisionKind, ImageError>, clock: &[u8], host: &[u8], body: &[u8], after: &[u8], collection: &[u8],
) -> Result<DecisionKind, InvalidDecision> {
    if !matches!(kind, Ok(DecisionKind::Submit)) {
        if !after.is_empty() || !collection.is_empty() {
            return Err(InvalidDecision::SubmitEffects);
        }
        if !matches!(kind, Ok(DecisionKind::Register)) && !host.is_empty() {
            return Err(InvalidDecision::ControlMetadata);
        }
    }
    if matches!(kind, Ok(DecisionKind::Witness)) && (clock.is_empty() || !body.is_empty()) {
        return Err(InvalidDecision::UnknownOrEmpty);
    }
    match kind {
        Err(_) => Err(InvalidDecision::UnknownOrEmpty),
        Ok(tag) => Ok(tag),
    }
}
