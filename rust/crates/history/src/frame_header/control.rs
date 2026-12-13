//! Commitments for authenticated placement-control frames.

use rtdb_value::coord::Version;

use super::{ContinuingHeader, ContinuingTime, HeaderCommitment, hash};

/// What a `HEADER_CONTROL` commitment names (R79 §3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlKind {
    /// Home's Mark: the digest is [`mark_fold_digest`] of the Mark's canonical fold.
    Mark,
    /// A coordinator's `Xact` commit frame: the digest is [`xact_control_digest`].
    Xact,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlCommitment {
    pub kind: ControlKind,
    pub digest: [u8; 32],
}

/// R79 §3.1: the control digest of a Mark, `SHA-256("rtdb/mark-fold/v1\0" ‖ fold)` over the fold's canonical bytes
/// ([`crate::mark_fold::MarkFold::encode`]).
pub fn mark_fold_digest(fold: &[u8]) -> [u8; 32] {
    hash(b"rtdb/mark-fold/v1\0", &[fold])
}

/// R79 §3.1: the control digest of a coordinator's `Xact` frame, over the transaction's version, its coordinator and its
/// participants in ascending order (the coordinator among them), each a big-endian fixed-width field.
pub fn xact_control_digest(v: Version, coordinator: u32, participants: &[u32]) -> [u8; 32] {
    let mut sorted = participants.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut bytes = Vec::with_capacity(8 + 4 + 4 + 4 * sorted.len());
    bytes.extend(v.0.to_be_bytes());
    bytes.extend(coordinator.to_be_bytes());
    bytes.extend(u32::try_from(sorted.len()).unwrap_or(u32::MAX).to_be_bytes());
    for participant in sorted {
        bytes.extend(participant.to_be_bytes());
    }
    hash(b"rtdb/xact-control/v1\0", &[&bytes])
}

impl ContinuingHeader {
    pub(super) fn valid_control_stream(&self) -> bool {
        self.placed && match (&self.commitment, self.time) {
            (None, ContinuingTime::Untimed) => true,
            (Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, .. })),
                ContinuingTime::Untimed | ContinuingTime::Committed(_)) => true,
            _ => false,
        }
    }

    /// The control commitment, where the frame is a Mark's or a coordinator's `Xact`'s.
    pub fn control(&self) -> Option<ControlCommitment> {
        match &self.commitment {
            Some(HeaderCommitment::Control(control)) => Some(*control),
            Some(HeaderCommitment::Restore(_) | HeaderCommitment::IdleTail(_)) | None => None,
        }
    }
}
