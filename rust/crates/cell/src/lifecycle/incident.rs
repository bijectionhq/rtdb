//! Reads, from one checked head, where its history left the segment of a recorded equivocation.
//!
//! Every answer comes from evidence the head itself carries: the predecessor fence of a `Hot` genesis, or the checkpoint
//! of a `Cold` one. A head that names the disputed segment, or whose direct predecessor is another segment, proves
//! nothing, and nothing proven quarantines ([`excludes_dispute`] answers `false`).

use logkeeper_contract::{BatchSeal, Head, IdentityVerifier, Refusal, RootBasis, SegmentGenesis};
use rtdb_cell_records::records::QuarantineEvidenceRecord;
use rtdb_log::segment_continuity::SegmentContinuation as _;
use rtdb_store::register::Db;

use super::dispute::{Batch, Dispute, HistoryEnd, excludes};

/// The certified end at which `head`'s history left `disputed`, if its direct predecessor is that segment.
fn left_at(head: &Head, disputed: &SegmentGenesis, verifier: &dyn IdentityVerifier) -> Option<HistoryEnd> {
    match head {
        Head::Hot { genesis, .. } => genesis
            .continuation_of(disputed, None, Some(verifier))
            .ok()
            .map(|end| HistoryEnd { last: end.last.0, chain: end.chain }),
        Head::Cold(image) => match &image.basis {
            RootBasis::Checkpoint(checkpoint)
                if checkpoint.genesis() == &disputed.header()
                    && checkpoint.db.same_database(&disputed.db)
                    && checkpoint.through == image.cut.through
                    && checkpoint.chain == image.cut.chain
                    && checkpoint.verify_evidence(verifier).is_ok() =>
            {
                Some(HistoryEnd { last: image.cut.through.0, chain: image.cut.chain })
            }
            _ => None,
        },
        Head::End { .. } => None,
    }
}

fn batch(seal: &BatchSeal) -> Batch {
    Batch {
        previous: HistoryEnd { last: seal.previous_last.0, chain: seal.previous },
        end: HistoryEnd { last: seal.last.0, chain: seal.chain },
    }
}

/// Whether `head` proves that its history holds no batch of the incident's held history. Evidence that does not decode
/// proves nothing.
pub(super) fn excludes_dispute(head: &Head, incident: &QuarantineEvidenceRecord, verifier: &dyn IdentityVerifier) -> bool {
    let Some(disputed) = SegmentGenesis::decode(&incident.genesis) else { return false };
    let Some(sent) = BatchSeal::decode(&incident.sent) else { return false };
    let held = match &incident.held {
        None => None,
        Some(held) => match BatchSeal::decode(held) {
            Some(held) => Some(batch(&held)),
            None => return false,
        },
    };
    left_at(head, &disputed, verifier).is_some_and(|left| excludes(&left, &Dispute { held, sent: batch(&sent) }))
}

/// Whether `head`'s history continues `disputed` exactly at `held`, by the certificate the head carries.
pub(super) fn continues_held(
    head: &Head, disputed: &SegmentGenesis, held: &BatchSeal, verifier: &dyn IdentityVerifier,
) -> bool {
    match head {
        Head::Hot { genesis, .. } => genesis.continuation_of(disputed, Some(held), Some(verifier)).is_ok(),
        Head::Cold(_) => left_at(head, disputed, verifier) == Some(batch(held).end),
        Head::End { .. } => false,
    }
}

/// Whether `refusal` answers a fence whose signed replies cannot lie on one history, or are not the writer's. A fence
/// that is only late, unreachable or beaten by another seal answers otherwise.
pub(crate) fn contradicts(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::InvalidFence | Refusal::Corrupted | Refusal::Equivocated { .. })
}

/// Raises an incident, at every attempt, for a takeover that the keepers of the `Hot` segment of `head` refused so. The
/// head stays unmarked: one keeper with a forged batch must not end a database. The takeover succeeds once a quorum
/// without that keeper answers.
pub(crate) fn report_contradicted_fence(db: Db, head: &Head, refusal: &Refusal) {
    let Some(segment) = head.segment() else { return };
    if contradicts(refusal) {
        tracing::error!(target: "rtdb::incident", %db, segment = %segment.id.0, ?refusal,
            "Possible key compromise: the keepers of this segment hold batches that cannot lie on one history, so no node can take the database over; find and stop the keeper that holds the rival batch");
    }
}
