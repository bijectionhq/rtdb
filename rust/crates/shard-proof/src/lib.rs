//! Signed evidence for databases that use the shard runtime.

mod ack;
mod certificate;
mod codec;
mod frame;
mod judge;
mod mark;
mod proof;
mod segment;
mod receipt;
pub mod record;
mod verifier;

pub use certificate::{
    AckRoster, Certificate, CertifiedVersionCut, VerifiedAckRoster, certified_cut, reuse_page, verify, verify_and_remember_page,
};
pub use frame::{AdmittedFrame, PlacedCommitment, PlacedFrameFacts, PlacedFrameHeader, PlacedTime, admit_for_decision, admit_retained_frame, decode_successor_genesis, encode_successor_genesis};
pub use mark::{AdmittedMark, HomeProof, admit_mark};
pub use record::{PlacedRecordFacts, XactCutoverScan, scan_xact_cutover};
pub use receipt::XactOpening;
pub use proof::{
    OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, RowAtU, SealedOwner, SegmentProof, TableClass, TenureProof, TimeWitness,
    TrailProof,
};
pub use segment::SegmentEntry;
pub use verifier::PlacedCutVerifier;

use logkeeper_contract::Lsn;
use rtdb_history::frame_header::FrameStream;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_value::{coord::Version, error::Result};

/// Versions are ordered only within the selected stream. Equal Control versions may commit to different folds.
pub async fn certificate_in_stream<F, Fut>(
    start: Lsn, end: Lsn, from: Version, through: Version,
    selected: impl Fn(FrameStream) -> bool, judge: Option<[u8; 32]>, read: F,
) -> Result<Option<SealedFrame>>
where
    F: Fn(Lsn) -> Fut,
    Fut: std::future::Future<Output = Result<Option<SealedFrame>>>,
{
    let (mut low, mut high) = (start.0, end.0);
    let mut first = None;
    while low <= high {
        let middle = low + (high - low) / 2;
        let mut landed = None;
        for at in middle..=high {
            if let Some(frame) = read(Lsn(at)).await?
                && let Some(opened) = admit_retained_frame(&frame)?
                && selected(opened.stream())
            {
                landed = Some((at, frame, opened));
                break;
            }
        }
        if let Some((at, frame, opened)) = landed {
            if opened.version() < from {
                let Some(next) = at.checked_add(1) else { break };
                low = next;
                continue;
            }
            first = Some((at, frame, opened));
        }
        high = middle - 1;
    }
    let Some((first_at, first_frame, opened)) = first else { return Ok(None) };
    let mut first_frame = Some((first_frame, opened));
    for at in first_at..=end.0 {
        let (frame, opened) = if at == first_at {
            first_frame.take().expect("the search retained its first frame")
        } else {
            let Some(frame) = read(Lsn(at)).await? else { continue };
            let Some(opened) = admit_retained_frame(&frame)? else { continue };
            (frame, opened)
        };
        if !selected(opened.stream()) { continue; }
        if opened.version() > through {
            break;
        }
        if opened.mark_digest() == judge {
            return Ok(Some(frame));
        }
    }
    Ok(None)
}
