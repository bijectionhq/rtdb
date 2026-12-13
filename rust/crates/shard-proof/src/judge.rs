//! The placed arms of the wire verifier (R79 §3.3, §3.5, §6; R105): adapter-api hands a critical placed opening, or a
//! carried one, to the installed verifier and receives only the neutral verdict. It never opens a placed certificate.

use bytes::Bytes;
use rtdb_adapter_api::cell::v1::RestoreUndone;
use rtdb_adapter_api::data::v1::{self as proto, cut_certificate::Opening};
use rtdb_adapter_api::evidence::certificate::{FeedReducer, leaves, page_digest, range, required, sealed_frame};
use rtdb_history::certificate::{ClientState as HistoryState, Invalid, ReadKind, Selection, Verified};
use rtdb_history::evidence::PlacedEvidence;
use rtdb_history::mark_fold::UndoneLeaf;
use rtdb_value::{cell::CellRange, coord::{Cut, Lsn, Version}, error::Result};

use crate::certificate::{self as core, AckRoster, Certificate, CertifiedVersionCut, VerifiedAckRoster};
use crate::codec::{decode_page, decode_placed};
use crate::proof::{OwnerEvidence, TrailProof};

/// The incarnation a delivered placed certificate names, unverified: its Mark's home log position.
pub(crate) fn incarnation(wire: &proto::CutCertificate) -> Result<Lsn> {
    Ok(decode_placed(wire)?.judge.fold.incarnation.marker_position())
}

/// Verifies a delivered placed page with the shared R79 verifier, then makes its opening available to the adjacent page.
pub(crate) fn verify_page(
    wire: &proto::CutCertificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut HistoryState,
) -> Result<Verified> {
    let certificate = decode_page(wire, database, v, kind, state)?;
    core::verify_and_remember_page(certificate, page_digest(wire), database, v, selection, kind, state).map_err(Invalid::anomaly)
}

/// Verifies a carried placed certificate with the shared R79 verifier (R79 §3.3 steps 1–6), raising `state` only on success.
pub(crate) fn verify_evidence(
    evidence: &PlacedEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut HistoryState,
) -> Result<Verified> {
    let certificate = Certificate::open(evidence).map_err(Invalid::anomaly)?;
    core::verify(&certificate, database, v, selection, kind, state).map_err(Invalid::anomaly)
}

/// An Exact read's frame is the sealed owner frame its certificate holds at the read's own cut.
pub(crate) fn verify_exact(wire: &proto::CutCertificate, evidence: &proto::ReadCutEvidence, position: u64) -> Result<()> {
    let certificate = decode_placed(wire)?;
    let frame = sealed_frame(required(&evidence.sealed)?, required(&evidence.frame)?)?;
    let at_cut = crate::admit_for_decision(&frame)?.version() == Version(position);
    let belongs = certificate.owners.iter().any(|owner| matches!(&owner.evidence,
        OwnerEvidence::Sealed(owner) if owner.frame == frame));
    if !at_cut || !belongs {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok(())
}

/// Authenticates an evidenced zero-query head's roster under the same Mark as its certificate (R79 §3.5).
pub(crate) fn verify_ack_refresh(
    opening: &proto::CutCertificate, roster: &Option<proto::AckRoster>, database: [u8; 16], version: u64, state: &mut HistoryState,
) -> Result<VerifiedAckRoster> {
    let certificate = decode_placed(opening)?;
    let wire = required(roster)?;
    let roster = AckRoster {
        owners: leaves(&wire.owners)?, segments: leaves(&wire.segments)?, tenures: leaves(&wire.tenures)?,
        trail: {
            let (leaves, proof) = range(required(&wire.trail)?)?;
            TrailProof { leaves, proof }
        },
        historical: wire.historical.iter().map(|step| leaves(&step.rows)).collect::<Result<_>>()?,
    };
    roster.verify(&certificate, database, version, state).map_err(Invalid::anomaly)
}

/// Verifies a sharded restore's full surviving cut and the new incarnation its signed Mark names (R79 §6).
pub(crate) fn verify_restore(
    wire: &proto::CutCertificate, cut: &proto::Cut, undone: &RestoreUndone, marker_lsn: Lsn, database: [u8; 16],
    state: &mut HistoryState,
) -> Result<Verified> {
    let certificate = decode_placed(wire)?;
    let incarnation = certificate.judge.fold.incarnation;
    let cap_version = Version(cut.position);
    let marker_version = Version(undone.through);
    if cut.database_id.as_ref() != database || cap_version != Version(undone.after)
        || marker_version <= cap_version || incarnation.marker_position() != marker_lsn
        || Version(incarnation.cap_version) != cap_version || Version(incarnation.marker_version) != marker_version
        || marker_version > Version(certificate.judge.fold.w) || marker_lsn < state.incarnation_lsn
        || !certificate.undone.contains(&UndoneLeaf { cap_version: cap_version.0, marker_version: marker_version.0 })
    {
        return Err(Invalid::Incarnation.anomaly());
    }
    let mut next = state.clone();
    next.incarnation_lsn = marker_lsn;
    let verified = core::verify(&certificate, database, cap_version.0, &coverage(), &ReadKind::Coverage, &mut next)
        .map_err(Invalid::anomaly)?;
    *state = next;
    Ok(verified)
}

/// Opens a full-coverage certificate at the cut's logical coordinate, without an anchor frame at the cut.
pub(crate) fn certified_version_cut(cut: Cut, wire: &proto::CutCertificate) -> Result<CertifiedVersionCut> {
    let certificate = decode_placed(wire)?;
    CertifiedVersionCut::admit(cut, certificate).map_err(Invalid::anomaly)
}

fn coverage() -> Selection {
    Selection { tables: Vec::new(), windows: vec![CellRange::ALL] }
}

/// The placed reduction of one ordered feed stream (R105): an adjacent page under the same judge, trail leaf, tables and
/// undo set cites its predecessor by digest and ships only the owners that changed.
#[derive(Default)]
pub(crate) struct PlacedFeed {
    prior: Option<([u8; 32], Certificate)>,
}

impl FeedReducer for PlacedFeed {
    fn reduce(&mut self, wire: &mut proto::CutCertificate, after: u64) -> Result<()> {
        let certificate = decode_placed(wire)?;
        let Some(Opening::CriticalPlaced(placed)) = &mut wire.opening else { unreachable!("the placed encoder constructs this arm") };
        if let Some((digest, prior)) = &self.prior
            && after == prior.version
            && prior.same_page_leaf(certificate.version)
            && prior.judge == certificate.judge && prior.at_version == certificate.at_version
            && prior.tables == certificate.tables && prior.undone == certificate.undone
        {
            placed.reuse_of = Some(Bytes::copy_from_slice(digest));
            placed.judge = None;
            placed.at_version = None;
            placed.tables = None;
            let mut rows = Vec::new();
            let mut frames = Vec::new();
            let evidence = std::mem::take(&mut placed.rows).into_iter().zip(std::mem::take(&mut placed.owners));
            for (owner, (row, frame)) in certificate.owners.iter().zip(evidence) {
                let previous = prior.owners.binary_search_by_key(&frame.shard, |held| held.at_v.row.shard);
                if previous.is_ok_and(|index| &prior.owners[index] == owner) {
                    placed.reused_owners.push(frame.shard);
                } else {
                    rows.push(row);
                    frames.push(frame);
                }
            }
            placed.rows = rows;
            placed.owners = frames;
        }
        self.prior = Some((page_digest(wire), certificate));
        Ok(())
    }
}
