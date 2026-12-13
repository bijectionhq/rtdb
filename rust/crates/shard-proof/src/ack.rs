//! Opens placed Exact acknowledgements before the roster judges their owner.

use rtdb_adapter_api::{data::v1 as proto, evidence::certificate::AppliedOpening};
use rtdb_history::{
    certificate::{Invalid, SealedFrame, XactOpening, sealed_frame_serde},
    evidence::{EvidenceTag, PlacedEvidence},
};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use crate::frame::{AdmittedFrame, admit_continuing};

#[derive(serde::Serialize, serde::Deserialize)]
struct AppliedFrame(#[serde(with = "sealed_frame_serde")] SealedFrame);

pub(crate) fn open_applied(
    signed: &SealedFrame, xact_opening: Option<&proto::XactOpening>, cut: &proto::Cut, database: [u8; 16],
) -> Result<AppliedOpening> {
    let invalid = || Invalid::Ack.anomaly();
    let time = cut.time_micros.ok_or_else(invalid)?;
    let frame = admit_continuing(signed).map_err(Invalid::anomaly)?;
    if !frame.placed() { return Err(invalid()); }
    let owner = frame.owner();
    if owner == 0 && frame.database != database { return Err(invalid()); }
    if let Some(wire) = xact_opening {
        let opening = XactOpening { version: wire.version, coordinator: wire.coordinator, participants: wire.participants.clone() };
        if !frame.opens_xact(&opening, cut.position) { return Err(invalid()); }
    } else if !frame.opens_batch(Version(cut.position), Timestamp(time))
    {
        return Err(invalid());
    }
    let payload = serde_json::to_vec(&AppliedFrame(signed.clone())).map_err(|_| invalid())?;
    let placed = Some(PlacedEvidence::framed(EvidenceTag::APPLIED_FRAME, payload));
    Ok(AppliedOpening { version: cut.position, time, owner, placed })
}

pub(crate) fn retained_opening(evidence: &PlacedEvidence) -> std::result::Result<AdmittedFrame, Invalid> {
    if evidence.tag() != EvidenceTag::APPLIED_FRAME { return Err(Invalid::Ack); }
    let AppliedFrame(frame) = serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Ack)?;
    admit_continuing(&frame)
}
