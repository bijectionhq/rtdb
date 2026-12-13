//! Opens placed Exact acknowledgements before the roster judges their owner.

use rtdb_adapter_api::{data::v1 as proto, evidence::certificate::AppliedOpening};
use rtdb_history::{
    certificate::{Invalid, OpenedFrame, SealedFrame, XactOpening, sealed_frame_serde},
    evidence::{EvidenceTag, PlacedEvidence},
    frame_header::FrameHeader,
};
use rtdb_value::error::Result;

#[derive(serde::Serialize, serde::Deserialize)]
struct AppliedFrame(#[serde(with = "sealed_frame_serde")] SealedFrame);

pub(crate) fn open_applied(
    signed: &SealedFrame, xact_opening: Option<&proto::XactOpening>, cut: &proto::Cut, database: [u8; 16],
) -> Result<AppliedOpening> {
    let invalid = || Invalid::Ack.anomaly();
    let time = cut.time_micros.ok_or_else(invalid)?;
    let frame = signed.open().map_err(Invalid::anomaly)?;
    let FrameHeader::Continuing(header) = &frame.header else { return Err(invalid()) };
    if !header.placed { return Err(invalid()); }
    let owner = frame.shard();
    if owner == 0 && frame.database != database { return Err(invalid()); }
    if let Some(wire) = xact_opening {
        let opening = XactOpening { version: wire.version, coordinator: wire.coordinator, participants: wire.participants.clone() };
        if !opening.opens(&frame, cut.position) { return Err(invalid()); }
    } else if header.control().is_some() || header.system_time().map(|time| time.0) != cut.time_micros
        || frame.version != cut.position
    {
        return Err(invalid());
    }
    let payload = serde_json::to_vec(&AppliedFrame(signed.clone())).map_err(|_| invalid())?;
    let placed = Some(PlacedEvidence::framed(EvidenceTag::APPLIED_FRAME, payload));
    Ok(AppliedOpening { version: cut.position, time, owner, placed })
}

pub(crate) fn retained_opening(evidence: &PlacedEvidence) -> std::result::Result<OpenedFrame, Invalid> {
    if evidence.tag() != EvidenceTag::APPLIED_FRAME { return Err(Invalid::Ack); }
    let AppliedFrame(frame) = serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Ack)?;
    frame.open()
}
