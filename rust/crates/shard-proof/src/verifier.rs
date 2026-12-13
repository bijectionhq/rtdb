//! The placed cut verifier a composition installs into the wire client (`rtdb_adapter_api::evidence::certificate::CutVerifier`).
//! adapter-api names only the interface; host installs this implementation, and a composition without it refuses a
//! critical placed opening typed.

use rtdb_adapter_api::cell::v1::RestoreUndone;
use rtdb_adapter_api::data::v1 as proto;
use rtdb_adapter_api::evidence::certificate::{AckVerdict, AppliedOpening, CutVerifier, FeedReducer, VerifiedRoster};
use rtdb_history::certificate::{
    ClientState as HistoryState, Invalid, ReadKind, SealedFrame, Selection, Verified,
};
use rtdb_history::evidence::{CarriedVersionCut, PlacedEvidence};
use rtdb_value::{coord::{Cut, Lsn}, error::Result};

use crate::codec::{
    admit_wire_mark, decode_time_witness_evidence, encode_mark, encode_evidence, encode_roster, encode_time_witness_evidence, exact_owner, placed_tables,
};
use crate::certificate::{VerifiedAckRoster, certified_cut, verify_placed_ack};
use crate::judge::{self, PlacedFeed};

/// The R79 placed cut verifier.
pub struct PlacedCutVerifier;

impl VerifiedRoster for VerifiedAckRoster {
    fn verify_ack(
        &self, database: [u8; 16], v: u64, frame: &PlacedEvidence, state: &mut HistoryState,
    ) -> std::result::Result<AckVerdict, Invalid> {
        verify_placed_ack(database, v, &crate::ack::retained_opening(frame)?, Some(self), state)
    }
}

impl CutVerifier for PlacedCutVerifier {
    fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        &crate::PlacedFrameFacts
    }

    fn carry_edep(&self, version: u64) -> PlacedEvidence {
        crate::codec::carry_edep(version)
    }

    fn encode_edep(&self, evidence: &PlacedEvidence) -> Result<proto::PlacedEdepEvidence> {
        crate::codec::encode_edep(evidence)
    }

    fn admit_edep(&self, wire: &proto::PlacedEdepEvidence) -> Result<(PlacedEvidence, u64)> {
        crate::codec::admit_edep(wire)
    }

    fn admit_mark(&self, mark: &proto::HomeProof, database: [u8; 16]) -> Result<u64> {
        admit_wire_mark(mark, database).map(|admitted| admitted.placed_from())
    }

    fn encode_mark(&self, mark: &PlacedEvidence, database: [u8; 16]) -> Result<(u64, proto::HomeProof)> {
        encode_mark(mark, database)
    }

    fn incarnation(&self, wire: &proto::CutCertificate) -> Result<Lsn> {
        judge::incarnation(wire)
    }

    fn verify_page(
        &self, wire: &proto::CutCertificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
        state: &mut HistoryState,
    ) -> Result<Verified> {
        judge::verify_page(wire, database, v, selection, kind, state)
    }

    fn verify_evidence(
        &self, evidence: &PlacedEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
        state: &mut HistoryState,
    ) -> Result<Verified> {
        judge::verify_evidence(evidence, database, v, selection, kind, state)
    }

    fn verify_exact(&self, wire: &proto::CutCertificate, evidence: &proto::ReadCutEvidence, position: u64) -> Result<()> {
        judge::verify_exact(wire, evidence, position)
    }

    fn encode_applied_extension(&self, extension: &[u8], version: u64) -> Result<Vec<u8>> {
        Ok(crate::XactOpening::from_retained(extension, version)?.wire_bytes())
    }

    fn open_applied(
        &self, frame: &SealedFrame, extension: Option<&[u8]>, cut: &proto::Cut, database: [u8; 16],
    ) -> Result<AppliedOpening> {
        crate::ack::open_applied(frame, extension, cut, database)
    }

    fn verify_ack_refresh(
        &self, opening: &proto::CutCertificate, roster: &Option<proto::AckRoster>, database: [u8; 16], version: u64,
        state: &mut HistoryState,
    ) -> Result<Box<dyn VerifiedRoster>> {
        judge::verify_ack_refresh(opening, roster, database, version, state).map(|roster| Box::new(roster) as Box<dyn VerifiedRoster>)
    }

    fn verify_restore(
        &self, wire: &proto::CutCertificate, cut: &proto::Cut, undone: &RestoreUndone, marker_lsn: Lsn, database: [u8; 16],
        state: &mut HistoryState,
    ) -> Result<Verified> {
        judge::verify_restore(wire, cut, undone, marker_lsn, database, state)
    }

    fn certified_version_cut(&self, cut: Cut, wire: &proto::CutCertificate) -> Result<CarriedVersionCut> {
        judge::certified_version_cut(cut, wire)?.carried().map_err(Invalid::anomaly)
    }

    fn certified_incarnation(&self, certificate: &PlacedEvidence) -> Result<Lsn> {
        certified_cut(certificate).map(|(_, incarnation)| incarnation).map_err(Invalid::anomaly)
    }

    fn feed_reducer(&self) -> Box<dyn FeedReducer> {
        Box::new(PlacedFeed::default())
    }

    fn decode_time_witness(&self, wire: &proto::TimeWitness) -> Result<PlacedEvidence> {
        decode_time_witness_evidence(wire)
    }

    fn placed_tables(&self, tables: &proto::TableProof) -> Result<std::collections::BTreeSet<u32>> {
        placed_tables(tables)
    }

    fn encode(&self, evidence: &PlacedEvidence) -> Result<proto::CutCertificate> {
        encode_evidence(evidence)
    }

    fn exact_owner(&self, evidence: &PlacedEvidence) -> Result<Option<SealedFrame>> {
        exact_owner(evidence)
    }

    fn encode_roster(&self, roster: &PlacedEvidence) -> Result<proto::AckRoster> {
        encode_roster(roster)
    }

    fn encode_time_witness(&self, witness: &PlacedEvidence) -> Result<proto::TimeWitness> {
        encode_time_witness_evidence(witness)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use prost::Message as _;
    use rtdb_adapter_api::data::v1::cut_certificate::Opening;
    use rtdb_adapter_api::evidence::certificate::{CERTIFICATE_INVALID, ClientState, verify_wire};
    use super::*;

    #[test]
    fn critical_placed_cut_is_judged_by_the_installed_verifier() {
        let wire = proto::CutCertificate {
            version: 7,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate::default())),
            ..Default::default()
        };
        let decoded = proto::CutCertificate::decode(wire.encode_to_vec().as_slice()).unwrap();
        let mut installed = ClientState::with_verifier(&PlacedCutVerifier, HistoryState::default());
        let verdict = verify_wire(&decoded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut installed);
        assert_eq!(verdict.unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(installed.history, HistoryState::default());
    }

    #[test]
    fn incomplete_r79_wire_cannot_advance_client_state() {
        let mut state = ClientState::with_verifier(&PlacedCutVerifier, HistoryState::default());
        for placed in [
            proto::PlacedCutCertificate { judge: Some(proto::HomeProof::default()), ..Default::default() },
            proto::PlacedCutCertificate { rows: vec![proto::OwnerRow::default()], ..Default::default() },
        ] {
            let message = proto::CutCertificate { version: 7, opening: Some(Opening::CriticalPlaced(placed)), ..Default::default() };
            let error = verify_wire(&message, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state).unwrap_err();
            assert_eq!(error.code, CERTIFICATE_INVALID);
            assert_eq!(state.history, HistoryState::default());
        }
    }

    #[test]
    fn wire_reuse_requires_a_previously_verified_page() {
        let wire = proto::CutCertificate {
            version: 11,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate {
                reuse_of: Some(Bytes::from_static(&[5; 32])), reused_owners: vec![0], ..Default::default()
            })),
            ..Default::default()
        };
        let mut state = ClientState::with_verifier(&PlacedCutVerifier, HistoryState::default());
        let error = verify_wire(&wire, [1; 16], 11, &Selection::default(), &ReadKind::Feed { after: 10 }, &mut state).unwrap_err();
        assert_eq!(error.code, CERTIFICATE_INVALID);
        assert_eq!(state.history, HistoryState::default());
        assert!(PlacedCutVerifier.incarnation(&wire).is_err());
    }
}
