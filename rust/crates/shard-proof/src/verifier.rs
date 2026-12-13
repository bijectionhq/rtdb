//! The placed cut verifier a composition installs into the wire client (`rtdb_adapter_api::evidence::certificate::CutVerifier`).
//! adapter-api names only the interface; host installs this implementation, and a composition without it refuses a
//! critical placed opening typed.

use rtdb_adapter_api::data::v1 as proto;
use rtdb_adapter_api::evidence::certificate::CutVerifier;
use rtdb_history::certificate::{Certificate, ClientState as HistoryState, HomeProof, ReadKind, SealedFrame, TimeWitness};
use rtdb_history::evidence::PlacedEvidence;

use crate::codec::{
    decode_home_proof, decode_page, decode_placed, decode_time_witness, encode_evidence, encode_roster, encode_time_witness, exact_owner,
};
use rtdb_value::error::Result;

/// The R79 placed cut verifier.
pub struct PlacedCutVerifier;

impl CutVerifier for PlacedCutVerifier {
    fn decode_home(&self, judge: &proto::HomeProof) -> Result<HomeProof> {
        decode_home_proof(judge)
    }

    fn decode(&self, wire: &proto::CutCertificate) -> Result<Certificate> {
        decode_placed(wire)
    }

    fn decode_page(
        &self, wire: &proto::CutCertificate, database: [u8; 16], version: u64, kind: &ReadKind, state: &HistoryState,
    ) -> Result<Certificate> {
        decode_page(wire, database, version, kind, state)
    }

    fn decode_time_witness(&self, wire: &proto::TimeWitness) -> Result<TimeWitness> {
        decode_time_witness(wire)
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

    fn encode_time_witness(&self, witness: &TimeWitness) -> Result<proto::TimeWitness> {
        encode_time_witness(witness)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use prost::Message as _;
    use rtdb_adapter_api::data::v1::cut_certificate::Opening;
    use rtdb_adapter_api::evidence::certificate::{CERTIFICATE_INVALID, ClientState, verify_wire};
    use rtdb_history::certificate::Selection;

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
        assert!(PlacedCutVerifier.decode(&wire).is_err());
    }
}
