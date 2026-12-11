//! The one verifier of a reply's cut evidence (R79 §3.3), at the wire: RTDB's tests and Bijection decode a reply's
//! `SealEvidence` and `FrameEvidence` here, and judge its evidence with the verifier `rtdb_history::certificate` holds,
//! which the embedded database judges with too. There is no other certificate parser.
//!
//! Every refusal answers `rtdb.shard/certificate-invalid` ([`CERTIFICATE_INVALID`]).

use rtdb_history::certificate::{self as core, Certificate, ClientState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection, Verdict, Verified};
use rtdb_value::error::Result;

use crate::data::v1 as proto;

pub use rtdb_history::errors::CERTIFICATE_INVALID;

/// The frame `frame` opens under `sealed`, which must be an Exact seal with its segment's genesis inlined (a certificate
/// judges an owner's segment by that genesis). Decoding verifies nothing; [`verify`] and [`judge`] do.
pub fn sealed_frame(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Result<SealedFrame> {
    if sealed.kind() != proto::SealKind::Exact || sealed.genesis.is_empty() || sealed.seal.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    SealedFrame::decode(
        &sealed.segment_id, &sealed.genesis, &sealed.seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
    ).map_err(Invalid::anomaly)
}

/// Verifies `certificate` for a reply at `v` on `database` (R79 §3.3 steps 1–6), raising `state` only on success.
pub fn verify(
    certificate: &Certificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified> {
    core::verify(certificate, database, v, selection, kind, state).map_err(Invalid::anomaly)
}

/// Judges a reply's cut evidence: a certificate, single-log evidence (never `PLACED`), or the embedded database's none.
pub fn judge(
    evidence: &CutEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verdict> {
    core::judge(evidence, database, v, selection, kind, state).map_err(Invalid::anomaly)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn evidence(kind: proto::SealKind, genesis: &[u8]) -> proto::SealEvidence {
        proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::copy_from_slice(genesis), seal: Bytes::from_static(&[1; 8]),
            kind: kind.into(),
        }
    }

    #[test]
    fn only_an_exact_seal_with_its_genesis_inlined_decodes_and_every_refusal_is_certificate_invalid() {
        let frame = proto::FrameEvidence::default();
        for sealed in [evidence(proto::SealKind::Covering, &[1]), evidence(proto::SealKind::Exact, &[]), evidence(proto::SealKind::Exact, &[1])] {
            assert_eq!(sealed_frame(&sealed, &frame).unwrap_err().code.name, CERTIFICATE_INVALID.name);
        }
    }

    #[test]
    fn the_embedded_database_judges_through_the_same_verifier() {
        let verdict = judge(&CutEvidence::Embedded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut ClientState::default());
        assert_eq!(verdict.unwrap(), Verdict::Embedded);
    }
}
