//! The placed cut codec: the one decoder of a critical placed opening (R79 §3.3) and of a placed owner page's time witness.
//! adapter-api keeps only the neutral wire primitives (required fields, leaf runs, range proofs, sealed frames) and reaches
//! this decoder through the installed [`crate::PlacedCutVerifier`].

use bytes::Bytes;
use rtdb_adapter_api::data::v1::{self as proto, cut_certificate::Opening};
use rtdb_adapter_api::evidence::certificate::{
    encode_frame, encode_range, leaves, placed_opening, range, required, sealed_frame,
};
use rtdb_history::certificate::{ClientState as HistoryState, Invalid, ReadKind, SealedFrame};
use rtdb_history::evidence::PlacedEvidence;
use rtdb_history::mark_fold::{FoldLeaf, MarkFold, UndoneLeaf};
use rtdb_history::merkle::RangeProof;
use rtdb_value::error::Result;

use crate::certificate::{AckRoster, Certificate, reuse_page};
use crate::mark::{AdmittedMark, HomeProof, admit_mark};
use crate::proof::{
    OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, RowAtU, SealedOwner, SegmentProof, TableClass, TenureProof, TimeWitness,
    TrailProof,
};

/// Carries a placed custody dependency for the cut that selected it.
pub(crate) fn carry_edep(version: u64) -> PlacedEvidence {
    rtdb_adapter_api::evidence::edep::carry_wire(&proto::PlacedEdepEvidence { version: Some(version) })
}

pub(crate) fn encode_edep(evidence: &PlacedEvidence) -> Result<proto::PlacedEdepEvidence> {
    use prost::Message;
    if evidence.tag() != rtdb_history::evidence::EvidenceTag::CUSTODY_EDEP {
        return Err(Invalid::Downgrade.anomaly());
    }
    let wire = proto::PlacedEdepEvidence::decode(evidence.bytes()).map_err(|_| Invalid::Downgrade.anomaly())?;
    admit_edep(&wire)?;
    Ok(wire)
}

pub(crate) fn admit_edep(wire: &proto::PlacedEdepEvidence) -> Result<(PlacedEvidence, u64)> {
    let version = wire.version.ok_or_else(|| Invalid::Downgrade.anomaly())?;
    Ok((carry_edep(version), version))
}

/// The table classes of a placed opening, each with its leaf run and range proof.
pub(crate) fn decode_table_classes(tables: &proto::TableProof) -> Result<Vec<TableClass>> {
    tables.classes.iter().map(|class| {
        let (run, proof) = match &class.run {
            Some(wire) => {
                let (run, proof) = range(wire)?;
                (run, Some(proof))
            }
            None => (Vec::new(), None),
        };
        Ok(TableClass { oid: class.oid, run, proof })
    }).collect()
}

/// The tables a placed opening classes as placed: a class whose run is the table's own leaf. The R79 verifier checks this
/// positive opening against the authenticated trail; a signed read selection binds to it.
pub(crate) fn placed_tables(tables: &proto::TableProof) -> Result<std::collections::BTreeSet<u32>> {
    Ok(decode_table_classes(tables)?.into_iter()
        .filter(|class| matches!(class.run.as_slice(), [leaf] if leaf.oid == class.oid))
        .map(|class| class.oid).collect())
}

fn singleton<L: FoldLeaf>(wire: &proto::RangeProof) -> Result<(L, RangeProof)> {
    let (mut leaves, proof) = range(wire)?;
    if leaves.len() != 1 {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok((leaves.remove(0), proof))
}

fn trail(wire: &proto::TrailProof) -> Result<TrailProof> {
    let (leaves, proof) = range(required(&wire.run)?)?;
    Ok(TrailProof { leaves, proof })
}

fn row(wire: &proto::RangeProof) -> Result<ProvenRow> {
    let (row, proof) = singleton(wire)?;
    Ok(ProvenRow { row, proof })
}

fn owner_frame(wire: &proto::OwnerFrame) -> Result<OwnerEvidence> {
    use proto::owner_frame::Evidence;
    match required(&wire.evidence)? {
        Evidence::Fenced(_) => Ok(OwnerEvidence::Fenced),
        Evidence::Sealed(opened) => decode_sealed_owner(opened).map(Box::new).map(OwnerEvidence::Sealed),
    }
}

fn decode_sealed_owner(opened: &proto::owner_frame::Sealed) -> Result<SealedOwner> {
    let frame = sealed_frame(required(&opened.sealed)?, required(&opened.frame)?)?;
    let row_at_u = opened.row_at_frame.as_ref().map(|at| {
        Ok::<_, rtdb_value::error::Anomaly>(RowAtU { trail: trail(required(&at.trail)?)?, row: row(required(&at.row)?)? })
    }).transpose()?;
    let segment = opened.segment.as_ref().map(|segment| {
        let (entries, proof) = range(segment)?;
        Ok::<_, rtdb_value::error::Anomaly>(SegmentProof { entries, proof })
    }).transpose()?;
    let tenure = opened.tenure.as_ref().map(|tenure| {
        let (row, proof) = singleton(tenure)?;
        Ok::<_, rtdb_value::error::Anomaly>(TenureProof { row, proof })
    }).transpose()?;
    Ok(SealedOwner { frame, row_at_u, segment, tenure })
}

pub(crate) fn decode_home_proof(judge: &proto::HomeProof) -> Result<HomeProof> {
    let fold = MarkFold::decode(&judge.fold).ok_or_else(|| Invalid::Malformed.anomaly())?;
    Ok(HomeProof { frame: sealed_frame(required(&judge.sealed)?, required(&judge.frame)?)?, fold })
}

/// The wire form of a Mark: its sealed frame and its encoded fold.
pub(crate) fn encode_home_proof(judge: &HomeProof) -> Result<proto::HomeProof> {
    let (sealed, frame) = encode_frame(&judge.frame)?;
    Ok(proto::HomeProof { sealed: Some(sealed), frame: Some(frame), fold: Bytes::from(judge.fold.encode()) })
}

/// Admits a delivered first placement Mark for `database` (its boundary is what the head observation names).
pub(crate) fn admit_wire_mark(wire: &proto::HomeProof, database: [u8; 16]) -> Result<AdmittedMark> {
    AdmittedMark::admit(decode_home_proof(wire)?, database).map_err(Invalid::anomaly)
}

/// Re-admits a retained first placement Mark for `database` and renders it with the first placed version it authenticates.
pub(crate) fn encode_mark(mark: &PlacedEvidence, database: [u8; 16]) -> Result<(u64, proto::HomeProof)> {
    let admitted = admit_mark(mark, database).map_err(Invalid::anomaly)?;
    Ok((admitted.placed_from(), encode_home_proof(admitted.proof())?))
}

/// Decodes only the authenticated R79 fields. The wire client's `verify_wire` checks a reply.
pub(crate) fn decode_placed(wire: &proto::CutCertificate) -> Result<Certificate> {
    let opening = placed_opening(wire)?;
    if opening.reuse_of.is_some() || !opening.reused_owners.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    let judge = decode_home_proof(required(&opening.judge)?)?;
    let at_version = trail(required(&opening.at_version)?)?;
    let owners = decode_owners(opening)?;
    let placement = decode_placement(opening)?;
    let tables = required(&opening.tables)?;
    let undone = leaves::<UndoneLeaf>(&tables.undone)?;
    let tables = decode_table_classes(tables)?;
    Ok(Certificate { version: wire.version, judge, at_version, tables, placement, owners, undone })
}

fn decode_owners(wire: &proto::PlacedCutCertificate) -> Result<Vec<OwnerProof>> {
    if wire.rows.len() != wire.owners.len() {
        return Err(Invalid::Malformed.anomaly());
    }
    wire.rows.iter().zip(&wire.owners).map(|(rows, frame)| {
        let at_v = row(required(&rows.at_version)?)?;
        let at_j = row(required(&rows.at_judge)?)?;
        if frame.shard != at_v.row.shard || frame.shard != at_j.row.shard {
            return Err(Invalid::Malformed.anomaly());
        }
        Ok(OwnerProof { at_v, at_j, evidence: owner_frame(frame)? })
    }).collect()
}

fn decode_placement(wire: &proto::PlacedCutCertificate) -> Result<Option<PlacementProof>> {
    wire.placement.as_ref().map(|proof| {
        let (leaves, proof) = range(proof)?;
        Ok::<_, rtdb_value::error::Anomaly>(PlacementProof { leaves, proof })
    }).transpose()
}

pub(crate) fn decode_page(
    wire: &proto::CutCertificate, database: [u8; 16], version: u64, kind: &ReadKind, state: &HistoryState,
) -> Result<Certificate> {
    let opening = placed_opening(wire)?;
    let Some(reuse_of) = &opening.reuse_of else { return decode_placed(wire) };
    if opening.judge.is_some() || opening.at_version.is_some() || opening.tables.is_some()
        || !opening.reused_owners.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(Invalid::Reuse.anomaly());
    }
    let digest = reuse_of.as_ref().try_into().map_err(|_| Invalid::Reuse.anomaly())?;
    let prior = reuse_page(state, digest, database, version, kind).map_err(Invalid::anomaly)?;
    let mut owners = decode_owners(opening)?;
    if !owners.windows(2).all(|pair| pair[0].at_v.row.shard < pair[1].at_v.row.shard) {
        return Err(Invalid::Reuse.anomaly());
    }
    for &shard in &opening.reused_owners {
        let index = prior.owners.binary_search_by_key(&shard, |owner| owner.at_v.row.shard)
            .map_err(|_| Invalid::Reuse.anomaly())?;
        owners.push(prior.owners[index].clone());
    }
    owners.sort_unstable_by_key(|owner| owner.at_v.row.shard);
    if !owners.windows(2).all(|pair| pair[0].at_v.row.shard < pair[1].at_v.row.shard) {
        return Err(Invalid::Reuse.anomaly());
    }
    Ok(Certificate {
        version: wire.version, judge: prior.judge.clone(), at_version: prior.at_version.clone(),
        tables: prior.tables.clone(), undone: prior.undone.clone(), owners,
        placement: decode_placement(opening)?,
    })
}

/// The time witness of a placed owner page: the judge, or an owner's sealed frame with its identity proofs.
pub(crate) fn decode_time_witness(wire: &proto::TimeWitness) -> Result<TimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(TimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_sealed_owner(opened).map(Box::new).map(TimeWitness::OwnerFrame),
    }
}

/// The same, carried opaque for a base request.
pub(crate) fn decode_time_witness_evidence(wire: &proto::TimeWitness) -> Result<PlacedEvidence> {
    decode_time_witness(wire)?.evidence().map_err(Invalid::anomaly)
}

/// The wire form of a carried certificate, opened here (a malformed carrier is refused typed).
pub(crate) fn encode_evidence(evidence: &PlacedEvidence) -> Result<proto::CutCertificate> {
    encode(&Certificate::open(evidence).map_err(Invalid::anomaly)?)
}

/// Projects a writer's certificate to the authenticated wire fields.
pub(crate) fn encode(certificate: &Certificate) -> Result<proto::CutCertificate> {
    use proto::owner_frame::Evidence;
    let judge = encode_home_proof(&certificate.judge)?;
    let rows = certificate.owners.iter().map(|owner| proto::OwnerRow {
        at_version: Some(encode_range(&[owner.at_v.row], &owner.at_v.proof)),
        at_judge: Some(encode_range(&[owner.at_j.row], &owner.at_j.proof)),
    }).collect();
    let owners = certificate.owners.iter().map(|owner| {
        let evidence = match &owner.evidence {
            OwnerEvidence::Fenced => Evidence::Fenced(proto::Empty {}),
            OwnerEvidence::Sealed(owner) => {
                Evidence::Sealed(encode_sealed_owner(owner)?)
            }
        };
        Ok(proto::OwnerFrame { shard: owner.at_v.row.shard, evidence: Some(evidence) })
    }).collect::<Result<_>>()?;
    let tables = proto::TableProof {
        classes: certificate.tables.iter().map(|class| proto::table_proof::Class {
            oid: class.oid, run: class.proof.as_ref().map(|proof| encode_range(&class.run, proof)),
        }).collect(),
        undone: certificate.undone.iter().map(|leaf| Bytes::from(leaf.encode())).collect(),
    };
    Ok(proto::CutCertificate {
        version: certificate.version,

        opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate {
            judge: Some(judge), at_version: Some(encode_trail(&certificate.at_version)), rows, owners,
            placement: certificate.placement.as_ref().map(|at| encode_range(&at.leaves, &at.proof)), tables: Some(tables),
            ..Default::default()
        })),
        ..Default::default()
    })
}

/// The sealed owner frame at the carried certificate's own version, if one owner is sealed exactly there.
pub(crate) fn exact_owner(evidence: &PlacedEvidence) -> Result<Option<SealedFrame>> {
    let certificate = Certificate::open(evidence).map_err(Invalid::anomaly)?;
    Ok(certificate.owners.into_iter().find_map(|owner| match owner.evidence {
        OwnerEvidence::Sealed(opened) if crate::admit_for_decision(&opened.frame).is_ok_and(|frame| frame.version().0 == certificate.version) =>
            Some(opened.frame),
        _ => None,
    }))
}

fn encode_trail(trail: &TrailProof) -> proto::TrailProof {
    proto::TrailProof { run: Some(encode_range(&trail.leaves, &trail.proof)) }
}

fn encode_sealed_owner(owner: &SealedOwner) -> Result<proto::owner_frame::Sealed> {
    let (sealed, frame) = encode_frame(&owner.frame)?;
    Ok(proto::owner_frame::Sealed {
        sealed: Some(sealed), frame: Some(frame),
        row_at_frame: owner.row_at_u.as_ref().map(|at| proto::owner_frame::HistoricalRow {
            trail: Some(encode_trail(&at.trail)), row: Some(encode_range(&[at.row.row], &at.row.proof)),
        }),
        segment: owner.segment.as_ref().map(|segment| encode_range(&segment.entries, &segment.proof)),
        tenure: owner.tenure.as_ref().map(|tenure| encode_range(&[tenure.row], &tenure.proof)),
    })
}

/// The three-valued time proof attached to a certified owner page.
pub(crate) fn encode_time_witness(witness: &TimeWitness) -> Result<proto::TimeWitness> {
    use proto::time_witness::Source;
    let source = match witness {
        TimeWitness::Judge => Source::Judge(proto::Empty {}),
        TimeWitness::OwnerFrame(owner) => Source::OwnerFrame(encode_sealed_owner(owner)?),
    };
    Ok(proto::TimeWitness { source: Some(source) })
}

/// The wire form of a carried placed time witness, opened here (a malformed carrier is refused typed).
pub(crate) fn encode_time_witness_evidence(witness: &PlacedEvidence) -> Result<proto::TimeWitness> {
    encode_time_witness(&TimeWitness::open(witness).map_err(Invalid::anomaly)?)
}

/// The wire form of a carried acknowledgement roster, opened here.
pub(crate) fn encode_roster(roster: &PlacedEvidence) -> Result<proto::AckRoster> {
    fn encoded<L: FoldLeaf>(leaves: &[L]) -> Vec<Bytes> { leaves.iter().map(|leaf| Bytes::from(leaf.encode())).collect() }
    let roster = AckRoster::open(roster).map_err(Invalid::anomaly)?;
    Ok(proto::AckRoster {
        owners: encoded(&roster.owners), segments: encoded(&roster.segments), tenures: encoded(&roster.tenures),
        trail: Some(encode_range(&roster.trail.leaves, &roster.trail.proof)),
        historical: roster.historical.iter().map(|rows| proto::ack_roster::OwnerRows { rows: encoded(rows) }).collect(),
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_adapter_api::evidence::certificate::{CERTIFICATE_INVALID, UNSUPPORTED_CUT_EXTENSION, encode_evidence as encode_installed};
    use rtdb_history::evidence::EvidenceTag;
    use rtdb_history::mark_fold::TableLeaf;

    use super::*;

    #[test]
    fn placed_edep_preserves_zero_and_refuses_a_missing_scalar() {
        let wire = proto::PlacedEdepEvidence { version: Some(0) };
        let (carried, dependency) = admit_edep(&wire).unwrap();
        assert_eq!(dependency, 0);
        assert_eq!(carried.bytes(), [8, 0]);
        assert_eq!(encode_edep(&carried).unwrap(), wire);
        assert_eq!(admit_edep(&proto::PlacedEdepEvidence { version: None }).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn wire_range_keeps_its_leaf_and_boundary_positions() {
        let table = TableLeaf { oid: 19 };
        let proof = RangeProof { first: 3, left: vec![[1; 32]], right: vec![[2; 32]] };
        let mut message = encode_range(&[table], &proof);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap(), (table, proof));
        message.right[0] = Bytes::from_static(&[2; 31]);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn placed_judge_witness_keeps_the_aligned_wire_arm() {
        use rtdb_adapter_api::evidence::certificate::encode_single_log_time_witness;
        use rtdb_history::certificate::SingleLogTimeWitness;
        use prost::Message as _;
        let aligned = encode_single_log_time_witness(&SingleLogTimeWitness::Judge).unwrap();
        let placed = encode_time_witness(&TimeWitness::Judge).unwrap();
        assert_eq!(aligned.encode_to_vec(), placed.encode_to_vec());
        assert_eq!(decode_time_witness(&placed).unwrap(), TimeWitness::Judge);
        let carried = decode_time_witness_evidence(&placed).unwrap();
        assert_eq!(TimeWitness::open(&carried).unwrap(), TimeWitness::Judge);
        assert_eq!(encode_time_witness_evidence(&carried).unwrap().encode_to_vec(), placed.encode_to_vec());
        let roster = PlacedEvidence::framed(EvidenceTag::ACK_ROSTER, b"\"Judge\"".to_vec());
        assert_eq!(encode_time_witness_evidence(&roster).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn a_carried_certificate_is_encoded_only_by_the_installed_verifier() {
        let roster = PlacedEvidence::framed(EvidenceTag::ACK_ROSTER, b"{}".to_vec());
        assert_eq!(encode_installed(&roster, None).unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
        assert_eq!(encode_installed(&roster, Some(&crate::PlacedCutVerifier)).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(encode_roster(&PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, b"{}".to_vec())).unwrap_err().code, CERTIFICATE_INVALID);
    }
}
