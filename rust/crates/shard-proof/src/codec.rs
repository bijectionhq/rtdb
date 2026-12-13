//! The placed cut codec: the one decoder of a critical placed opening (R79 §3.3) and of a placed owner page's time witness.
//! adapter-api keeps only the neutral wire primitives (required fields, leaf runs, range proofs, sealed frames) and reaches
//! this decoder through the installed [`crate::PlacedCutVerifier`].

use rtdb_adapter_api::data::v1 as proto;
use rtdb_adapter_api::evidence::certificate::{decode_table_classes, decode_tenancy_proof, leaves, placed_opening, range, required, sealed_frame};
use rtdb_history::certificate::{
    Certificate, ClientState as HistoryState, HomeProof, Invalid, OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, ReadKind, RowAtU,
    SealedOwner, SegmentProof, TenureProof, TimeWitness, TrailProof,
};
use rtdb_history::mark_fold::{FoldLeaf, MarkFold, UndoneLeaf};
use rtdb_history::merkle::RangeProof;
use rtdb_value::error::Result;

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
    let tenancy = decode_tenancy_proof(wire)?;
    Ok(Certificate { version: wire.version, judge, at_version, tables, placement, owners, undone, tenancy })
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
    let prior = state.reuse_page(digest, database, version, kind).map_err(Invalid::anomaly)?;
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
        placement: decode_placement(opening)?, tenancy: decode_tenancy_proof(wire)?,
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

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_adapter_api::evidence::certificate::{CERTIFICATE_INVALID, encode_range};
    use rtdb_history::mark_fold::TableLeaf;

    use super::*;

    #[test]
    fn wire_range_keeps_its_leaf_and_boundary_positions() {
        let table = TableLeaf { oid: 19 };
        let proof = RangeProof { first: 3, left: vec![[1; 32]], right: vec![[2; 32]] };
        let mut message = encode_range(&[table], &proof);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap(), (table, proof));
        message.right[0] = Bytes::from_static(&[2; 31]);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap_err().code, CERTIFICATE_INVALID);
    }
}
