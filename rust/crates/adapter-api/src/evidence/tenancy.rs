//! Opens a tenancy page at the selected cut and checks its projection and continuation.

use bytes::Bytes;
use super::certificate::ClientState;
use rtdb_history::certificate::{Invalid, ReadKind, Selection, VerifiedTenancy};
use rtdb_value::{cell::KeyHashRange, error::Result, place::FamilyKey};

use crate::{data::v1 as proto, typed::tenancy::{TenancyQuery, tenancy_cursor}};

/// Projects the span and its clipped owner cells from the verified certificate.
pub fn tenancy_entry(tenancy: &VerifiedTenancy) -> proto::TenancyEntry {
    let span = tenancy.span;
    let base = u128::from(span.cells.start & !u64::from(u32::MAX));
    let end = (span.cells.end_wide() - base) as u64;
    proto::TenancyEntry {
        range: Some(proto::CoordinateRange { start: span.cells.start as u32, end }),
        participant_digest: Bytes::copy_from_slice(&span.participant),
        tenure: span.tenure,
        decision_digest: Bytes::copy_from_slice(&span.decision),
        seated: tenancy.seated,
        claims_required: span.claims_required,
        owners: tenancy.owners.iter().map(|owner| proto::TenancyOwner {
            shard: owner.shard, epoch: owner.epoch,
            cells: owner.cells.iter().map(|cells| proto::CellWindow { start: cells.start, end: cells.end }).collect(),
        }).collect(),
    }
}

/// Checks the reply for the original request using the caller's authenticated table oid and family key.
/// The physical prefix must come from the request's binding, including when the page proves vacancy.
pub fn verify_tenancy_page(
    query: &TenancyQuery, table_oid: u32, key: FamilyKey, page: &proto::TenancyPage, state: &mut ClientState,
) -> Result<Vec<VerifiedTenancy>> {
    let invalid = || Invalid::Tenancy.anomaly();
    if query.at.is_some_and(|at| page.version != at) || page.family_id.as_ref() != key.family.0
        || page.spans.len() > query.limit.get()
    {
        return Err(invalid());
    }
    let window = match &page.next {
        None => query.window,
        Some(next) => {
            let (version, resume) = tenancy_cursor(next).ok_or_else(invalid)?;
            if version != page.version || page.spans.len() != query.limit.get() || u64::from(resume) >= query.window.end()
                || page.spans.last().and_then(|span| span.range.as_ref()).map(|range| range.end) != Some(u64::from(resume))
            {
                return Err(invalid());
            }
            KeyHashRange::new(query.window.start(), u64::from(resume)).ok_or_else(invalid)?
        }
    };
    let wire = page.certificate.as_ref().ok_or_else(invalid)?;
    let selection = Selection { tables: vec![table_oid], windows: vec![window.in_place(key.prefix)] };
    let kind = ReadKind::Tenancy { family: key.family };
    let mut next = state.clone();
    let verified = super::certificate::verify_wire(wire, query.database, page.version, &selection, &kind, &mut next)?;
    if !verified.tenancy.iter().map(tenancy_entry).eq(page.spans.iter().cloned()) {
        return Err(invalid());
    }
    *state = next;
    Ok(verified.tenancy)
}
