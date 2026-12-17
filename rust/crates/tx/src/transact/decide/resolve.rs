//! A fork family member's resolution of an erase by unit another database of its family issued
//! (`spec/erasure.allium` `MemberResolvesFamilyEraseInOrder`): its writer's own decision, which erases exactly the
//! versions of the member's own history carrying one of the erase's units and owes the member's own ledger entry.

use prost::Message as _;
use rtdb_value::coord::Version;

use crate::{family::proto, request::{FamilyResolution, resolution_namespace}};

use super::*;

/// A resolution's canonical request is this tag, then its `rtdb.tx.ResolutionAdmission` message. 0xff names wire type
/// 7, which no protobuf key takes, so no client's canonical request begins with it.
const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.family-erase.v1\0";

/// The checks a follower makes of a resolution's record: its canonical request names the erase its `FamilyErase`
/// effect resolves, under the resolution namespace and the receipt key of that erase, and it carries nothing a client
/// write carries.
pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let request = tx.request.as_ref().ok_or_else(invalid_record)?;
    let payload = request.payload()?.strip_prefix(ADMISSION_DOMAIN).ok_or_else(invalid_record)?;
    let admitted = proto::ResolutionAdmission::decode(payload).map_err(|_| invalid_record())?;
    let resolved: Vec<_> = tx.effects.iter().filter_map(|effect| match effect {
        Effect::FamilyErase { issuer, position, units } => Some((issuer.to_vec(), *position, units.iter().map(|unit| unit.to_vec()).collect::<Vec<_>>())),
        _ => None,
    }).collect();
    let named = (admitted.issuer.unwrap_or_default(), admitted.position.unwrap_or_default(), admitted.units);
    if resolved != [named]
        || tx.receipt_namespace != Some(resolution_namespace())
        || tx.adapter_frame.is_some()
        || tx.admitted_at > tx.receipt.system_time
        || tx.metadata.has_non_staging_edits() || tx.metadata.generation_floors().is_some()
        || (tx.staging_settlement().is_some() && !tx.has_erasure_staging_release())
    {
        return Err(invalid_record());
    }
    Ok(())
}

pub(crate) fn decide_resolution(view: &View<'_>, resolution: &FamilyResolution, frame: Frame, now: Timestamp, legal_erasure_bound: std::time::Duration,
) -> Result<Decision> {
    if let Some(receipt) = retry_receipt(view, resolution)? {
        return Ok(Decision::Answer(receipt));
    }
    let (key, fingerprint) = resolution.retry();
    let position = frame.position.0;
    let time = frame.time.ok_or_else(invalid_record)?.assigned().map_err(crate::system_time::time_refusal)?;
    let census_moment = frame.census_moment.ok_or_else(invalid_record)?;
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: time };
    let mut candidate = Candidate::new(view, cut, None)?;
    let ops = super::super::adapter_resolve::erasure::resolution_ops(view, &resolution.erase.units, cut.system_time)?;
    candidate.execute_adapter(ops)?;
    candidate.resolve_family(&resolution.erase);
    let Decided { mut metadata, mut effects } = candidate.into_decided();
    effects.extend(super::router::erase_models(view, &resolution.erase.units, Version(position))?);
    let dependency = view.head.snapshot().lineage_erasures().custody_edep(resolution.erase.issuer, resolution.erase.position);
    metadata.set_custody_edep(dependency, &effects);
    let receipt = Receipt {
        key: key.key.clone(),
        basis: cut.basis,
        system_time: cut.system_time,
        outcome: Outcome::Then,
        replayed: false,
        erasure: Some(rtdb_history::erasure_time::legal_erase_by_bound(cut.system_time, legal_erasure_bound)),
        adapter: None,
        reservation_guard: None, extension: None, admission: None,
        cancelled_deadlines: Vec::new(),
        not_after: None,
    };
    let payload = [ADMISSION_DOMAIN, &resolution.admission()].concat();
    let request = CanonicalRequest(bind_custody_edep(payload, dependency));
    let tx = ResolvedTransact {
        receipt_units: Default::default(), dated_units: Vec::new(),
        fingerprint,
        receipt,
        metadata,
        effects,
        receipt_namespace: key.namespace,
        admitted_at: now,
        census_moment,
        request: Some(request),
        adapter_frame: None,
        write_admission: None, receipt_elsewhere: false, reaction_retirements: None, foreign_deadlines: Default::default(), kept_owner: None,
        appended: None,
    };
    Ok(Decision::Append { position, tx, cut, typed_puts: BTreeMap::new(), typed: None })
}

impl ResolvedTransact {
    /// Whether this committed record is a family erase resolution, the writer's own order: recognised from its record
    /// alone (the resolution namespace, which no client's namespace digests to, and its `ResolutionAdmission` canonical
    /// request), never from timing.
    pub fn is_family_erase_resolution(&self) -> bool {
        self.receipt_namespace == Some(resolution_namespace()) && validate_admission(self).is_ok()
    }
}

/// The receipt of the member's resolution of the same erase, where it committed one: a resolution decides once.
pub(in crate::transact) fn retry_receipt(view: &View<'_>, resolution: &FamilyResolution) -> Result<Option<Receipt>> {
    let (key, fingerprint) = resolution.retry();
    let Some(stored) = view.receipt(key.namespace, &key.key)? else { return Ok(None) };
    let stored = stored.body()?;
    if !stored.compare(fingerprint)? {
        return Err(crate::transact::receipts::conflicting_key());
    }
    Ok(Some(replay(&stored.receipt)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_resolution_requests_keep_their_payload_with_or_without_a_dependency() -> Result<()> {
        let admission = proto::ResolutionAdmission {
            issuer: Some(vec![1; 16]), position: Some(2), units: vec![vec![3; 32]],
        }.encode_to_vec();
        let payload = [ADMISSION_DOMAIN, &admission].concat();
        for dependency in [None, Some(4)] {
            let request = CanonicalRequest(bind_custody_edep(payload.clone(), dependency));
            assert_eq!(request.custody_edep()?, dependency);
            assert_eq!(request.payload()?, payload.as_slice());
            assert!(request.decode().is_err(), "An internal resolution cannot decode as a client request");
        }
        Ok(())
    }
}
