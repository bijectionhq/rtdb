//! A fork family member's resolution of an erase by unit another database of its family issued
//! (`spec/erasure.allium` `MemberResolvesFamilyEraseInOrder`): its writer's own decision, which erases exactly the
//! versions of the member's own history carrying one of the erase's units and owes the member's own ledger entry.
//! Where one record cannot name every version, each part names some, and the last one resolves the erase. The issuer owes
//! such parts itself where its erase closed the units and left the rows to them.

use rtdb_value::coord::Version;
use rtdb_value::retry_identity::same_slot;

use crate::request::{FamilyResolution, resolution_namespace};

use super::{*, super::adapter_resolve::erasure::{Named, resolution_ops}, author::Engine};

#[path = "resolve_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod resolve_step;

/// A resolution's canonical request is this tag, then its `rtdb.tx.ResolutionAdmission` message. 0xff names wire type
/// 7, which no protobuf key takes, so no client's canonical request begins with it.
const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.family-erase.v1\0";

/// The checks a follower makes of a resolution's record: its canonical request names the erase its `FamilyErase`
/// effect resolves and the database whose receipt it is, under the resolution namespace and the receipt key of both, and it
/// carries nothing a client write carries.
pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let request = tx.request.as_ref().ok_or_else(invalid_record)?;
    let mut resolved = tx.effects.iter().filter(|effect| matches!(effect, Effect::FamilyErase { .. }));
    let Some(Effect::FamilyErase { issuer, position, units, part, .. }) = resolved.next() else { return Err(invalid_record()); };
    if !resolve_step::unique_resolution(resolved.next().is_some(), units.is_sorted_by(|left, right| left < right)) {
        return Err(invalid_record());
    }
    let resolution = FamilyResolution::new(tx.receipt.basis.database_id(), rtdb_fold_core::erasure::FamilyErase {
        issuer: *issuer, position: *position, units: units.iter().copied().collect(),
    }, *part);
    let (key, fingerprint) = resolution.retry();
    if !resolve_step::resolution_receipt(
        request == &canonical_resolution(&resolution, request.custody_edep()?),
        same_slot(key.key.as_bytes(), key.namespace, tx.receipt.key.as_bytes(), tx.receipt_namespace),
        tx.fingerprint == fingerprint, matches!(tx.receipt.outcome, Outcome::Then), tx.adapter_frame.is_some(),
        tx.admitted_at.0, tx.receipt.system_time.0,
    ) {
        return Err(invalid_record());
    }
    if !resolve_step::resolution_metadata(
        tx.metadata.has_non_staging_edits(), tx.metadata.generation_floors().is_some(),
        tx.staging_settlement().map(|_| tx.has_erasure_staging_release()),
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

fn canonical_resolution(resolution: &FamilyResolution, dependency: Option<u64>) -> RecordedRequest {
    let payload = resolve_step::request_payload(ADMISSION_DOMAIN, &resolution.admission());
    RecordedRequest::order(payload, dependency)
}

pub(crate) fn decide_resolution<'v>(view: &View<'v>, resolution: &FamilyResolution, frame: Frame, now: Timestamp, legal_erasure_bound: std::time::Duration,
) -> Result<Decision<'v>> {
    let vacant = match retry_receipt(view, resolution)? {
        Slot::Taken(receipt) => return Ok(Decision::Answer(receipt)),
        Slot::Vacant(vacant) => vacant,
    };
    let (key, fingerprint) = resolution.retry();
    let position = frame.position.0;
    let time = frame.assigned_at(view.cut)?;
    // A resolution is an erase: its `t_e` is its witness ceiling (Logkeeper `Stamp`), so its cutoffs are bounded (R17).
    crate::time_window::erase_stamp(time.time(), frame.witnessed_upper)?;
    let census_moment = frame.census_moment.ok_or_else(invalid_record)?;
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: time.time() };
    let mut candidate = Candidate::new(view, cut, None)?;
    let Named { ops, more, left } = resolution_ops(view, &resolution.erase.units, cut, resolution.budget)?;
    candidate.execute_adapter(ops, Engine::writes())?;
    candidate.resolve_family(&resolution.erase, resolution.part, more);
    let Decided { mut metadata, mut effects, author } = candidate.into_decided();
    // The first record of the erase in this database took the learned models with it.
    if resolve_step::takes_models(resolution.part) {
        effects.extend(super::router::erase_models(view, &super::router::ErasedSamples::Units(&resolution.erase.units), Version(position))?);
    }
    // The deadline of the erase counts here too, and its first record here can have set an earlier one. A resolution that lands
    // later than that is due at once.
    let masks = view.head.snapshot().lineage_erasures();
    let (issuer, erased_at) = (resolution.erase.issuer, resolution.erase.position);
    let first = masks.resolution_parts(issuer, erased_at).map(|first| first.erase_by.0);
    let erase_by = crate::time_window::erase_by(cut.system_time, legal_erasure_bound)?;
    let erase_by = Timestamp(crate::time_window::resolution_deadline(
        cut.system_time.0, erase_by.0, masks.family_due(issuer, erased_at).map(|due| due.0), first,
    ));
    let dependency = masks.custody_edep(issuer, erased_at);
    metadata.set_custody_edep(dependency, &effects);
    let receipt = Receipt {
        key: key.key.clone(),
        basis: cut.basis,
        system_time: cut.system_time,
        outcome: Outcome::Then,
        replayed: false,
        erasure: Some(erase_by),
        adapter: None,
        reservation_guard: None, admission: None, decision: None,
        cancelled_deadlines: Vec::new(),
    };
    let request = canonical_resolution(resolution, dependency);
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint,
        receipt,
        metadata,
        effects,
        receipt_namespace: key.namespace,
        admitted_at: now,
        census_moment,
        request: Some(request),
        adapter_frame: None,
        write_admission: None, reaction_retirements: None, opened: super::super::opened::Opened::default().leaving(left),
        appended: None,
    };
    Ok(Decision::Append { tx, typed: None, author, time, vacant })
}

impl ResolvedTransact {
    /// Whether this committed record is a family erase resolution, the writer's own order: recognised from its record
    /// alone (the resolution namespace, which no client's namespace digests to, and its `ResolutionAdmission` canonical
    /// request), never from timing.
    pub fn is_family_erase_resolution(&self) -> bool {
        resolve_step::in_namespace(self.receipt_namespace, resolution_namespace())
            && resolve_step::admitted(validate_admission(self))
    }
}

/// The receipt of the member's resolution of the same erase, where it committed one: a resolution decides once. A fork keeps
/// the receipts of the database it was forked from, and the key names the member, so it never finds that one's here.
pub(in crate::transact) fn retry_receipt<'v>(view: &View<'v>, resolution: &FamilyResolution) -> Result<Slot<'v, Receipt>> {
    if !resolve_step::names_member(&resolution.member, &view.cut.basis.database_id()) { return Err(invalid_record()); }
    let (key, fingerprint) = resolution.retry();
    let stored = match view.receipt(key.namespace, &key.key)? {
        Slot::Taken(stored) => stored.body()?,
        Slot::Vacant(vacant) => return Ok(Slot::Vacant(vacant)),
    };
    let receipt = resolve_step::replay_receipt(stored.compare(fingerprint), stored.receipt)
        .ok_or_else(crate::transact::receipts::conflicting_key)?;
    Ok(Slot::Taken(receipt.into_replay()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::family::proto;
    use prost::Message as _;

    #[test]
    fn replay_binds_the_resolution_ticket_and_unit_digest() -> Result<()> {
        let resolution = FamilyResolution::new([2; 16], rtdb_fold_core::erasure::FamilyErase {
            issuer: [1; 16], position: 5, units: [[3; 32]].into(),
        }, 0);
        let (key, fingerprint) = resolution.retry();
        let mut tx = ResolvedTransact {
            receipt: Receipt {
                key: key.key, basis: Basis::new([2; 16], 7), system_time: Timestamp(30),
                outcome: Outcome::Then, replayed: false, erasure: Some(Timestamp(40)), adapter: None,
                reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
            },
            fingerprint, receipt_namespace: key.namespace, request: Some(canonical_resolution(&resolution, None)),
            effects: vec![Effect::FamilyErase { issuer: [1; 16], position: 5, units: vec![[3; 32]], part: 0, more: false }],
            metadata: Metadata::default(), receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
            admitted_at: Timestamp(30), census_moment: Timestamp(30), adapter_frame: None, write_admission: None,
            reaction_retirements: None,
            opened: Default::default(), appended: None,
        };
        validate_admission(&tx)?;
        assert!(tx.is_family_erase_resolution());
        let namespace = tx.receipt_namespace.take();
        assert!(!tx.is_family_erase_resolution());
        tx.receipt_namespace = namespace;
        tx.check_owner_sections()?;
        let payload = TransactionRecord::Tx(tx.clone()).carried_payload()?;
        let TransactionRecord::Tx(reopened) = TransactionRecord::from_carried(
            payload.as_ref(),
        )?;
        assert!(reopened.metadata().is_empty());
        assert_eq!(crate::record_effect::closed_by(reopened.effects()), vec![rtdb_value::unit_digest::UnitDigest([3; 32])]);
        tx.fingerprint[0] ^= 1;
        assert!(tx.check_owner_sections().is_err());
        assert!(validate_admission(&tx).is_err());
        tx.fingerprint = fingerprint;
        tx.effects = vec![Effect::FamilyErase { issuer: [1; 16], position: 5, units: vec![[3; 32]], part: 1, more: true }];
        assert!(validate_admission(&tx).is_err(), "a part has a receipt key and a request of its own");
        let part = FamilyResolution { budget: 1, ..FamilyResolution::new([2; 16], resolution.erase.clone(), 1) };
        let (key, fingerprint) = part.retry();
        assert_eq!((key.clone(), fingerprint), FamilyResolution::new([2; 16], resolution.erase.clone(), 1).retry(), "a smaller part is the same part");
        (tx.receipt.key, tx.fingerprint, tx.request) = (key.key, fingerprint, Some(canonical_resolution(&part, None)));
        validate_admission(&tx)?;
        tx.receipt.key = RetryIdentity::perpetual([9; 16])?;
        assert!(validate_admission(&tx).is_err());
        Ok(())
    }

    /// A fork inherits the receipts of its parent. It resolves the same erase, and the same part of it, under a key of its own,
    /// and a record of the fork that carries the parent's key or request is refused.
    #[test]
    fn a_fork_and_its_parent_resolve_one_erase_under_two_keys() -> Result<()> {
        let erase = rtdb_fold_core::erasure::FamilyErase { issuer: [1; 16], position: 5, units: [[3; 32]].into() };
        let [parent, fork] = [[2; 16], [4; 16]];
        let mut keys = std::collections::BTreeSet::new();
        for part in [0, 1, u64::MAX] {
            let record = |member: [u8; 16], named: [u8; 16]| {
                let resolution = FamilyResolution::new(named, erase.clone(), part);
                let (key, fingerprint) = resolution.retry();
                ResolvedTransact {
                    receipt: Receipt {
                        key: key.key, basis: Basis::new(member, 7), system_time: Timestamp(30),
                        outcome: Outcome::Then, replayed: false, erasure: Some(Timestamp(40)), adapter: None,
                        reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
                    },
                    fingerprint, receipt_namespace: key.namespace, request: Some(canonical_resolution(&resolution, None)),
                    effects: vec![Effect::FamilyErase { issuer: [1; 16], position: 5, units: vec![[3; 32]], part, more: false }],
                    metadata: Metadata::default(), receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
                    admitted_at: Timestamp(30), census_moment: Timestamp(30), adapter_frame: None, write_admission: None,
                    reaction_retirements: None,
                    opened: Default::default(), appended: None,
                }
            };
            for member in [parent, fork] {
                let own = record(member, member);
                validate_admission(&own)?;
                assert!(keys.insert(own.receipt.key.as_bytes().to_vec()), "each database and part has a key of its own");
            }
            assert!(validate_admission(&record(fork, parent)).is_err(), "the parent's resolution is not the fork's");
        }
        Ok(())
    }

    #[test]
    fn internal_resolution_requests_keep_their_payload_with_or_without_a_dependency() -> Result<()> {
        let admission = proto::ResolutionAdmission {
            issuer: Some(vec![1; 16]), position: Some(2), units: vec![vec![3; 32]], part: None, member: Some(vec![4; 16]),
        }.encode_to_vec();
        let payload = [ADMISSION_DOMAIN, &admission].concat();
        for dependency in [None, Some(4)] {
            let request = RecordedRequest::order(payload.clone(), dependency);
            assert_eq!(request.custody_edep()?, dependency);
            assert_eq!(request.payload()?, payload.as_slice());
            assert!(request.decode().is_err(), "An internal resolution cannot decode as a client request");
        }
        Ok(())
    }
}
