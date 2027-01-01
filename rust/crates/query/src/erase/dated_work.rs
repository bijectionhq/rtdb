//! Ordered judgment of dated work from authenticated owner evidence.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};

use rtdb_storage_encoding::{coord::{Cut, DatabaseId, TimedCut}, key_id::KeyId};
use rtdb_value::timestamp::Timestamp;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod earliest_end;
use earliest_end::{committed_origin, earliest_end, finite, fixed_expiry, request_window};

/// A unit's original committed admission. Exact lineage openings carry this
/// value forward across forks, restores, and admitted loss successors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatedUnitAdmission {
    unit: KeyId,
    founder: DatabaseId,
    origin: TimedCut,
    expires_at: Timestamp,
}

impl DatedUnitAdmission {
    /// Reconstructs evidence from its authenticated ordered frame.
    pub fn from_committed(unit: KeyId, founder: DatabaseId, origin: TimedCut, expires_at: Timestamp) -> Self {
        Self { unit, founder, origin, expires_at }
    }

    pub fn unit(&self) -> KeyId { self.unit }
    pub fn founder(&self) -> DatabaseId { self.founder }
    pub fn origin(&self) -> TimedCut { self.origin }
    pub fn expires_at(&self) -> Timestamp { self.expires_at }
}

/// Identity covered by separately authenticated request expiry evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestIdentity<'a> {
    pub database: DatabaseId,
    pub namespace: Option<[u8; 32]>,
    pub key: &'a [u8],
    pub fingerprint: [u8; 32],
}

/// The request verifier supplies the lifetime at its signed issuance, from
/// immutable policy evidence at that issuance.
pub struct RequestExpiry<'a> {
    pub identity: RequestIdentity<'a>,
    pub founder: DatabaseId,
    pub issued_at: Timestamp,
    pub expires_at: Timestamp,
    pub lifetime_at_issuance_micros: NonZeroU64,
}

#[derive(Clone, Copy)]
pub enum UnitEvidence {
    /// A positive, request-bound first-mint proof on the deciding member's
    /// ordered predecessor. Point vacancy alone cannot establish this.
    FirstMint { predecessor: Cut },
    Committed(DatedUnitAdmission),
}

/// Inputs obtained by the ordered owner from the authenticated request, the
/// current tenure witness and the exact UnitStore lineage and History opening.
/// The unit window is immutable class policy at this ordered mint.
pub struct OpenedDatedWork<'a> {
    pub request: RequestExpiry<'a>,
    pub witnessed_lower: Option<Timestamp>,
    pub mint_window_micros: Option<NonZeroU64>,
    pub units: BTreeMap<KeyId, UnitEvidence>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Malformed,
    Expired,
    AuthorityUnavailable,
}

#[derive(Debug)]
pub struct AdmittedWork {
    new_units: Vec<DatedUnitAdmission>,
    admit_before: Timestamp,
}

impl AdmittedWork {
    pub fn into_parts(self) -> (Vec<DatedUnitAdmission>, Timestamp) {
        (self.new_units, self.admit_before)
    }
}

/// Returns the immediate predecessor only for evidence bound to this request and decision.
fn check_request(
    request: RequestIdentity<'_>, founder: DatabaseId, decision: TimedCut, expiry: &RequestExpiry<'_>,
) -> Result<Cut, Refusal> {
    let within_window = request_window(
        decision.system_time.0, expiry.issued_at.0, expiry.expires_at.0, expiry.lifetime_at_issuance_micros.get(),
    );
    let position = earliest_end::request_predecessor(
        expiry.identity == request, expiry.founder == founder, founder.0 != [0; 16],
        request.database.0 != [0; 16], request.database.0 == decision.basis.database_id(),
        decision.basis.position(), within_window,
    ).ok_or(Refusal::Malformed)?;
    Ok(Cut::new(request.database.0, position))
}

/// Whether the evidence names only written units, and holds for each of them. The request has passed `check_request`.
fn check_units(
    predecessor: Cut, founder: DatabaseId, decision: TimedCut, written: &BTreeSet<KeyId>,
    units: &BTreeMap<KeyId, UnitEvidence>,
) -> Result<(), Refusal> {
    if units.keys().any(|unit| !written.contains(unit)) {
        return Err(Refusal::Malformed);
    }
    for (unit, proof) in units {
        if !is_evidenced(unit, proof, founder, predecessor, decision) {
            return Err(Refusal::Malformed);
        }
    }
    Ok(())
}

/// Whether `proof` shows the first mint of `unit` at this decision, or its committed admission before it.
fn is_evidenced(unit: &KeyId, proof: &UnitEvidence, founder: DatabaseId, predecessor: Cut, decision: TimedCut) -> bool {
    match proof {
        UnitEvidence::FirstMint { predecessor: witnessed } => *witnessed == predecessor,
        UnitEvidence::Committed(admission) => earliest_end::committed_evidence(
            admission.unit == *unit, admission.founder == founder, admission.origin.basis.database_id() != [0; 16],
            committed_origin(
                admission.origin.basis.database_id() == predecessor.database_id(),
                admission.origin.basis.position(), predecessor.position(),
                admission.origin.system_time.0, decision.system_time.0, admission.expires_at.0,
            ),
        ),
    }
}

/// The shared hosted and embedded decision, after exact committed retry and
/// authorization. The owner supplies the exact selected effect's written units.
pub fn admit(
    request: RequestIdentity<'_>, founder: DatabaseId, decision: TimedCut, written: &BTreeSet<KeyId>,
    evidence: OpenedDatedWork<'_>,
) -> Result<AdmittedWork, Refusal> {
    let OpenedDatedWork { request: expiry, witnessed_lower, mint_window_micros, units } = evidence;
    let predecessor = check_request(request, founder, decision, &expiry)?;
    check_units(predecessor, founder, decision, written, &units)?;
    let lower = witnessed_lower.filter(|time| finite(time.0)).ok_or(Refusal::AuthorityUnavailable)?;
    let committed: Vec<_> = units.values().filter_map(|proof| match proof {
        UnitEvidence::Committed(admission) => Some(admission.expires_at.0),
        UnitEvidence::FirstMint { .. } => None,
    }).collect();
    let mut admit_before = earliest_end(expiry.expires_at.0, &committed, lower.0).ok_or(Refusal::Expired)?;
    if units.len() != written.len() {
        return Err(Refusal::AuthorityUnavailable);
    }

    let mut new_units = Vec::new();
    for (unit, proof) in units {
        if let UnitEvidence::FirstMint { .. } = proof {
            let window = mint_window_micros.ok_or(Refusal::AuthorityUnavailable)?;
            let expires_at = fixed_expiry(decision.system_time.0, window.get())
                .map(Timestamp).ok_or(Refusal::Malformed)?;
            admit_before = earliest_end(admit_before, &[expires_at.0], lower.0).ok_or(Refusal::Expired)?;
            new_units.push(DatedUnitAdmission { unit, founder, origin: decision, expires_at });
        }
    }
    Ok(AdmittedWork { new_units, admit_before: Timestamp(admit_before) })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DATABASE: DatabaseId = DatabaseId([6; 16]);
    const FOUNDER: DatabaseId = DatabaseId([1; 16]);
    const UNIT: KeyId = KeyId([7; 32]);
    const REQUEST: RequestIdentity<'static> =
        RequestIdentity { database: DATABASE, namespace: Some([9; 32]), key: b"original", fingerprint: [2; 32] };

    fn decision() -> TimedCut {
        TimedCut { basis: Cut::new(DATABASE.0, 3), system_time: Timestamp(30) }
    }

    fn evidence(proof: UnitEvidence) -> OpenedDatedWork<'static> {
        OpenedDatedWork {
            request: RequestExpiry {
                identity: REQUEST, founder: FOUNDER, issued_at: Timestamp(10), expires_at: Timestamp(48),
                lifetime_at_issuance_micros: NonZeroU64::new(40).unwrap(),
            },
            witnessed_lower: Some(Timestamp(29)),
            mint_window_micros: NonZeroU64::new(20),
            units: BTreeMap::from([(UNIT, proof)]),
        }
    }

    #[test]
    fn the_mint_window_can_cross_the_epoch_but_never_reach_an_unbounded_endpoint() {
        assert!(!finite(Timestamp::MIN.0));
        assert!(!finite(Timestamp::MAX.0));
        assert_eq!(fixed_expiry(i64::MIN + 1, u64::MAX - 2), Some(i64::MAX - 1));
        assert_eq!(fixed_expiry(i64::MIN + 1, u64::MAX - 1), None);
        assert_eq!(fixed_expiry(i64::MIN + 1, u64::MAX), None);
    }

    #[test]
    fn first_mint_requires_the_exact_ordered_predecessor_and_class_lifetime() {
        let written = BTreeSet::from([UNIT]);
        let first = UnitEvidence::FirstMint { predecessor: Cut::new(DATABASE.0, 2) };
        let admitted = admit(REQUEST, FOUNDER, decision(), &written, evidence(first)).unwrap();
        let (mints, cutoff) = admitted.into_parts();
        assert_eq!(mints, [DatedUnitAdmission {
            unit: UNIT, founder: FOUNDER, origin: decision(), expires_at: Timestamp(50),
        }]);
        assert_eq!(cutoff, Timestamp(48));

        let stale = evidence(UnitEvidence::FirstMint { predecessor: Cut::new(DATABASE.0, 1) });
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, stale).unwrap_err(), Refusal::Malformed);
        let mut missing = evidence(first);
        missing.mint_window_micros = None;
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, missing).unwrap_err(), Refusal::AuthorityUnavailable);
        let mut missing = evidence(first);
        missing.units.clear();
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, missing).unwrap_err(), Refusal::AuthorityUnavailable);
    }

    #[test]
    fn inherited_work_keeps_its_original_expiry_and_the_request_has_its_own_cutoff() {
        let proof = UnitEvidence::Committed(DatedUnitAdmission {
            unit: UNIT, founder: FOUNDER,
            origin: TimedCut { basis: Cut::new(FOUNDER.0, 19), system_time: Timestamp(15) },
            expires_at: Timestamp(45),
        });
        let written = BTreeSet::from([UNIT]);
        let mut raised = evidence(proof);
        raised.mint_window_micros = NonZeroU64::new(200);
        assert_eq!(
            admit(REQUEST, FOUNDER, decision(), &written, raised).unwrap().into_parts(),
            (Vec::new(), Timestamp(45)),
        );
        let mut reached = evidence(proof);
        reached.witnessed_lower = Some(Timestamp(45));
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, reached).unwrap_err(), Refusal::Expired);
        let mut reached = evidence(proof);
        reached.request.expires_at = Timestamp(25);
        reached.witnessed_lower = Some(Timestamp(25));
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, reached).unwrap_err(), Refusal::Expired);
    }

    #[test]
    fn a_local_committed_mint_must_already_exist_at_the_deciding_predecessor() {
        let written = BTreeSet::from([UNIT]);
        let origin = |position| evidence(UnitEvidence::Committed(DatedUnitAdmission {
            unit: UNIT, founder: FOUNDER,
            origin: TimedCut { basis: Cut::new(DATABASE.0, position), system_time: Timestamp(25) },
            expires_at: Timestamp(45),
        }));
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, origin(2)).unwrap().into_parts(), (vec![], Timestamp(45)));
        for position in [3, 4] {
            assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, origin(position)).unwrap_err(), Refusal::Malformed);
        }
    }

    #[test]
    fn the_request_lifetime_is_measured_at_issuance_even_before_the_epoch() {
        let issued = i64::MIN + 1;
        let expires = i64::MAX - 1;
        assert!(request_window(issued, issued, expires, u64::MAX - 2));
        assert!(!request_window(issued, issued, expires, u64::MAX - 3));
        assert!(!request_window(issued - 1, issued, expires, u64::MAX));
        assert!(!request_window(10, 11, 12, 1));
        assert!(!request_window(10, 10, 10, 1));
    }

    #[test]
    fn only_a_foreign_line_can_supply_a_later_position_but_never_a_later_time() {
        assert!(committed_origin(false, 8, 2, 30, 30, 31));
        assert!(!committed_origin(true, 8, 2, 30, 30, 31));
        assert!(!committed_origin(false, 8, 2, 31, 30, 32));
        assert!(!committed_origin(false, 0, 2, 30, 30, 31));
        assert!(!committed_origin(false, 8, 2, 30, 30, 30));
    }

    #[test]
    fn dated_request_evidence_cannot_move_to_another_request_or_extend_its_issuance_window() {
        let written = BTreeSet::from([UNIT]);
        let first = UnitEvidence::FirstMint { predecessor: Cut::new(DATABASE.0, 2) };
        let changed = RequestIdentity { fingerprint: [3; 32], ..REQUEST };
        assert_eq!(admit(changed, FOUNDER, decision(), &written, evidence(first)).unwrap_err(), Refusal::Malformed);
        let changed = RequestIdentity { namespace: Some([10; 32]), ..REQUEST };
        assert_eq!(admit(changed, FOUNDER, decision(), &written, evidence(first)).unwrap_err(), Refusal::Malformed);
        let mut extended = evidence(first);
        extended.request.expires_at = Timestamp(51);
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, extended).unwrap_err(), Refusal::Malformed);
        let mut missing = evidence(first);
        missing.witnessed_lower = Some(Timestamp::MIN);
        assert_eq!(admit(REQUEST, FOUNDER, decision(), &written, missing).unwrap_err(), Refusal::AuthorityUnavailable);
    }
}
