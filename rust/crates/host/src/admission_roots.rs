//! Judges the admission of each write at its decision, against the grant roots that the cell node observes then.

#[path = "admission_roots_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_roots_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_roots_w41_step;

use std::sync::Arc;

use rtdb_domain::{
    admission::{AuthorityPosition, PermitOrigin},
    names::CellName,
};
use rtdb_trust::{capability::PoolRoots, trust_roots::{TrustRootFreshness, unavailable}};
use rtdb_value::error::Result;
use rtdb_writer::writer::admission_roots::AdmissionRoots;

pub(crate) struct CellAdmissionRoots {
    realm: CellName,
    roots: Arc<TrustRootFreshness>,
}

impl CellAdmissionRoots {
    pub(crate) fn new(realm: CellName, roots: Arc<TrustRootFreshness>) -> Self { Self { realm, roots } }
}

/// `position` is in the same authority as `floor` and does not predate it.
fn covers(position: AuthorityPosition, floor: AuthorityPosition) -> bool {
    admission_roots_w41_step::covers(
        position.epoch() == floor.epoch(), position.source() == floor.source(),
        position.incarnation() == floor.incarnation(), position.version(), floor.version(),
    )
}

/// Where a Permit of `origin` given under `observed` would stand: a capability at the version of the root set, and a
/// configured grant at the version that recorded the policy.
fn standing(observed: &PoolRoots, origin: &PermitOrigin) -> Result<AuthorityPosition> {
    let capability = match origin {
        PermitOrigin::Capability { .. } => true,
        PermitOrigin::Configured { .. } | PermitOrigin::Development { .. } => false,
    };
    let (roots, stream) = (observed.roots(), observed.stream().ok_or_else(unavailable)?);
    let policy = roots.configured_policy().map(|policy| policy.version());
    stream.position(admission_roots_step::standing_version(capability, roots.version(), policy).ok_or_else(unavailable)?)
}

impl AdmissionRoots for CellAdmissionRoots {
    fn require_current(&self, admission: &rtdb_schema_vocab::event::EventAdmission) -> Result<()> {
        let admitted = rtdb_wire::admission::open_write_admission(
            &rtdb_wire::admission::decode_write_admission(admission.encoded())?, &self.realm,
        )?.provenance;
        let observed = self.roots.observed().map_err(|_| unavailable())?;
        if covers(admitted.position(), standing(&observed, admitted.origin())?) { Ok(()) } else { Err(unavailable()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_covers_only_the_same_authority_at_or_before_it() {
        let position = |incarnation, version| AuthorityPosition::from_coordinates(1, [1; 32], [incarnation; 16], version).unwrap();
        assert!(covers(position(2, 7), position(2, 7)), "a position covers itself");
        assert!(covers(position(2, 8), position(2, 7)));
        assert!(!covers(position(2, 6), position(2, 7)), "an admission behind the observed roots does not cover them");
        assert!(!covers(position(3, 9), position(2, 7)), "another incarnation is never a later position");
    }

    #[test]
    fn a_permit_stands_only_under_the_roots_that_are_observed_at_its_decision() {
        use rtdb_domain::tenant::ActorKey;
        use rtdb_trust::capability::{RootSet, RootStream};

        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let roots = |set| PoolRoots::new(realm.clone(), PoolName::try_from("pool".to_owned()).unwrap(), set, None);
        let stream = RootStream::new([1; 32], [2; 16]).unwrap();
        let actor = ActorKey { cell: realm.clone(), digest: [5; 32] };
        let capability = PermitOrigin::Capability { actor: actor.clone(), member: [3; 32] };
        let configured = PermitOrigin::Configured { actor, grant: [3; 32] };

        let first = RootSet::genesis();
        let admitted = standing(&roots(first.clone()).in_stream(stream), &capability).unwrap();
        assert_eq!(admitted, stream.position(first.version()).unwrap());
        assert!(!covers(admitted, stream.position(first.version() + 1).unwrap()), "a later root set refuses the earlier Permit");
        assert!(standing(&roots(first.clone()), &capability).is_err(), "no Permit stands outside an authority epoch");
        assert!(standing(&roots(first).in_stream(stream), &configured).is_err(), "no policy is recorded yet");
    }
}
