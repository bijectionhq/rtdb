//! The cell node's firing authority: the one grant-root observation a writer's firing gate re-authorizes every recorded
//! source of a gated reaction arm against (G2). One call takes one observation; every recorded source of the call is
//! decided by `authorize_keyed_reaction` under it.

#[path = "firing_authority_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod firing_authority_step;

use std::sync::Arc;

use rtdb_auth::{AuthConfig, RecordedConfiguredPolicy};
use rtdb_cell_records::records::ControlRecords;
use rtdb_domain::{
    admission::{AuthorityPosition, PermitOrigin, WriteAdmission},
    names::{CellName, PoolName},
};
use rtdb_fold_persisted::history::{RecordedRevision, RetirementObservation};
use rtdb_store::register::{Cell, Db};
use rtdb_trust::{
    authorization::{ReactionAuthority, ReactionObservation, ReactionTarget, RecordedWriteCoverage, authorize_keyed_reaction},
    capability::PoolRoots,
    receipt_namespace::ExactBirth,
    trust_roots::{TrustRootFreshness, unavailable},
};
use rtdb_value::error::{Anomaly, Kind, Result};
use rtdb_writer::writer::firing_gate::{FiringAuthority, FiringTarget, Observed, RecordedSource, SourceClass};
use uuid::Uuid;

pub(crate) struct CellFiringAuthority {
    realm: CellName,
    pool: PoolName,
    cell: Cell,
    records: ControlRecords,
    roots: Arc<TrustRootFreshness>,
    config: Arc<AuthConfig>,
}

impl CellFiringAuthority {
    pub(crate) fn new(
        realm: CellName, pool: PoolName, records: ControlRecords, roots: Arc<TrustRootFreshness>, config: Arc<AuthConfig>,
    ) -> Self {
        let cell = Cell::new(realm.as_str());
        Self { realm, pool, cell, records, roots, config }
    }

    fn open(&self, admission: &rtdb_format::event::EventAdmission) -> Result<WriteAdmission> {
        let wire = rtdb_wire::admission::decode_write_admission(admission.encoded())?;
        rtdb_wire::admission::open_write_admission(&wire, &self.realm)
    }
}

/// `position` is in the same authority as `floor` and does not predate it. An observation has to cover the Submit's own
/// admission (G4), and a fresh write's admission has to cover the observation at its decision.
fn covers(position: AuthorityPosition, floor: AuthorityPosition) -> bool {
    position.epoch() == floor.epoch() && position.source() == floor.source()
        && position.incarnation() == floor.incarnation() && position.version() >= floor.version()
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
    stream.position(firing_authority_step::standing_version(capability, roots.version(), policy).ok_or_else(unavailable)?)
}

#[async_trait::async_trait]
impl FiringAuthority for CellFiringAuthority {
    async fn decide(&self, target: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed> {
        let observed = match self.roots.observed() {
            Ok(observed) => observed,
            Err(error) if matches!(error.kind, Kind::Unavailable(_)) => return Ok(Observed::Withhold),
            Err(error) => return Err(error),
        };
        let current = match observed.position() {
            Some(position) => position?,
            None => return Ok(Observed::Withhold),
        };
        if !covers(current, self.open(target.submit_admission)?.provenance.position()) {
            return Ok(Observed::Withhold);
        }
        let revocations = observed.revocations()?;
        let admissions = sources.iter().map(|source| self.open(source.admission)).collect::<Result<Vec<_>>>()?;
        let database = Db(Uuid::from_bytes(target.database));
        let named = self.records.named(&self.cell, database).await?
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        let birth_key = rtdb_log::feed_key::at_birth(&named.value.feed_key, database.0);
        // The recorded revision is the authority for the configured policy; the node's effective policy is only its
        // verified preimage, and only a configured or development source needs it (confirm C1).
        let needs_policy = admissions.iter().any(|admission| {
            matches!(admission.provenance.origin(), PermitOrigin::Configured { .. } | PermitOrigin::Development { .. })
        });
        let policy = match (needs_policy, observed.roots().configured_policy()) {
            (false, _) => None,
            (true, None) => return Ok(Observed::Withhold),
            (true, Some(revision)) => {
                let name = named.value.name.clone().unwrap_or_default();
                match RecordedConfiguredPolicy::verified(Arc::clone(&self.config), self.realm.clone(), name, revision.digest()) {
                    Ok(policy) => Some((policy, RecordedRevision { digest: *revision.digest(), version: revision.version() })),
                    Err(drift) if drift.code == rtdb_trust::errors::CONFIGURATION_DRIFT => return Ok(Observed::Drift(drift)),
                    Err(error) => return Err(error),
                }
            }
        };
        let observation = ReactionObservation {
            current,
            revocations: &revocations,
            policy: policy.as_ref().map(|(policy, _)| policy as &dyn RecordedWriteCoverage),
        };
        let birth = || ExactBirth { cell: &self.realm, pool: &self.pool, database: target.database, key: &birth_key };
        let classes = sources.iter().zip(&admissions).map(|(source, admission)| {
            let requested = ReactionTarget {
                cell: self.realm.clone(), pool: self.pool.clone(), database: target.database, birth_key: birth_key.clone(),
                event: source.event, enrollment: source.enrollment, firing: source.firing, effect: target.effect,
            };
            Ok(match authorize_keyed_reaction(requested, birth(), source.event, &admission.provenance, source.labels, &observation)? {
                ReactionAuthority::Admitted(_) => SourceClass::Live,
                ReactionAuthority::Revoked => SourceClass::Retire,
                ReactionAuthority::Lagging => SourceClass::Withhold,
            })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Observed::Decided {
            observation: RetirementObservation { realm: self.realm.clone(), current, policy: policy.map(|(_, revision)| revision) },
            classes,
        })
    }

    fn require_current(&self, admission: &rtdb_format::event::EventAdmission) -> Result<()> {
        let admitted = self.open(admission)?.provenance;
        let observed = self.roots.observed().map_err(|_| unavailable())?;
        if covers(admitted.position(), standing(&observed, admitted.origin())?) { Ok(()) } else { Err(unavailable()) }
    }

    fn withheld(&self) -> Anomaly { unavailable() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_observation_covers_only_the_same_authority_at_or_after_the_admission() {
        let position = |incarnation, version| AuthorityPosition::from_coordinates(1, [1; 32], [incarnation; 16], version).unwrap();
        assert!(covers(position(2, 7), position(2, 7)), "the admitting position itself is covered");
        assert!(covers(position(2, 8), position(2, 7)));
        assert!(!covers(position(2, 6), position(2, 7)), "an observation behind the Submit's admission withholds");
        assert!(!covers(position(3, 9), position(2, 7)), "another incarnation is never a later observation");
    }

    #[test]
    fn a_permit_stands_only_under_the_roots_that_are_observed_at_its_decision() {
        use rtdb_domain::tenant::{AccountIncarnation, TenantSelector};
        use rtdb_trust::capability::{RootSet, RootStream};

        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let roots = |set| PoolRoots::new(realm.clone(), PoolName::try_from("pool".to_owned()).unwrap(), set, None);
        let stream = RootStream::new([1; 32], [2; 16]).unwrap();
        let actor = TenantSelector::Local {
            realm: realm.clone(), subject: "alice".to_owned(), incarnation: AccountIncarnation::new([5; 16]).unwrap(),
        };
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
