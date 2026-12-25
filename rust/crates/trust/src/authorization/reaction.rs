use rtdb_value::{error::Result, time::EventPosition};
use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
use rtdb_domain::{
    names::{CellName, PoolName},
    principal_revocation::PrincipalRevocations,
    tenant::TenantSelector,
};

use crate::{actor::{self, Purpose}, receipt_namespace::ExactBirth};

use super::{Authorized, decision};

/// A selected effect at a particular firing of a keyed reaction on one committed event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReactionTarget {
    pub cell: CellName,
    pub pool: PoolName,
    pub database: [u8; 16],
    pub birth_key: Vec<u8>,
    pub event: EventPosition,
    pub enrollment: [u8; 16],
    pub firing: [u8; 16],
    pub effect: [u8; 32],
}

/// Write coverage under the effective configured policy whose digest the cell's grant-root stream recorded as its
/// latest revision. Only that recorded preimage decides whether a configured or development grant was withdrawn: a
/// node's unrecorded view never does.
pub trait RecordedWriteCoverage {
    /// Whether the recorded policy grants `actor` Write on the reaction's database covering the event's `labels`.
    fn covers_write(&self, actor: &TenantSelector, labels: &[Vec<u8>]) -> bool;
}

/// One authority observation, taken once for every source of a firing.
pub struct ReactionObservation<'a> {
    pub current: AuthorityPosition,
    pub revocations: &'a PrincipalRevocations,
    /// Present exactly when some source was admitted by a configured or development grant.
    pub policy: Option<&'a dyn RecordedWriteCoverage>,
}

/// The settled class of one source event under one observation. An anomalous source is an error.
pub enum ReactionAuthority {
    /// The admitting authority still holds: the exact effect may publish.
    Admitted(Authorized<ReactionTarget>),
    /// A terminal tombstone or a recorded policy revision withdrew the admitting authority. This is definite.
    Revoked,
    /// The observation has not reached the event's admitting position in the same authority. This is transient.
    Lagging,
}

/// The settlement owner supplies the event coordinates and evidence from authenticated history, the event's written
/// labels, and one current authenticated observation. A cell has exactly one authority cut, so an admission under
/// another epoch, source or incarnation is an anomaly, never a wait.
pub fn authorize_keyed_reaction(
    requested: ReactionTarget,
    event_birth: ExactBirth<'_>,
    event: EventPosition,
    provenance: &PermitProvenance,
    labels: &[Vec<u8>],
    observation: &ReactionObservation<'_>,
) -> Result<ReactionAuthority> {
    let current = observation.current;
    let tombstones = observation.revocations;
    let (realm_matches, exact_event) = exact_birth_and_realm(&requested, &event_birth, event, provenance);
    let admitted = provenance.position();
    let same_authority = same_authority_cut(current, admitted, tombstones, &requested);
    let actor = origin_actor(provenance.origin());
    let actor_revoked = tombstones.get(&actor::digest(Purpose::TerminalRevocation, &actor)).is_some();
    let grant_revoked = tombstones.get(&actor::authority_revocation(&requested.cell, provenance.origin())).is_some();
    let grant_withdrawn = origin_withdrawn(provenance.origin(), observation, actor, labels)?;
    match decision::reaction_decision(exact_event, realm_matches, same_authority, admitted.version(), current.version(),
        actor_revoked, grant_revoked, grant_withdrawn)
    {
        decision::ReactionDecision::Admitted => Ok(ReactionAuthority::Admitted(Authorized { target: requested })),
        decision::ReactionDecision::Revoked => Ok(ReactionAuthority::Revoked),
        decision::ReactionDecision::Lagging => Ok(ReactionAuthority::Lagging),
        decision::ReactionDecision::Anomalous => Err(super::invalid_grant()),
    }
}

fn exact_birth_and_realm(
    requested: &ReactionTarget, event_birth: &ExactBirth<'_>, event: EventPosition, recorded: &PermitProvenance,
) -> (bool, bool) {
    let provenance = recorded;
    let realm_matches = provenance.require_realm(&requested.cell).is_ok();
    let exact_event = requested.cell == *event_birth.cell && requested.pool == *event_birth.pool
        && requested.database != [0; 16] && requested.database == event_birth.database
        && !requested.birth_key.is_empty() && requested.birth_key.as_slice() == event_birth.key
        && requested.event == event
        && decision::valid_reaction_target(
            requested.event.transaction.0, &requested.enrollment, &requested.firing, &requested.effect,
        );
    (realm_matches, exact_event)
}

fn same_authority_cut(
    current: AuthorityPosition, admitted: AuthorityPosition, tombstones: &PrincipalRevocations, requested: &ReactionTarget,
) -> bool {
    let same_authority = current.epoch() == admitted.epoch() && current.source() == admitted.source()
        && current.incarnation() == admitted.incarnation() && tombstones.cell() == requested.cell.as_str();
    same_authority
}

fn origin_actor(origin: &PermitOrigin) -> TenantSelector {
    match origin {
        PermitOrigin::Configured { actor, .. } | PermitOrigin::Capability { actor, .. } => actor.clone(),
        PermitOrigin::Development { realm, name, incarnation, .. } =>
            TenantSelector::Local { realm: realm.clone(), subject: name.clone(), incarnation: *incarnation },
    }
}

fn origin_withdrawn(
    origin: &PermitOrigin, observation: &ReactionObservation<'_>, actor: TenantSelector, labels: &[Vec<u8>],
) -> Result<bool> {
    Ok(match origin {
        PermitOrigin::Capability { .. } => false,
        PermitOrigin::Configured { .. } | PermitOrigin::Development { .. } => {
            let policy = observation.policy.ok_or_else(super::invalid_grant)?;
            !policy.covers_write(&actor, labels)
        }
    })
}

impl Authorized<ReactionTarget> {
    /// A release or ordered submission can take only the exact authorized effect.
    pub fn into_reaction_target(self) -> ReactionTarget { self.target }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{position::TxId};
    use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

    use super::*;

    struct Coverage(bool);

    impl RecordedWriteCoverage for Coverage {
        fn covers_write(&self, _: &TenantSelector, _: &[Vec<u8>]) -> bool { self.0 }
    }

    fn class(result: Result<ReactionAuthority>) -> &'static str {
        match result {
            Ok(ReactionAuthority::Admitted(_)) => "admitted",
            Ok(ReactionAuthority::Revoked) => "revoked",
            Ok(ReactionAuthority::Lagging) => "lagging",
            Err(error) => {
                assert_eq!(error.code, super::super::invalid_grant().code);
                "anomalous"
            }
        }
    }

    #[test]
    fn a_keyed_reaction_rechecks_the_exact_event_and_each_terminal_tombstone() {
        let cell = CellName::try_from("home".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let actor = |issuer: &str| TenantSelector::Oidc { issuer: issuer.to_owned(), subject: "service".to_owned() };
        let position = |version| AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], version).unwrap();
        let exact_actor = actor("https://issuer.example/team/");
        let provenance = PermitProvenance::recorded(&cell, 1, position(7),
            PermitOrigin::Configured { actor: exact_actor.clone(), grant: [3; 32] }).unwrap();
        let event = EventPosition { transaction: TxId(19), ordinal: 3 };
        let target = ReactionTarget {
            cell: cell.clone(), pool: pool.clone(), database: [4; 16], birth_key: vec![5], event,
            enrollment: [6; 16], firing: [7; 16], effect: [8; 32],
        };
        let covered = Coverage(true);
        let authorize = |requested: ReactionTarget, current: AuthorityPosition, snapshot: &PrincipalRevocations| {
            authorize_keyed_reaction(requested, ExactBirth { cell: &cell, pool: &pool, database: [4; 16], key: &[5] },
                event, &provenance, &[], &ReactionObservation { current, revocations: snapshot, policy: Some(&covered) })
        };
        let mut snapshot = PrincipalRevocations::empty(cell.to_string());
        let foreign = actor("https://issuer.example/team");
        let revoke = |digest| TerminalPrincipalRevocation::new(cell.to_string(), digest, "00000000-0000-0000-0000-000000000073".parse().unwrap()).unwrap();
        snapshot.observe(revoke(actor::digest(Purpose::TerminalRevocation, &foreign))).unwrap();
        let Ok(ReactionAuthority::Admitted(authorized)) = authorize(target.clone(), position(7), &snapshot) else {
            panic!("the exact event under the admitting authority is admitted");
        };
        assert_eq!(authorized.into_reaction_target(), target);
        let mut changed_birth = target.clone();
        changed_birth.birth_key = vec![6];
        assert_eq!(class(authorize(changed_birth, position(7), &snapshot)), "anomalous");
        let mut changed_event = target.clone();
        changed_event.event.ordinal += 1;
        assert_eq!(class(authorize(changed_event, position(7), &snapshot)), "anomalous");
        assert_eq!(class(authorize(target.clone(), position(6), &snapshot)), "lagging");
        let foreign = PermitProvenance::from_recorded_structure(1, position(7), PermitOrigin::Configured {
            actor: TenantSelector::Local { realm: CellName::try_from("other".to_owned()).unwrap(), subject: "service".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) },
            grant: [3; 32],
        }).unwrap();
        assert_eq!(class(authorize_keyed_reaction(target.clone(), ExactBirth { cell: &cell, pool: &pool, database: [4; 16], key: &[5] },
            event, &foreign, &[], &ReactionObservation { current: position(7), revocations: &snapshot, policy: Some(&covered) })), "anomalous");

        for digest in [actor::digest(Purpose::TerminalRevocation, &exact_actor), actor::authority_revocation(&cell, provenance.origin())] {
            let mut observed = snapshot.clone();
            observed.observe(revoke(digest)).unwrap();
            assert_eq!(class(authorize(target.clone(), position(8), &observed)), "revoked");
            assert_eq!(class(authorize(target.clone(), position(6), &observed)), "lagging");
            let foreign = AuthorityPosition::from_coordinates(2, [1; 32], [3; 16], 8).unwrap();
            assert_eq!(class(authorize(target.clone(), foreign, &observed)), "anomalous");
        }
    }

    #[test]
    fn a_configured_source_is_withdrawn_only_by_recorded_write_coverage() {
        let cell = CellName::try_from("home".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let position = |version| AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], version).unwrap();
        let event = EventPosition { transaction: TxId(19), ordinal: 0 };
        let target = ReactionTarget {
            cell: cell.clone(), pool: pool.clone(), database: [4; 16], birth_key: vec![5], event,
            enrollment: [6; 16], firing: [7; 16], effect: [8; 32],
        };
        let snapshot = PrincipalRevocations::empty(cell.to_string());
        let development = PermitProvenance::recorded(&cell, 1, position(3),
            PermitOrigin::Development { realm: cell.clone(), name: "dev".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), rule: [9; 32] }).unwrap();
        let capability = PermitProvenance::recorded(&cell, 1, position(3), PermitOrigin::Capability {
            actor: TenantSelector::Local { realm: cell.clone(), subject: "svc".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, member: [9; 32],
        }).unwrap();
        let decide = |recorded: &PermitProvenance, policy: Option<&dyn RecordedWriteCoverage>| class(authorize_keyed_reaction(
            target.clone(), ExactBirth { cell: &cell, pool: &pool, database: [4; 16], key: &[5] }, event, recorded, &[],
            &ReactionObservation { current: position(4), revocations: &snapshot, policy }));
        assert_eq!(decide(&development, Some(&Coverage(true))), "admitted");
        assert_eq!(decide(&development, Some(&Coverage(false))), "revoked");
        assert_eq!(decide(&development, None), "anomalous");
        assert_eq!(decide(&capability, None), "admitted");
        assert_eq!(decide(&capability, Some(&Coverage(false))), "admitted");
    }
}
