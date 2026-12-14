use rtdb_value::{error::{Anomaly, ForbiddenKind, Kind, Result}, time::EventPosition};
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

/// The settlement owner supplies the event coordinates and evidence from authenticated history,
/// the locally accepted terminal observations, and a current authenticated authority position.
pub fn authorize_keyed_reaction(
    requested: ReactionTarget,
    event_birth: ExactBirth<'_>,
    event: EventPosition,
    provenance: &PermitProvenance,
    current: AuthorityPosition,
    tombstones: &PrincipalRevocations,
) -> Result<Authorized<ReactionTarget>> {
    provenance.require_realm(&requested.cell).map_err(|_| super::invalid_grant())?;
    let exact_event = requested.cell == *event_birth.cell && requested.pool == *event_birth.pool
        && requested.database != [0; 16] && requested.database == event_birth.database
        && !requested.birth_key.is_empty() && requested.birth_key.as_slice() == event_birth.key
        && requested.event == event && requested.event.transaction.0 > 0
        && requested.enrollment != [0; 16] && requested.firing != [0; 16] && requested.effect != [0; 32];
    let admitted = provenance.position();
    let same_authority = current.epoch() == admitted.epoch() && current.source() == admitted.source()
        && current.incarnation() == admitted.incarnation() && tombstones.cell() == requested.cell.as_str();
    let actor = match provenance.origin() {
        PermitOrigin::Configured { actor, .. } | PermitOrigin::Capability { actor, .. } => actor.clone(),
        PermitOrigin::Development { realm, name, .. } => TenantSelector::Local { realm: realm.clone(), subject: name.clone() },
    };
    let actor_revoked = tombstones.get(&actor::digest(Purpose::TerminalRevocation, &actor)).is_some();
    let grant_revoked = tombstones.get(&actor::authority_revocation(&requested.cell, provenance.origin())).is_some();
    match decision::reaction_decision(exact_event, same_authority, admitted.version(), current.version(), actor_revoked, grant_revoked) {
        decision::ReactionDecision::Admitted => Ok(Authorized { target: requested }),
        decision::ReactionDecision::Revoked => Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked).code(),
            "The authority that admitted the reaction's event is revoked")),
        decision::ReactionDecision::Unverified => Err(super::invalid_grant()),
    }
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
        let authorize = |requested: ReactionTarget, current: AuthorityPosition, snapshot: &PrincipalRevocations| {
            authorize_keyed_reaction(requested, ExactBirth { cell: &cell, pool: &pool, database: [4; 16], key: &[5] },
                event, &provenance, current, snapshot)
        };
        let mut snapshot = PrincipalRevocations::empty(cell.to_string());
        let foreign = actor("https://issuer.example/team");
        let revoke = |digest| TerminalPrincipalRevocation::new(cell.to_string(), digest, "00000000-0000-0000-0000-000000000073".parse().unwrap()).unwrap();
        snapshot.observe(revoke(actor::digest(Purpose::TerminalRevocation, &foreign))).unwrap();
        assert_eq!(authorize(target.clone(), position(7), &snapshot).unwrap().into_reaction_target(), target);
        let mut changed_birth = target.clone();
        changed_birth.birth_key = vec![6];
        assert!(authorize(changed_birth, position(7), &snapshot).is_err());
        let mut changed_event = target.clone();
        changed_event.event.ordinal += 1;
        assert!(authorize(changed_event, position(7), &snapshot).is_err());
        assert!(authorize(target.clone(), position(6), &snapshot).is_err());
        let foreign = PermitProvenance::from_recorded_structure(1, position(7), PermitOrigin::Configured {
            actor: TenantSelector::Local { realm: CellName::try_from("other".to_owned()).unwrap(), subject: "service".into() },
            grant: [3; 32],
        }).unwrap();
        assert!(authorize_keyed_reaction(target.clone(), ExactBirth { cell: &cell, pool: &pool, database: [4; 16], key: &[5] },
            event, &foreign, position(7), &snapshot).is_err());

        for digest in [actor::digest(Purpose::TerminalRevocation, &exact_actor), actor::authority_revocation(&cell, provenance.origin())] {
            let mut observed = snapshot.clone();
            observed.observe(revoke(digest)).unwrap();
            let failure = authorize(target.clone(), position(8), &observed).err().unwrap();
            assert_eq!(failure.kind, Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked));
            let stale = authorize(target.clone(), position(6), &observed).err().unwrap();
            assert_eq!(stale.code, super::super::invalid_grant().code);
            let foreign = AuthorityPosition::from_coordinates(2, [1; 32], [3; 16], 8).unwrap();
            let wrong_incarnation = authorize(target.clone(), foreign, &observed).err().unwrap();
            assert_eq!(wrong_incarnation.code, super::super::invalid_grant().code);
        }
    }
}
