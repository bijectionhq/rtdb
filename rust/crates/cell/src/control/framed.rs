//! Framed operator administration: the actor an admitted Cell control channel proved and the exact typed operation
//! of each Admin request, which [`rtdb_trust::operator::authorize`] joins into one Permit.

use rtdb_effects::WallTime;
use rtdb_identity::network_caps::ControlOperator;
use rtdb_trust::operator::{FramedOperator, OperatorEffect, OperatorOperation, OperatorTarget};
use sha2::{Digest, Sha256};

use crate::admin::Request;

/// The framed operator actor that the admitted Cell control channel proved.
pub(super) fn actor(operator: &ControlOperator) -> FramedOperator {
    FramedOperator::authenticated_control_member(
        operator.cell().clone(),
        *operator.node().as_uuid().as_bytes(),
        operator.key(),
        WallTime::from_system_time(operator.not_after()),
    )
}

/// The exact typed target, effect and canonical request digest of one Admin request.
pub(super) fn operation(request: &Request) -> OperatorOperation {
    let effect = if request.mutates() { OperatorEffect::Write } else { OperatorEffect::Read };
    let database = |name: &str| OperatorTarget::Database { name: name.to_owned() };
    let target = match request {
        Request::RotateFounderTrust { .. } => OperatorTarget::FounderTrust,
        Request::ReadStaleWorkBound { founder } | Request::RaiseStaleWorkBound { founder, .. } =>
            OperatorTarget::Founder { founder: *founder.0.as_bytes() },
        Request::RebuildFenceRegisters { actor, lineage, .. } =>
            OperatorTarget::FenceLineage { actor: actor.digest(), lineage: lineage.as_str().to_owned() },
        Request::Create { name, pool, .. } => OperatorTarget::Create { pool: pool.as_str().to_owned(), name: name.clone() },
        Request::Fork { parent, child, .. } => OperatorTarget::Fork { parent: parent.clone(), child: child.clone() },
        Request::Drop { name } | Request::Restore { name, .. } | Request::DeclareLoss { name, .. }
        | Request::SetHistoryWindow { name, .. } | Request::EditCensusRegister { name, .. }
        | Request::RestorePoints { name } | Request::Resolve { name } => database(name),
        Request::ReadQuarantine { name } => OperatorTarget::Quarantine { name: name.clone(), database: None },
        Request::AcceptQuarantine { name, db, .. } =>
            OperatorTarget::Quarantine { name: name.clone(), database: Some(*db.0.as_bytes()) },
        Request::Move { name, to_pool } => OperatorTarget::Move { name: name.clone(), to_pool: to_pool.as_str().to_owned() },
        Request::Route { name, pool } => OperatorTarget::Route { name: name.clone(), pool: pool.as_str().to_owned() },
        Request::PoolSigner { name, pool } => OperatorTarget::PoolSigner { name: name.clone(), pool: pool.as_str().to_owned() },
        Request::Extension(payload) => OperatorTarget::Extension { family: payload.family().to_owned() },
    };
    OperatorOperation { target, effect, request: digest(request) }
}

/// A fixture actor standing in for one admitted control channel.
#[cfg(test)]
pub(super) fn fixture_actor(cell: rtdb_domain::names::CellName, node: u8, key: u8, not_after: WallTime) -> FramedOperator {
    FramedOperator::authenticated_control_member(cell, [node; 16], [key; 32], not_after)
}

fn digest(request: &Request) -> [u8; 32] {
    let canonical = serde_json::to_vec(request).expect("an admin request always encodes");
    Sha256::new_with_prefix(b"rtdb.authz/framed-operator-request/v1\0").chain_update(canonical).finalize().into()
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::{Db, Pool};

    use super::*;

    #[test]
    fn each_admin_request_names_its_exact_target_effect_and_request() {
        let moved = Request::Move { name: "orders".into(), to_pool: Pool::new("blue") };
        let other = Request::Move { name: "orders".into(), to_pool: Pool::new("green") };
        let operation = super::operation(&moved);
        assert_eq!(operation.target, OperatorTarget::Move { name: "orders".into(), to_pool: "blue".into() });
        assert_eq!(operation.effect, OperatorEffect::Write);
        assert_ne!(operation.request, super::operation(&other).request);
        assert_eq!(super::operation(&Request::Resolve { name: "orders".into() }).effect, OperatorEffect::Read);
        let accept = Request::AcceptQuarantine { name: "orders".into(), db: Db(uuid::Uuid::from_u128(9)), seal: vec![1] };
        assert_eq!(super::operation(&accept).target, OperatorTarget::Quarantine {
            name: "orders".into(), database: Some(*uuid::Uuid::from_u128(9).as_bytes()),
        });
    }
}
