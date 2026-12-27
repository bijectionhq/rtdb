//! The typed operation of each Admin request, which [`rtdb_trust::operator::authorize`] joins with the
//! actor its channel proved.

use rtdb_trust::operator::{OperatorEffect, OperatorOperation, OperatorTarget};
use sha2::{Digest, Sha256};

use crate::admin::Request;

/// The exact typed target, effect and canonical request digest of one Admin request.
pub(crate) fn operation(request: &Request) -> OperatorOperation {
    let effect = if request.mutates() { OperatorEffect::Write } else { OperatorEffect::Read };
    let target = target_of(request);
    OperatorOperation { target, effect, request: digest(request) }
}

/// What a request acts on, by its own names.
fn target_of(request: &Request) -> OperatorTarget {
    match request {
        Request::ReadStaleWorkBound { founder } | Request::RaiseStaleWorkBound { founder, .. } =>
            OperatorTarget::Founder { founder: *founder.0.as_bytes() },
        Request::Fork { parent, child, .. } => OperatorTarget::Fork { parent: parent.clone(), child: child.clone() },
        Request::Drop { name, .. } | Request::Restore { name, .. } | Request::DeclareLoss { name, .. }
        | Request::SetHistoryWindow { name, .. } | Request::RestorePoints { name } | Request::Resolve { name }
        | Request::ReadLostErases { name } | Request::ReadQuarantine { name } | Request::AcceptQuarantine { name, .. } =>
            database_target(request, name.clone()),
        Request::Create { pool, .. } | Request::Move { to_pool: pool, .. } | Request::Route { pool, .. }
        | Request::PoolSigner { pool, .. } | Request::SettleMember { pool, .. }
        | Request::ReadPoolKek { pool } | Request::RotatePoolKek { pool, .. } => pool_target(request, pool.as_str().to_owned()),
        Request::Members { pool } => OperatorTarget::Members { pool: pool.as_ref().map(|pool| pool.as_str().to_owned()) },
        Request::RotateFounderTrust { .. } | Request::SetAccount { .. } | Request::ListAccounts { .. }
        | Request::ReadStoreAdmission {} | Request::SetStoreAdmission { .. } => cell_target(request),
        Request::Extension(payload) => OperatorTarget::Extension { family: payload.family().to_owned() },
    }
}

fn database_target(request: &Request, name: String) -> OperatorTarget {
    if let Request::ReadQuarantine { .. } = request {
        return OperatorTarget::Quarantine { name, database: None };
    }
    if let Request::AcceptQuarantine { db, .. } = request {
        return OperatorTarget::Quarantine { name, database: Some(*db.0.as_bytes()) };
    }
    OperatorTarget::Database { name }
}

fn pool_target(request: &Request, pool: String) -> OperatorTarget {
    if let Request::Create { name, .. } = request {
        return OperatorTarget::Create { name: name.clone(), pool };
    }
    if let Request::Move { name, .. } = request {
        return OperatorTarget::Move { name: name.clone(), to_pool: pool };
    }
    if let Request::Route { name, .. } = request {
        return OperatorTarget::Route { name: name.clone(), pool };
    }
    if let Request::PoolSigner { name, .. } = request {
        return OperatorTarget::PoolSigner { name: name.clone(), pool };
    }
    if let Request::SettleMember { node, .. } = request {
        return OperatorTarget::Node { pool, node: node.as_str().to_owned() };
    }
    OperatorTarget::PoolKek { pool }
}

fn cell_target(request: &Request) -> OperatorTarget {
    if let Request::RotateFounderTrust { .. } = request {
        return OperatorTarget::FounderTrust;
    }
    if let Request::SetAccount { account, .. } = request {
        return OperatorTarget::Accounts { account: Some(account.clone()) };
    }
    if let Request::ListAccounts { .. } = request {
        return OperatorTarget::Accounts { account: None };
    }
    OperatorTarget::StoreAdmission
}

#[allow(clippy::expect_used, reason = "The variants of a request are strings, numbers and lists, which JSON always takes. A digest of nothing would let one permit pass for another request.")]
fn digest(request: &Request) -> [u8; 32] {
    let canonical = serde_json::to_vec(request).expect("an admin request always encodes");
    Sha256::new_with_prefix(b"rtdb.authz/operator-request/v1\0").chain_update(canonical).finalize().into()
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::{Db, NodeId, Pool};

    use super::*;

    #[test]
    fn an_operators_drop_names_the_writer_it_suspended() {
        let order = |writer: &str| format!(
            r#"{{"operation":"drop","name":"orders",{writer}"statement":{{"dropped":"{0}","listed":"{0}","restore":null,"coverage":"target_only"}}}}"#,
            uuid::Uuid::from_u128(1),
        );
        let named: Request = serde_json::from_str(&order(r#""writer_epoch":4,"#)).unwrap();
        assert!(matches!(&named, Request::Drop { writer_epoch, .. } if writer_epoch.get() == 4));
        let missing = serde_json::from_str::<Request>(&order("")).unwrap_err().to_string();
        assert!(missing.contains("writer_epoch"), "{missing}");
        assert!(serde_json::from_str::<Request>(&order(r#""writer_epoch":0,"#)).is_err());
        assert!(matches!(&named, Request::Drop { lost_keepers: None, holds_read_after_quarantine: None, .. }));
        assert!(matches!(&named, Request::Drop { owed_counters_abandoned: false, .. }), "nobody gives up a counter silently");
        let given_up: Request = serde_json::from_str(&order(r#""writer_epoch":4,"owed_counters_abandoned":true,"#)).unwrap();
        assert!(matches!(&given_up, Request::Drop { owed_counters_abandoned: true, .. }));
        let digest = serde_json::to_string(&[7_u8; 32]).unwrap();
        let stated: Request = serde_json::from_str(&order(&format!(r#""writer_epoch":4,"holds_read_after_quarantine":{digest},"#))).unwrap();
        assert!(matches!(&stated, Request::Drop { holds_read_after_quarantine: Some(told), .. } if *told == [7; 32]));
        let lost = r#""lost_keepers":{"keepers":["1"],"terminated":["i-1"],"statement":"gone","confirmed":true},"#;
        let over: Request = serde_json::from_str(&order(&format!(r#""writer_epoch":4,{lost}"#))).unwrap();
        assert!(matches!(&over, Request::Drop { lost_keepers: Some(lost), .. } if lost.confirmed && lost.keepers == ["1"]));
    }

    #[test]
    fn each_admin_request_names_its_exact_target_effect_and_request() {
        let moved = Request::Move { name: "orders".into(), to_pool: Pool::new("blue") };
        let other = Request::Move { name: "orders".into(), to_pool: Pool::new("green") };
        let operation = super::operation(&moved);
        assert_eq!(operation.target, OperatorTarget::Move { name: "orders".into(), to_pool: "blue".into() });
        assert_eq!(operation.effect, OperatorEffect::Write);
        assert_ne!(operation.request, super::operation(&other).request);
        assert_eq!(super::operation(&Request::Resolve { name: "orders".into() }).effect, OperatorEffect::Read);
        let members = super::operation(&Request::Members { pool: Some(Pool::new("blue")) });
        assert_eq!(members.target, OperatorTarget::Members { pool: Some("blue".into()) });
        assert_eq!(members.effect, OperatorEffect::Read);
        let settle = |instance| super::operation(&Request::SettleMember {
            pool: Pool::new("blue"), node: NodeId::new("n"), instance: uuid::Uuid::from_u128(instance), because: "stopped".into(),
        });
        assert_eq!(settle(1).target, OperatorTarget::Node { pool: "blue".into(), node: "n".into() });
        assert_eq!(settle(1).effect, OperatorEffect::Write);
        assert_ne!(settle(1).request, settle(2).request, "the permit covers one exact instance");
        let rotate = |replaces| super::operation(&Request::RotatePoolKek { pool: Pool::new("blue"), replaces });
        assert_eq!((rotate(0).target, rotate(0).effect), (OperatorTarget::PoolKek { pool: "blue".into() }, OperatorEffect::Write));
        assert_ne!(rotate(0).request, rotate(1).request, "the permit covers one generation");
        assert_eq!(super::operation(&Request::ReadPoolKek { pool: Pool::new("blue") }).effect, OperatorEffect::Read);
        let account = |state| super::operation(&Request::SetAccount { account: "000011112222".into(), expected_revision: 1, state });
        let (open, closed) = (account(crate::admin::CellAccountState::Open), account(crate::admin::CellAccountState::Closed));
        assert_eq!((&open.target, open.effect), (&OperatorTarget::Accounts { account: Some("000011112222".into()) }, OperatorEffect::Write));
        assert_ne!(open.request, closed.request, "the permit covers one state");
        let listed = super::operation(&Request::ListAccounts { after: None, limit: Some(1) });
        assert_eq!((listed.target, listed.effect), (OperatorTarget::Accounts { account: None }, OperatorEffect::Read));
        let builds = |revision: &str| super::operation(&Request::SetStoreAdmission {
            expected_generation: 1, revisions: crate::admin::RevisionSet::new([revision.repeat(40)]).unwrap(),
        });
        assert_eq!((builds("a").target, builds("a").effect), (OperatorTarget::StoreAdmission, OperatorEffect::Write));
        assert_ne!(builds("a").request, builds("b").request, "the permit covers the exact builds");
        assert_eq!(super::operation(&Request::ReadStoreAdmission {}).effect, OperatorEffect::Read);
        let accept = Request::AcceptQuarantine { name: "orders".into(), db: Db(uuid::Uuid::from_u128(9)), seal: vec![1] };
        assert_eq!(super::operation(&accept).target, OperatorTarget::Quarantine {
            name: "orders".into(), database: Some(*uuid::Uuid::from_u128(9).as_bytes()),
        });
    }
}
