//! The typed operation of each Admin request, which [`rtdb_trust::operator::authorize`] joins with the
//! actor its channel proved.

use rtdb_trust::operator::{OperatorEffect, OperatorOperation, OperatorTarget};
use sha2::{Digest, Sha256};

use crate::admin::Request;

/// The exact typed target, effect and canonical request digest of one Admin request.
pub(crate) fn operation(request: &Request) -> OperatorOperation {
    let effect = if request.mutates() { OperatorEffect::Write } else { OperatorEffect::Read };
    let database = |name: &str| OperatorTarget::Database { name: name.to_owned() };
    let target = match request {
        Request::RotateFounderTrust { .. } => OperatorTarget::FounderTrust,
        Request::ReadStaleWorkBound { founder } | Request::RaiseStaleWorkBound { founder, .. } =>
            OperatorTarget::Founder { founder: *founder.0.as_bytes() },
        Request::Create { name, pool, .. } => OperatorTarget::Create { pool: pool.as_str().to_owned(), name: name.clone() },
        Request::Fork { parent, child, .. } => OperatorTarget::Fork { parent: parent.clone(), child: child.clone() },
        Request::Drop { name } | Request::Restore { name, .. } | Request::DeclareLoss { name, .. }
        | Request::SetHistoryWindow { name, .. } | Request::EditCensusRegister { name, .. }
        | Request::RestorePoints { name } | Request::Resolve { name }
        | Request::CreateOnlineIndex { name, .. } | Request::OnlineIndexStatus { name, .. }
        | Request::ResumeOnlineIndex { name, .. } | Request::AbortOnlineIndex { name, .. } => database(name),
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

fn digest(request: &Request) -> [u8; 32] {
    let canonical = serde_json::to_vec(request).expect("an admin request always encodes");
    Sha256::new_with_prefix(b"rtdb.authz/operator-request/v1\0").chain_update(canonical).finalize().into()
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
        let create_idx = Request::CreateOnlineIndex {
            name: "orders".into(),
            index_id: "idx_sku".into(),
            table: "orders".into(),
            max_rows_per_chunk: None,
            max_bytes_per_chunk: None,
            min_inter_chunk_delay_millis: None,
            checkpoint_every_chunks: None,
        };
        assert_eq!(super::operation(&create_idx).target, OperatorTarget::Database { name: "orders".into() });
        assert_eq!(super::operation(&create_idx).effect, OperatorEffect::Write);
        let status_idx = Request::OnlineIndexStatus { name: "orders".into(), index_id: "idx_sku".into() };
        assert_eq!(super::operation(&status_idx).target, OperatorTarget::Database { name: "orders".into() });
        assert_eq!(super::operation(&status_idx).effect, OperatorEffect::Read);
        let resume_idx = Request::ResumeOnlineIndex {
            name: "orders".into(),
            index_id: "idx_sku".into(),
            max_rows_per_chunk: None,
            max_bytes_per_chunk: None,
            min_inter_chunk_delay_millis: None,
            checkpoint_every_chunks: None,
        };
        assert_eq!(super::operation(&resume_idx).effect, OperatorEffect::Write);
        let abort_idx = Request::AbortOnlineIndex {
            name: "orders".into(),
            index_id: "idx_sku".into(),
            reason: "stop".into(),
        };
        assert_eq!(super::operation(&abort_idx).effect, OperatorEffect::Write);
    }
}
