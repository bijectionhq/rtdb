use bytes::Bytes;
use prost::Message;
use rtdb_auth::Principal;
use tonic::Status;

use crate::{
    rtdb::admin::v1 as proto,
    service::{Call, Service},
    v1::error,
};

pub(crate) const RECLAIM_KEYS: &str = "rtdb.admin.v1.ReclaimKeys";
pub(crate) const ACTIONS: [&str; 1] = [RECLAIM_KEYS];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentAdminAction<'a> {
    ReclaimKeys {
        deployment: &'a str,
    },
}

/// Deployment authorization supplied by the host that binds the Flight listener.
pub trait DeploymentAdminAuthority: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        principal: &Principal,
        action: DeploymentAdminAction<'_>,
    ) -> rtdb_types::Result<()>;
}

impl Service {
    pub(crate) fn has_admin_route(&self, call: &Call) -> bool {
        let principal = &call.session.caller.principal;
        self.0.config.deployment_admin.is_some()
            && call.session.caller.verified_credential
            && principal.user_id().is_some()
            && principal.label_scope().is_none()
            && principal.workload_grant().is_none()
            && !call.session.fresh_replica
    }

    pub(crate) async fn admin_action(
        &self,
        call: &Call,
        name: &str,
        body: Bytes,
    ) -> Result<Vec<u8>, Status> {
        let principal = &call.session.caller.principal;
        let catalog = self.0.node.catalog();
        let authority = self
            .0
            .config
            .deployment_admin
            .as_ref()
            .ok_or_else(|| error::unsupported("admin"))?;
        if !self.has_admin_route(call) {
            return Err(Status::permission_denied(
                "The session cannot administer deployments",
            ));
        }
        match name {
            RECLAIM_KEYS => {
                let request: proto::ReclaimKeysRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::ReclaimKeys {
                            deployment: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let database = catalog.database(&request.deployment).map_err(error::anomaly)?;
                let lifecycle = database.serving_driver().lifecycle()
                    .ok_or_else(|| error::anomaly(rtdb_types::Anomaly::unsupported(
                        "rtdb/key-reclamation", "The attachment revokes no custody keys",
                    )))?;
                let reclaimed = lifecycle.reclaim_keys(&call.cancellation).await.map_err(error::anomaly)?;
                Ok(reclaimed_keys(request.deployment, reclaimed).encode_to_vec())
            }
            _ => Err(error::unsupported("admin")),
        }
    }
}

fn reclaimed_keys(deployment: String, reclaimed: rtdb_node::ReclaimedKeys) -> proto::ReclaimedKeys {
    proto::ReclaimedKeys {
        deployment,
        custody_groups: reclaimed.custody_groups.into_iter().map(Vec::from).collect(),
    }
}

fn decode<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid deployment administration request"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reclaim_keys_reply_lists_each_revoked_custody_group_as_16_bytes() {
        let reclaimed = rtdb_node::ReclaimedKeys { custody_groups: vec![[7; 16], [8; 16]] };
        let reply = proto::ReclaimedKeys::decode(reclaimed_keys("xtdb".into(), reclaimed).encode_to_vec().as_slice()).unwrap();
        assert_eq!(reply, proto::ReclaimedKeys { deployment: "xtdb".into(), custody_groups: vec![vec![7; 16], vec![8; 16]] });
    }
}
