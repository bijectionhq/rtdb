use rtdb_native_api::admin::v1 as proto;
use bytes::Bytes;
use prost::Message;
use rtdb_auth::{Principal, WorkloadOperation};
use tonic::Status;

use crate::{
    service::{Call, Service},
    v1::error,
};

pub(crate) use crate::v1::MANAGED_CREATE as CREATE;
pub(crate) const DELETE: &str = "rtdb.admin.v1.DeleteDeployment";
pub(crate) const RECLAIM_KEYS: &str = "rtdb.admin.v1.ReclaimKeys";
pub(crate) const ACTIONS: [&str; 3] = [CREATE, DELETE, RECLAIM_KEYS];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentAdminAction<'a> {
    Create {
        deployment: &'a str,
    },
    Delete {
        deployment: &'a str,
    },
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

/// CreateDeployment and DeleteDeployment once admitted: the cell's lifecycle create and drop, which the control plane
/// decides under retry keys derived from the request.
#[async_trait::async_trait]
pub trait DeploymentLifecycle: Send + Sync {
    async fn create_deployment(&self, request: proto::CreateDeploymentRequest) -> rtdb_types::Result<proto::Deployment>;

    async fn delete_deployment(&self, request: proto::DeleteDeploymentRequest) -> rtdb_types::Result<proto::ErasureProof>;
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
        if let Some(grant) = principal.workload_grant() {
            if !workload_may(name) || !call.session.caller.verified_credential || call.session.fresh_replica {
                return Err(Status::permission_denied("The session cannot create a managed deployment"));
            }
            let request: proto::CreateDeploymentRequest = decode(body)?;
            let database_id = request.database_id.as_deref()
                .ok_or_else(|| error::incorrect("An explicit deployment id is required for this grant"))
                .and_then(deployment_id)?;
            grant.admit(WorkloadOperation::CreateDeployment, &request.deployment, database_id, self.0.node.now())
                .map_err(error::anomaly)?;
            return self.create_deployment(request).await;
        }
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
            CREATE => {
                let request: proto::CreateDeploymentRequest = decode(body)?;
                authority
                    .authorize(principal, DeploymentAdminAction::Create { deployment: &request.deployment })
                    .map_err(error::anomaly)?;
                request.database_id.as_deref().map(deployment_id).transpose()?;
                self.create_deployment(request).await
            }
            DELETE => {
                let request: proto::DeleteDeploymentRequest = decode(body)?;
                authority
                    .authorize(principal, DeploymentAdminAction::Delete { deployment: &request.deployment })
                    .map_err(error::anomaly)?;
                let proof = self.deployments()?.delete_deployment(request).await.map_err(error::anomaly)?;
                Ok(proof.encode_to_vec())
            }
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
                let database = self.0.node.catalog().database(&request.deployment).map_err(error::anomaly)?;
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

    async fn create_deployment(&self, request: proto::CreateDeploymentRequest) -> Result<Vec<u8>, Status> {
        let created = self.deployments()?.create_deployment(request).await.map_err(error::anomaly)?;
        Ok(created.encode_to_vec())
    }

    /// Only a node that relays the lifecycle verbs to its cell's control plane creates or deletes deployments.
    fn deployments(&self) -> Result<&dyn DeploymentLifecycle, Status> {
        match &self.0.config.adapter_lifecycle {
            Some(route) => {
                let deployments: &dyn DeploymentLifecycle = &**route;
                Ok(deployments)
            }
            None => Err(error::unsupported("admin.deployments")),
        }
    }
}

/// A workload grant may create the deployment it names, and nothing else: a delete or a drop needs the host's
/// `DeploymentAdminAuthority`, even of a deployment the grant created.
fn workload_may(action: &str) -> bool { action == CREATE }

fn reclaimed_keys(deployment: String, reclaimed: rtdb_node::ReclaimedKeys) -> proto::ReclaimedKeys {
    proto::ReclaimedKeys {
        deployment,
        custody_groups: reclaimed.custody_groups.into_iter().map(Vec::from).collect(),
    }
}

fn decode<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid deployment administration request"))
}

fn deployment_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|database_id| !database_id.is_nil())
        .map(uuid::Uuid::into_bytes)
        .ok_or_else(|| error::incorrect("A nonzero deployment id UUID is required"))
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

    #[test]
    fn a_workload_grant_may_create_but_never_delete_a_deployment_even_one_it_created() {
        assert!(workload_may(CREATE));
        assert!(!workload_may(DELETE));
        assert!(!workload_may(RECLAIM_KEYS));
    }

    #[test]
    fn a_deployment_id_is_sixteen_nonzero_bytes() {
        assert_eq!(deployment_id(&[3; 16]).unwrap(), [3; 16]);
        assert!(deployment_id(&[0; 16]).is_err());
        assert!(deployment_id(&[3; 15]).is_err());
    }
}
