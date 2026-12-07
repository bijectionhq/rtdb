use std::fmt;

use bytes::Bytes;
use prost::Message;
use tonic::Status;

use crate::{action::MANAGED_CREATE, error};
use crate::admin::v1 as proto;

/// CreateDeployment and DeleteDeployment once admitted: the cell's lifecycle create and drop, which the control plane
/// decides under retry keys derived from the request.
#[async_trait::async_trait]
pub trait DeploymentLifecycle: Send + Sync {
    async fn create_deployment(&self, request: proto::CreateDeploymentRequest) -> rtdb_value::error::Result<proto::Deployment>;

    async fn delete_deployment(&self, request: proto::DeleteDeploymentRequest) -> rtdb_value::error::Result<proto::ErasureProof>;
}

impl fmt::Debug for dyn DeploymentLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeploymentLifecycle")
    }
}

pub const DELETE: &str = "rtdb.admin.v1.DeleteDeployment";
pub const ACTIONS: [&str; 2] = [MANAGED_CREATE, DELETE];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentAdminAction<'a> {
    Create {
        deployment: &'a str,
    },
    Delete {
        deployment: &'a str,
    },
}

/// Deployment authorization supplied by the host that binds the Flight listener.
pub trait DeploymentAdminAuthority<P: ?Sized>: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        principal: &P,
        action: DeploymentAdminAction<'_>,
    ) -> rtdb_value::error::Result<()>;
}

/// Apply one admitted administration action through its host capabilities.
pub async fn dispatch_admin_action<P: ?Sized>(
    name: &str,
    body: Bytes,
    principal: &P,
    authority: &dyn DeploymentAdminAuthority<P>,
    deployments: Option<&dyn DeploymentLifecycle>,
) -> Result<Vec<u8>, Status> {
    match name {
        MANAGED_CREATE => {
            let request: proto::CreateDeploymentRequest = decode_admin_body(body)?;
            authority
                .authorize(principal, DeploymentAdminAction::Create { deployment: &request.deployment })
                .map_err(error::anomaly)?;
            request.database_id.as_deref().map(deployment_id).transpose()?;
            create_deployment(deployments, request).await
        }
        DELETE => {
            let request: proto::DeleteDeploymentRequest = decode_admin_body(body)?;
            authority
                .authorize(principal, DeploymentAdminAction::Delete { deployment: &request.deployment })
                .map_err(error::anomaly)?;
            let proof = deployment_route(deployments)?.delete_deployment(request).await.map_err(error::anomaly)?;
            Ok(proof.encode_to_vec())
        }
        _ => Err(error::unsupported("admin")),
    }
}

pub async fn create_deployment(
    deployments: Option<&dyn DeploymentLifecycle>, request: proto::CreateDeploymentRequest,
) -> Result<Vec<u8>, Status> {
    let created = deployment_route(deployments)?.create_deployment(request).await.map_err(error::anomaly)?;
    Ok(created.encode_to_vec())
}

fn deployment_route(deployments: Option<&dyn DeploymentLifecycle>) -> Result<&dyn DeploymentLifecycle, Status> {
    deployments.ok_or_else(|| error::unsupported("admin.deployments"))
}

/// A workload grant may create the deployment it names, and nothing else: a delete or a drop needs the host's
/// `DeploymentAdminAuthority`, even of a deployment the grant created.
pub fn workload_may(action: &str) -> bool { action == MANAGED_CREATE }

pub fn decode_admin_body<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid deployment administration request"))
}

pub fn deployment_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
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
    fn a_workload_grant_may_create_but_never_delete_a_deployment_even_one_it_created() {
        assert!(workload_may(MANAGED_CREATE));
        assert!(!workload_may(DELETE));
    }

    #[test]
    fn a_deployment_id_is_sixteen_nonzero_bytes() {
        assert_eq!(deployment_id(&[3; 16]).unwrap(), [3; 16]);
        assert!(deployment_id(&[0; 16]).is_err());
        assert!(deployment_id(&[3; 15]).is_err());
    }
}
