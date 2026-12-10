use rtdb_grpc::status;
use std::fmt;

use bytes::Bytes;
use prost::Message;
use tonic::Status;

use rtdb_wire::admin::v1 as proto;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentAdminAction<'a> {
    Create {
        deployment: &'a str,
    },
    Delete {
        deployment: &'a str,
    },
}

/// Deployment authorization supplied by the host that serves `rtdb.admin.v1.Admin`.
pub trait DeploymentAdminAuthority<P: ?Sized>: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        principal: &P,
        action: DeploymentAdminAction<'_>,
    ) -> rtdb_value::error::Result<()>;
}

pub fn decode_admin_body<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| status::incorrect("Invalid deployment administration request"))
}

pub fn deployment_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|database_id| !database_id.is_nil())
        .map(uuid::Uuid::into_bytes)
        .ok_or_else(|| status::incorrect("A nonzero deployment id UUID is required"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deployment_id_is_sixteen_nonzero_bytes() {
        assert_eq!(deployment_id(&[3; 16]).unwrap(), [3; 16]);
        assert!(deployment_id(&[0; 16]).is_err());
        assert!(deployment_id(&[3; 15]).is_err());
    }
}
