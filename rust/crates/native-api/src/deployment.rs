use crate::admin::v1 as proto;

/// CreateDeployment and DeleteDeployment once admitted: the cell's lifecycle create and drop, which the control plane
/// decides under retry keys derived from the request.
#[async_trait::async_trait]
pub trait DeploymentLifecycle: Send + Sync {
    async fn create_deployment(&self, request: proto::CreateDeploymentRequest) -> rtdb_types::Result<proto::Deployment>;

    async fn delete_deployment(&self, request: proto::DeleteDeploymentRequest) -> rtdb_types::Result<proto::ErasureProof>;
}
