use bytes::Bytes;
use rtdb_session::auth::WorkloadOperation;
use rtdb_native_api::{
    admin::v1 as proto,
    deployment::{create_deployment, decode_admin_body, deployment_id, dispatch_admin_action, reclaimed_keys, workload_may},
    error,
};
use tonic::Status;

use crate::service::{Call, Service};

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
            let request: proto::CreateDeploymentRequest = decode_admin_body(body)?;
            let database_id = request.database_id.as_deref()
                .ok_or_else(|| error::incorrect("An explicit deployment id is required for this grant"))
                .and_then(deployment_id)?;
            grant.admit(WorkloadOperation::CreateDeployment, &request.deployment, database_id, self.0.node.now())
                .map_err(error::anomaly)?;
            return create_deployment(self.0.config.deployment_lifecycle.as_deref(), request).await;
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
        dispatch_admin_action(name, body, principal.as_ref(), authority.as_ref(), self.0.config.deployment_lifecycle.as_deref(),
            |deployment| async move {
                let database = self.0.node.catalog().database(&deployment).map_err(error::anomaly)?;
                let lifecycle = database.serving_driver().lifecycle()
                    .ok_or_else(|| error::anomaly(rtdb_types::Anomaly::unsupported(
                        "rtdb/key-reclamation", "The attachment revokes no custody keys",
                    )))?;
                let reclaimed = lifecycle.reclaim_keys(&call.cancellation).await.map_err(error::anomaly)?;
                Ok(reclaimed_keys(deployment, reclaimed.custody_groups))
            }).await
    }
}
