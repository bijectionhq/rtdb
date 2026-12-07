use bytes::Bytes;
use rtdb_native_api::{
    deployment::dispatch_admin_action,
    error,
};
use tonic::Status;

use crate::service::{Call, Service};

impl Service {
    pub(crate) fn has_admin_route(&self, call: &Call) -> bool {
        let principal = &call.session.caller.principal;
        self.0.config.deployment_admin.is_some()
            && principal.configured_account().is_some()
            && !call.session.fresh_replica
    }

    pub(crate) async fn admin_action(
        &self,
        call: &Call,
        name: &str,
        body: Bytes,
    ) -> Result<Vec<u8>, Status> {
        let principal = &call.session.caller.principal;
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
        dispatch_admin_action(
            name,
            body,
            principal.as_ref(),
            authority.as_ref(),
            self.0.config.deployment_lifecycle.as_deref(),
        )
        .await
    }
}
