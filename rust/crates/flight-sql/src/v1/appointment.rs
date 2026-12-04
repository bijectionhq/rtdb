use std::sync::Arc;

use prost::Message;
use rtdb_session::node_runtime::Database;
use rtdb_session::AppointmentAccess;
use rtdb_types::transaction_api::workload::denied as workload_denied;
use rtdb_types::Timestamp;
use tonic::Status;

use super::{Call, Service, funding_owner, proto};
use rtdb_native_api::{error, transact};


pub(super) fn is_managed(call: &Call) -> bool {
    call.session.caller.principal.workload_grant().is_some_and(rtdb_session::auth::VerifiedWorkloadGrant::is_funded_appointment)
}

pub(super) fn denied() -> Status { error::anomaly(workload_denied()) }

pub(super) fn owner(call: &Call) -> Option<[u8; 32]> {
    let principal = &call.session.caller.principal;
    if principal.label_scope().is_some() || principal.workload_grant().is_some() { return None; }
    funding_owner(call)
}

impl Service {
    fn managed_appointment_attachment(&self, call: &Call) -> Result<(Arc<Database>, AppointmentAccess), Status> {
        let caller = &call.session.caller;
        if !caller.verified_credential || caller.principal.label_scope().is_some()
            || self.follower_only()
            || call.session.fresh_replica
        {
            return Err(denied());
        }
        let grant = caller.principal.workload_grant().ok_or_else(denied)?;
        let database = self.0.node.catalog().database(&call.database).map_err(error::anomaly)?;
        let driver = database.serving_driver();
        let appointment = grant.funded_appointment(&call.database, driver.database_id(), self.0.node.now()).map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        Ok((database, appointment))
    }

    fn check_managed_appointment_attachment(
        &self, call: &Call, database: &Arc<Database>, expires_at: Timestamp,
    ) -> Result<(), Status> {
        self.check_attachment(call, database)?;
        if self.0.node.now() >= expires_at { return Err(denied()); }
        Ok(())
    }

    pub(super) async fn managed_appointment_capabilities(&self, call: &Call) -> Result<Vec<u8>, Status> {
        let (database, appointment) = self.managed_appointment_attachment(call)?;
        let workload = database.serving_driver().workload().ok_or_else(denied)?;
        workload.appointment_ready(&appointment).await.map_err(error::anomaly)?;
        self.check_managed_appointment_attachment(call, &database, appointment.expires_at())?;
        Ok(proto::CapabilitiesResponse {
            api: super::API.into(),
            features: vec!["tx-status".into()],
            limits: Some(proto::Limits {
                max_page_rows: 0, max_change_groups: 0, max_wait_millis: 0, min_key_bytes: 32, max_key_bytes: 32,
            }),
            server_time_micros: 0,
        }.encode_to_vec())
    }

    pub(super) async fn managed_appointment_status(&self, call: &Call, key: &[u8]) -> Result<Vec<u8>, Status> {
        let (database, appointment) = self.managed_appointment_attachment(call)?;
        let workload = database.serving_driver().workload().ok_or_else(denied)?;
        let receipt = workload.appointment_status(&appointment, key, &call.cancellation).await.map_err(error::anomaly)?;
        self.check_managed_appointment_attachment(call, &database, appointment.expires_at())?;
        Ok(transact::transaction_status(receipt, false)?.encode_to_vec())
    }
}
