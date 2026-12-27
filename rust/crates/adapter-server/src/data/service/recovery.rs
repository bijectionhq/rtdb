//! Authenticated reads of recovery coverage at the database's current writer.

use crate::protocol::ingress_step::WriterRead;
use super::*;

impl DataService {
    pub(super) async fn read_recovery_certificate(
        &self, request: Request<proto::ReadRecoveryCertificateRequest>,
    ) -> Result<Response<proto::ReadRecoveryCertificateReply>, Status> {
        use proto::read_recovery_certificate_reply::Outcome;

        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        let database = crate::protocol::decode::data::database(&body.database_id)?;
        use call_step::RecoveryRequest;
        match call_step::recovery_request(
            database != DatabaseId::default(), !body.database.is_empty(), body.expected_writer_epoch, body.challenge.len(),
        ) {
            RecoveryRequest::Database => return Err(invalid_request_status("A recovery certificate read requires a nonzero database UUID")),
            RecoveryRequest::Name => return Err(invalid_request_status("A recovery certificate read requires the database name")),
            RecoveryRequest::Epoch => return Err(invalid_request_status("A recovery certificate read requires a positive writer epoch")),
            RecoveryRequest::Challenge => return Err(invalid_request_status("A recovery certificate read requires a 32-byte challenge")),
            RecoveryRequest::Accept => {}
        }

        rtdb_trust::principal::require_unrestricted_read(&request.admitted.principal().reader_scope(&body.database)).map_err(pre)?;
        self.unary_writer_read(
            WriterRead::ReadRecoveryCertificate, request,
            |body| (&body.database, Some(body.expected_writer_epoch), &body.database_id),
            "Recovery certificate read refused",
            |call, _, _| async move {
                let outcome = match call.bound_scope().await {
                    Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ReadRecoveryCertificate, reason, false)),
                    Ok(()) => {
                        rtdb_trust::principal::require_unrestricted_read(&call.reader_scope()).map_err(pre)?;
                        // The disabled E2 assembly has no certificate publication authority.
                        Outcome::RecoveryCertificateUnavailable(proto::Empty {})
                    }
                };
                // Neither outcome carries an answer.
                Ok(UnaryAnswer::refused(proto::ReadRecoveryCertificateReply { outcome: Some(outcome) }))
            },
            |mut client, request| async move { client.read_recovery_certificate(request).await },
        ).await
    }
}
