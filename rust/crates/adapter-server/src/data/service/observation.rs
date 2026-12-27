//! Observes the transitions of one captured writer head for private custody.

use crate::protocol::ingress_step::WriterRead;
use super::*;

impl DataService {
    pub(super) async fn observe_transitions(
        &self, request: Request<proto::ObserveTransitionsRequest>,
    ) -> Result<Response<proto::ObserveTransitionsReply>, Status> {
        use rtdb_typed::replication::observation::MAX_WIRE_BYTES;
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        if body.nonce.len() != 32 || body.selection.len() > MAX_WIRE_BYTES || body.writer_epoch.is_none() {
            return Err(invalid_request_status("Invalid transition observation envelope"));
        }
        self.unary_writer_read(
            WriterRead::ObserveTransitions, request, |body| (&body.database, body.writer_epoch, &body.database_id),
            "Transition observation refused",
            |call, body, admitted| async move {
                let _charge = charge(admitted.memory(), MAX_WIRE_BYTES, 4)?;
                let refused = |why| refusal(Verb::ObserveTransitions, why, "Transition observation refused");
                let (reply, release) = call.observe_transitions(body).await.map_err(refused)?;
                Ok(UnaryAnswer::cleared(reply, release))
            },
            |mut client, request| async move { client.observe_transitions(request).await },
        ).await
    }
}
