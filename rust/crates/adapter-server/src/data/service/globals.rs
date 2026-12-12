//! The retained global register projection through the database's serving writer.

use super::*;

impl DataService {
    pub(super) async fn read_global_generations(
        &self, request: Request<proto::ReadGlobalGenerationsRequest>,
    ) -> Result<Response<proto::ReadGlobalGenerationsReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(admitted.memory(), bytes, 2)?;
        let database = crate::data::decode::database(&body.database_id)?;
        if !(1..=rtdb_typed::model::MAX_QUERIES).contains(&body.records.len()) {
            return Err(invalid_request_status("ReadGlobalGenerations names one to 64 records"));
        }
        let records = body.records.iter().map(rtdb_adapter_api::typed::global_ref_from_wire).collect::<Result<Vec<_>, _>>()?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.read_global_generations(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Global generation read refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let reply = run(&admitted, call.global_generations(&records, body.at), RefusalEffect::NotApplied).await?
            .map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(reply))
    }
}
