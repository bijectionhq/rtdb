//! An operator follows one index's admitted coverage on the serving writer.

use super::*;

impl DataService {
    pub(super) async fn watch_index_coverage(
        &self,
        request: Request<proto::WatchIndexCoverageRequest>,
    ) -> Result<Response<proto::WatchIndexCoverageReply>, Status> {
        use rtdb_index::lifecycle::StageLease;
        use rtdb_typed::model::declared_identifier;

        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let size = body.encoded_len();
        require_read_request_budget(size)?;
        let _charged = charge(admitted.memory(), size, 2)?;
        let scope = body
            .scope
            .as_ref()
            .ok_or_else(|| invalid_request_status("Missing index coverage scope"))?;
        let database = crate::protocol::decode::data::database(&scope.database_id)?;
        let table = rtdb_adapter_api::typed::table(scope.table.as_ref())?;
        if !declared_identifier(&scope.index)
            || scope.identity.len() != 32
            || !(1..=StageLease::MAX_OWNER_BYTES).contains(&scope.lease_owner.len())
            || body.after.as_ref().is_some_and(|after| {
                after.scope.as_ref() != Some(scope) || after.revision.len() != 32
            })
        {
            return Err(invalid_request_status(
                "Invalid index coverage scope or cursor",
            ));
        }
        let (call, _held) = match self
            .at_writer(&admitted, &body.database, body.writer_epoch)
            .await?
        {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(
                    run(
                        &admitted,
                        client.watch_index_coverage(relayed(&metadata, body)),
                        RefusalEffect::NotApplied,
                    )
                    .await,
                );
            }
        };
        let refused = |reason| {
            status_from_refusal(
                proto::Refusal::new(reason, RefusalEffect::NotApplied),
                "Index coverage watch refused",
            )
        };
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let wait =
            std::time::Duration::from_millis(u64::from(body.wait_millis)).min(crate::protocol::fields::MAX_READ_WAIT);
        let reply = run(
            &admitted,
            call.watch_index_coverage(table, scope, body.after.as_ref(), wait),
            RefusalEffect::NotApplied,
        )
        .await?
        .map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(reply))
    }
}
