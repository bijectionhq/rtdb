//! An operator follows one index's admitted coverage on the serving writer.

use super::*;
use rtdb_index::lifecycle::StageLease;
use rtdb_typed::model::declared_identifier;

impl DataService {
    pub(super) async fn watch_index_coverage(
        &self,
        request: Request<proto::WatchIndexCoverageRequest>,
    ) -> Result<Response<proto::WatchIndexCoverageReply>, Status> {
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
        let database = rtdb_adapter_protocol::decode::data::database(&scope.database_id)?;
        let table = rtdb_adapter_api::typed::table(scope.table.as_ref())?;
        if !valid_selector(scope, body.after.as_ref()) {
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
                let mut client = relay_to_peer(peer).await?;
                return relayed_read_reply(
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
        rtdb_adapter_protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let wait =
            std::time::Duration::from_millis(u64::from(body.wait_millis)).min(rtdb_adapter_protocol::fields::MAX_READ_WAIT);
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

fn valid_selector(
    scope: &proto::IndexCoverageScope,
    after: Option<&proto::IndexCoverageCursor>,
) -> bool {
    declared_identifier(&scope.index)
        && scope.identity.len() == 32
        && scope.lease_owner.len() <= StageLease::MAX_OWNER_BYTES
        && after.is_none_or(|after| after.scope.as_ref() == Some(scope) && after.revision.len() == 32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(owner_bytes: usize) -> proto::IndexCoverageScope {
        proto::IndexCoverageScope {
            database_id: vec![1; 16].into(),
            table: Some(proto::Table {
                schema: "app".into(),
                name: "items".into(),
            }),
            index: "by_id".into(),
            identity: vec![2; 32].into(),
            lease_owner: vec![3; owner_bytes].into(),
        }
    }

    #[test]
    fn watch_selector_accepts_the_preparation_label_range_on_the_wire() {
        for (size, accepted) in [(0, true), (1, true), (64, true), (65, false)] {
            let request = proto::WatchIndexCoverageRequest {
                scope: Some(scope(size)),
                ..Default::default()
            };
            let decoded =
                proto::WatchIndexCoverageRequest::decode(request.encode_to_vec().as_slice())
                    .unwrap();
            let selected = decoded.scope.as_ref().unwrap();
            assert_eq!(selected.lease_owner.len(), size);
            assert_eq!(valid_selector(selected, decoded.after.as_ref()), accepted);
        }
    }

    #[test]
    fn watch_selector_keeps_the_empty_label_in_the_cursor_scope() {
        let empty = scope(0);
        let cursor = proto::IndexCoverageCursor {
            scope: Some(empty.clone()),
            revision: vec![4; 32].into(),
        };

        assert!(valid_selector(&empty, Some(&cursor)));
        assert!(!valid_selector(&scope(1), Some(&cursor)));
        let malformed = proto::IndexCoverageCursor {
            revision: vec![4; 31].into(),
            ..cursor
        };
        assert!(!valid_selector(&empty, Some(&malformed)));
    }
}
