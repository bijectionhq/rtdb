//! An operator follows one index's admitted coverage on the serving writer.

use crate::protocol::ingress_step::WriterRead;
use super::*;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_index::lifecycle::StageLease;
use rtdb_typed::model::declared_identifier;

impl DataService {
    #[allow(clippy::expect_used, reason = "The top of this function refuses a request without a scope.")]
    pub(super) async fn watch_index_coverage(
        &self,
        request: Request<proto::WatchIndexCoverageRequest>,
    ) -> Result<Response<proto::WatchIndexCoverageReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        let scope = body
            .scope
            .as_ref()
            .ok_or_else(|| invalid_request_status("Missing index coverage scope"))?;
        crate::protocol::decode::data::database(&scope.database_id)?;
        let table = rtdb_adapter_api::typed::table(scope.table.as_ref())?;
        if !valid_selector(scope, body.after.as_ref()) {
            return Err(invalid_request_status(
                "Invalid index coverage scope or cursor",
            ));
        }
        self.unary_writer_read(
            WriterRead::WatchIndexCoverage, request, |body| (&body.database, body.writer_epoch, &body.scope.as_ref().expect("the index scope was checked at admission").database_id), "Index coverage watch refused",
            move |call, body, admitted| async move {
                let refused = |why| refusal(Verb::WatchIndexCoverage, why, "Index coverage watch refused");
                let scope = body.scope.as_ref().expect("the index scope was checked at admission");
                let wait =
                    std::time::Duration::from_millis(u64::from(body.wait_millis)).min(crate::protocol::fields::MAX_READ_WAIT);
                let reply = call.watch_index_coverage(table, scope, body.after.as_ref(), wait).await.map_err(refused)?;
                let release = read_release(&admitted, &call).await?;
                Ok(UnaryAnswer::cleared(Cleared::unerasable(reply, NoErasable::IndexCoverage), release))
            },
            |mut client, request| async move { client.watch_index_coverage(request).await },
        ).await
    }
}

fn valid_selector(
    scope: &proto::IndexCoverageScope,
    after: Option<&proto::IndexCoverageCursor>,
) -> bool {
    call_step::coverage_selector(
        declared_identifier(&scope.index), scope.identity.len(), scope.lease_owner.len(), StageLease::MAX_OWNER_BYTES,
    ) && after.is_none_or(|after| call_step::coverage_resume(after.scope.as_ref() == Some(scope), after.revision.len()))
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
        assert!(!valid_selector(&empty, Some(&proto::IndexCoverageCursor { scope: None, ..cursor.clone() })));
        let mut malformed_identity = empty.clone();
        malformed_identity.identity = vec![2; 33].into();
        assert!(!valid_selector(&malformed_identity, None));
        let malformed = proto::IndexCoverageCursor {
            revision: vec![4; 31].into(),
            ..cursor
        };
        assert!(!valid_selector(&empty, Some(&malformed)));
    }
}
