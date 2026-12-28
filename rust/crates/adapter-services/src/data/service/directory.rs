//! Data directory admission and wire replies.

use super::*;
use crate::protocol::decode::data::{TotalsBatch, DecodedTotalsRequest};
use crate::verbs::directory;

impl RtdbService {

    pub(super) async fn table_storage_totals(&self, request: Request<proto::TableStorageTotalsRequest>) -> Result<Response<proto::TableStorageTotalsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::Query, request, |heads, body| async move {
            use proto::table_storage_totals_reply::Outcome;
            let batch = TotalsBatch::try_from(&body)?;
            let answer = match heads.footprint_right() {
                Ok(()) => {
                    let DecodedTotalsRequest(queries) = DecodedTotalsRequest::try_from(batch)?;
                    heads.table_storage_totals(queries).await
                }
                Err(reason) => UnaryAnswer::refused(batch.refused(&reason)),
            };
            directory::table_totals_batch_reply(&body, answer.reply())?;
            Ok(answer.map(|databases| proto::TableStorageTotalsReply {
                outcome: Some(Outcome::Read(proto::TableStorageTotalsList { databases })),
            }))
        }).await
    }
}
