//! Data directory admission and wire replies.

use bytes::Bytes;

use super::*;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_adapter_api::carried::{self, RestoredForm};
use crate::protocol::{Outcome, decode::data::{
    TotalsBatch, DecodedTotalsRequest, DecodedFloorRequest, 
}};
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

    pub(super) async fn restorable_floors(&self, request: Request<proto::RestorableFloorsRequest>) -> Result<Response<proto::RestorableFloorsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::Query, request, |heads, body| async move {
            use proto::restorable_floors_reply::Outcome;
            let database_id = body.database_id.clone();
            let reply = |outcome| proto::RestorableFloorsReply { database_id: database_id.clone(), outcome: Some(outcome) };
            let refused = |reason| UnaryAnswer::refused(reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::Query, reason, true))));
            if let Err(reason) = heads.footprint_right() { return Ok(refused(reason)); }
            let DecodedFloorRequest(database) = DecodedFloorRequest::try_from(body)?;
            Ok(match heads.restorable_floors(database).await {
                Ok(floors) => {
                    directory::restorable_floors_reply(&database_id, &floors)?;
                    UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Floors(floors)), NoErasable::HistoryFloors))
                }
                Err(reason) => refused(reason),
            })
        }).await
    }
}


#[cfg(test)]
mod tests {
    use super::*;

}
