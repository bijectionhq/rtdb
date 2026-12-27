//! Data directory admission and wire replies.

use bytes::Bytes;

use super::*;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_adapter_api::carried::{self, RestoredForm};
use crate::protocol::{PendingRowDuesResponse, Outcome, decode::data::{
    TotalsBatch, DecodedTotalsRequest, DecodedFloorRequest, DecodedPendingRowDues, DecodedWakeupDebt,
}};
use crate::verbs::directory;

impl DataService {
    pub(super) async fn pending_row_dues(&self, request: Request<proto::PendingRowDuesRequest>) -> Result<Response<proto::PendingRowDuesReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        read_right(&request.admitted)?;
        let epoch = request.body.writer_epoch;
        self.unary_directory(Verb::PendingRowDues, request, epoch, |heads, body, _| async move {
            let decoded = DecodedPendingRowDues::try_from(body)?;
            let database_id = Bytes::copy_from_slice(&decoded.database.0);
            let answer = UnaryAnswer::from_read(heads.pending_row_dues(decoded).await, |result| pending_row_dues_reply(database_id, result));
            released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
        }).await
    }

    pub(super) async fn wakeup_debt(&self, request: Request<proto::WakeupDebtRequest>) -> Result<Response<proto::WakeupDebtReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        read_right(&request.admitted)?;
        let bytes = request.body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(request.admitted.memory(), bytes, 2)?;
        self.unary_directory(Verb::WakeupDebt, request, None, |heads, body, _| async move {
            use proto::wakeup_debt_reply::Outcome;

            let decoded = DecodedWakeupDebt::try_from(body)?;
            let answer = UnaryAnswer::from_read(heads.wakeup_debt(decoded).await, |result| {
                let outcome = match result {
                    Ok(observation) => Outcome::Observation(observation),
                    Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::WakeupDebt, reason, true)),
                };
                proto::WakeupDebtReply { outcome: Some(outcome) }
            });
            released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
        }).await
    }

    pub(super) async fn table_storage_totals(&self, request: Request<proto::TableStorageTotalsRequest>) -> Result<Response<proto::TableStorageTotalsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::TableStorageTotals, request, |heads, body| async move {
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
        self.released_directory(Verb::RestorableFloors, request, |heads, body| async move {
            use proto::restorable_floors_reply::Outcome;
            let database_id = body.database_id.clone();
            let reply = |outcome| proto::RestorableFloorsReply { database_id: database_id.clone(), outcome: Some(outcome) };
            let refused = |reason| UnaryAnswer::refused(reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::RestorableFloors, reason, true))));
            if let Err(reason) = heads.footprint_right() { return Ok(refused(reason)); }
            let DecodedFloorRequest(database) = DecodedFloorRequest::try_from(body)?;
            Ok(match heads.restorable_floors(database).await {
                Ok((floors, release)) => {
                    directory::restorable_floors_reply(&database_id, &floors)?;
                    UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Floors(floors)), NoErasable::HistoryFloors), release)
                }
                Err(reason) => refused(reason),
            })
        }).await
    }
}

/// A pending row-dues answer as its reply: a page, the marker of the restore a continuation predated, or a refusal.
fn pending_row_dues_reply(database_id: Bytes, answer: Outcome<PendingRowDuesResponse>) -> proto::PendingRowDuesReply {
    use proto::pending_row_dues_reply::Outcome;
    let outcome = match answer {
        Ok(PendingRowDuesResponse::Page(page)) => Outcome::Page(page),
        Ok(PendingRowDuesResponse::Restored(Some((cap, at, cap_time_micros)))) => {
            Outcome::Restored(carried::restored_message(RestoredForm { cap: cap.0, at: at.0, cap_time: cap_time_micros }))
        }
        Ok(PendingRowDuesResponse::Restored(None)) => Outcome::Restored(proto::ChangesRestored { cap: None, at: None, cap_time_micros: None }),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PendingRowDues, reason, true)),
    };
    proto::PendingRowDuesReply { database_id, outcome: Some(outcome) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_row_dues_reports_restore_discontinuity_and_last_restore_marker() {
        let request = proto::PendingRowDuesRequest {
            database_id: to_wire(DatabaseId([17; 16])),
            range: None,
            continuation: Some(Bytes::from_static(b"opaque")),
            limit: 4,
            ..Default::default()
        };
        assert!(DecodedPendingRowDues::try_from(request.clone()).is_ok());
        let restored = Ok(PendingRowDuesResponse::Restored(Some((
            rtdb_value::coord::Version(3), rtdb_value::coord::Version(7), Some(10_000),
        ))));
        let reply = pending_row_dues_reply(request.database_id.clone(), restored);
        assert_eq!(reply.database_id, request.database_id);
        assert_eq!(reply.outcome, Some(proto::pending_row_dues_reply::Outcome::Restored(proto::ChangesRestored {
            cap: Some(3),
            at: Some(7),
            cap_time_micros: Some(10_000),
        })));

        let redacted = pending_row_dues_reply(request.database_id.clone(), Ok(PendingRowDuesResponse::Restored(None)));
        assert_eq!(redacted.outcome, Some(proto::pending_row_dues_reply::Outcome::Restored(proto::ChangesRestored {
            cap: None, at: None, cap_time_micros: None,
        })), "a restricted reader learns only of the discontinuity");

        let marker = proto::ChangesRestored { cap: Some(3), at: Some(7), cap_time_micros: Some(10_000) };
        let page = proto::PendingRowDuesPage {
            through: Some(proto::Cut { database_id: request.database_id.clone(), position: Some(7), time_micros: Some(10_000) }),
            sealed: None,
            terminal: false,
            dues: Vec::new(),
            remainder: Some(proto::pending_row_dues_page::Remainder::Complete(proto::Empty {})),
            last_restore: Some(marker.clone()), watermark: None, inherited_restore: None,
            frame: None, inherited: None,
        };
        let reply = pending_row_dues_reply(request.database_id, Ok(PendingRowDuesResponse::Page(page)));
        let Some(proto::pending_row_dues_reply::Outcome::Page(returned)) = reply.outcome else {
            panic!("expected pending row dues page");
        };
        assert_eq!(returned.last_restore, Some(marker));
    }
}
