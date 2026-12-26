//! Bounded reads of the deciding owner's counter range.

use rtdb_adapter_api::{evidence::edep, status::field_refused, told::field::present};
use rtdb_adapter_api::typed::owner_counter::{address_from_wire, address_to_wire};
use rtdb_database::{delivery::cleared::{Cleared, NoErasable}, feeds::{ExpiredRestore, MissedRestores}};
use rtdb_database::read_tokens::MAX_OWNER_COUNTER_CURSOR_BYTES;
use rtdb_typed::changes::FeedEnd;
use rtdb_value::labels::ReaderScope;

use crate::protocol::ingress_step::WriterRead;
use super::call_step::{SweepRequest, sweep_request};
use super::*;

impl DataService {
    pub(super) async fn owner_counter_page(
        &self,
        request: Request<proto::OwnerCounterPageRequest>,
    ) -> Result<Response<proto::OwnerCounterPage>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        let due_through = match sweep_request(
            body.due_through_micros, body.writer_epoch, body.continuation.len(), MAX_OWNER_COUNTER_CURSOR_BYTES,
        ) {
            SweepRequest::InvalidWake => return Err(invalid_request_status("An owner counter sweep requires a due wake")),
            SweepRequest::InvalidScope => return Err(invalid_request_status(
                "Invalid owner counter sweep authority or continuation",
            )),
            SweepRequest::Due(at) => rtdb_value::timestamp::Timestamp(at),
        };
        let owner = present("owner_counter_page.owner", body.owner).map_err(field_refused)?;
        let _charged = charge(request.admitted.memory(), body.encoded_len(), 2)?;
        self.unary_writer_read(
            WriterRead::OwnerCounterPage, request, |body| (&body.database, Some(body.writer_epoch), &body.database_id), "Owner counter sweep refused",
            move |call, body, admitted| async move {
                let refused = |why| refusal(Verb::OwnerCounterPage, why, "Owner counter sweep refused");
                if call.principal.reader_scope(&body.database) != ReaderScope::Unrestricted {
                    return Err(forbidden_status(
                        "Owner counters require unrestricted database read authority",
                    ));
                }
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied)
                    .await?
                    .map_err(refused)?;
                let tokens = call.attachment().read_tokens();
                let cursor = if body.continuation.is_empty() {
                    None
                } else {
                    let opened = run(
                        &admitted,
                        tokens.open_owner_counter_cursor(&body.continuation),
                        RefusalEffect::NotApplied,
                    )
                    .await?
                    .map_err(pre)?;
                    Some(
                        proto::OwnerCounterCursor::decode(opened.as_slice())
                            .map_err(|_| invalid_request_status("Invalid owner counter cursor"))?,
                    )
                };
                let after = cursor
                    .as_ref()
                    .map(|cursor| {
                        cursor
                            .after
                            .as_ref()
                            .ok_or_else(|| {
                                invalid_request_status("An owner counter cursor requires an address")
                            })
                            .and_then(address_from_wire)
                    })
                    .transpose()?;
                let held = run(
                    &admitted,
                    call.attachment().owner_counter_page(
                        owner,
                        body.writer_epoch,
                        due_through,
                        after.as_ref(),
                    ),
                    RefusalEffect::NotApplied,
                )
                .await?
                .map_err(pre)?;
                let last_restore = held.last_restore.map(ExpiredRestore::from);
                let incarnation = held.incarnation.bytes();
                let sweep = Sweep {
                    writer_epoch: body.writer_epoch, owner, owner_epoch: held.tenure.epoch, due_through: due_through.0,
                };
                if cursor.is_some_and(|cursor| !sweeps_on(cursor.incarnation.as_ref() == incarnation, Sweep {
                    writer_epoch: cursor.writer_epoch, owner: cursor.owner, owner_epoch: cursor.owner_epoch, due_through: cursor.due_through_micros,
                }, sweep)) {
                    return Err(refused(crate::protocol::pages::cursor_expired(
                        body.database_id,
                        FeedEnd::Anew { at: held.cut.basis.position() },
                        None,
                        last_restore.map_or(MissedRestores::Never, MissedRestores::Last),
                    )));
                }
                let continuation = match held.page.next.as_ref() {
                    Some(after) => {
                        let cursor = proto::OwnerCounterCursor {
                            after: Some(address_to_wire(after)),
                            incarnation: incarnation.to_vec().into(),
                            writer_epoch: sweep.writer_epoch,
                            owner: sweep.owner,
                            owner_epoch: sweep.owner_epoch,
                            due_through_micros: sweep.due_through,
                        };
                        run(
                            &admitted,
                            tokens.seal_owner_counter_cursor(&cursor.encode_to_vec()),
                            RefusalEffect::NotApplied,
                        )
                        .await?
                        .map_err(pre)?
                        .into()
                    }
                    None => Default::default(),
                };
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied)
                    .await?
                    .map_err(refused)?;
                let release = read_release(&admitted, &call).await?;
                Ok(UnaryAnswer::cleared(Cleared::unerasable(proto::OwnerCounterPage {
                    through: Some(proto::Cut {
                        database_id: body.database_id,
                        position: Some(held.cut.basis.position()),
                        time_micros: Some(held.cut.system_time.0),
                    }),
                    owner_epoch: held.tenure.epoch,
                    last_restore: last_restore.map(crate::protocol::pages::restore_marker),
                    edep_evidence: edep::encode(held.erasure_dependency, edep::Opening::SingleLog, held.cut.basis.position())
                        .map_err(pre)?,
                    counters: held
                        .page
                        .counters
                        .into_iter()
                        .map(|closed| proto::owner_counter_page::Counter {
                            address: Some(address_to_wire(&closed.address)),
                            amount: closed.amount.to_be_bytes().to_vec().into(),
                            revision: closed.revision.0,
                            attempt: closed.attempt,
                        })
                        .collect(),
                    continuation,
                    deferred: held.page.next_due_micros.is_some(),
                    incarnation: incarnation.to_vec().into(),
                }, NoErasable::OwnerCounters), release))
            },
            |mut client, request| async move { client.owner_counter_page(request).await },
        ).await
    }
}

#[test]
fn the_counter_page_and_an_expired_cursor_report_the_same_optional_cap_time() {
    use crate::protocol::pages::{cursor_expired, restore_marker};
    use proto::refusal::{Reason, cursor_expired::Restores};
    use rtdb_history::lineage::RestoreMark;
    use rtdb_value::timestamp::Timestamp;

    for (position, cap, expected) in [(0, 5, None), (3, i64::MIN, None), (3, 5, Some(5))] {
        let captured = ExpiredRestore::from(RestoreMark { position, cap: Timestamp(cap), at: 7 });
        let page = restore_marker(captured);
        assert_eq!(page, proto::ChangesRestored { cap: Some(position), at: Some(7), cap_time_micros: expected });
        let refusal = cursor_expired(Default::default(), FeedEnd::Anew { at: 9 }, None, MissedRestores::Last(captured));
        let Reason::CursorExpired(expired) = refusal else { panic!("expected an expired cursor") };
        assert_eq!(expired.restores, Some(Restores::LastRestore(page)));
    }
    // A refusal claims that no restore was missed only where the history was read.
    for (missed, expected) in [(MissedRestores::Never, Some(Restores::NoRestore(proto::Empty {}))), (MissedRestores::Unread, None)] {
        let Reason::CursorExpired(expired) = cursor_expired(Default::default(), FeedEnd::Anew { at: 9 }, None, missed) else { panic!("expected an expired cursor") };
        assert_eq!(expired.restores, expected);
    }
}
