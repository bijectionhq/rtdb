//! Bounded reads of the deciding owner's counter range.

use rtdb_adapter_api::evidence::edep;
use rtdb_adapter_api::typed::owner_counter::{address_from_wire, address_to_wire};
use rtdb_database::read_tokens::MAX_OWNER_COUNTER_CURSOR_BYTES;
use rtdb_value::labels::ReaderScope;

use super::*;

impl DataService {
    pub(super) async fn owner_counter_page(
        &self,
        request: Request<proto::OwnerCounterPageRequest>,
    ) -> Result<Response<proto::OwnerCounterPage>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        let due_through = body
            .due_through_micros
            .filter(|at| *at >= 0)
            .map(rtdb_value::timestamp::Timestamp)
            .ok_or_else(|| invalid_request_status("An owner counter sweep requires a due wake"))?;
        if body.writer_epoch == 0 || body.continuation.len() > MAX_OWNER_COUNTER_CURSOR_BYTES {
            return Err(invalid_request_status(
                "Invalid owner counter sweep authority or continuation",
            ));
        }
        let _charged = charge(request.admitted.memory(), body.encoded_len(), 2)?;
        self.unary_writer_read(
            Verb::OwnerCounterPage, request, |body| (&body.database, Some(body.writer_epoch), &body.database_id), "Owner counter sweep refused",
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
                        body.owner,
                        body.writer_epoch,
                        due_through,
                        after.as_ref(),
                    ),
                    RefusalEffect::NotApplied,
                )
                .await?
                .map_err(pre)?;
                let incarnation = held.incarnation.bytes();
                if cursor.is_some_and(|cursor| {
                    cursor.incarnation.as_ref() != incarnation
                        || cursor.writer_epoch != body.writer_epoch
                        || cursor.owner != body.owner
                        || cursor.owner_epoch != held.tenure.epoch
                        || cursor.due_through_micros != due_through.0
                }) {
                    return Err(refused(crate::protocol::pages::cursor_expired(
                        proto::Cut {
                            database_id: body.database_id,
                            position: held.cut.basis.position(),
                            time_micros: None,
                        },
                        held.last_restore
                            .map(|restore| rtdb_database::feeds::ExpiredRestore {
                                cap: restore.position,
                                at: restore.at,
                                cap_time: (restore.position != 0).then_some(restore.cap),
                            }),
                    )));
                }
                let continuation = match held.page.next.as_ref() {
                    Some(after) => {
                        let cursor = proto::OwnerCounterCursor {
                            after: Some(address_to_wire(after)),
                            incarnation: incarnation.to_vec().into(),
                            writer_epoch: body.writer_epoch,
                            owner: body.owner,
                            owner_epoch: held.tenure.epoch,
                            due_through_micros: due_through.0,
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
                Ok(proto::OwnerCounterPage {
                    through: Some(proto::Cut {
                        database_id: body.database_id,
                        position: held.cut.basis.position(),
                        time_micros: Some(held.cut.system_time.0),
                    }),
                    owner_epoch: held.tenure.epoch,
                    last_restore: held.last_restore.map(|restore| proto::ChangesRestored {
                        cap: Some(restore.position),
                        at: Some(restore.at),
                        cap_time_micros: (restore.position != 0).then_some(restore.cap.0),
                    }),
                    edep_evidence: edep::encode(held.erasure_dependency, edep::Opening::SingleLog)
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
                })
            },
            |mut client, request| async move { client.owner_counter_page(request).await },
        ).await
    }
}
