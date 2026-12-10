//! Decode and dispatch the three principal-scoped publication operations.

use bytes::Bytes;
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
use rtdb_typed::submit::{AdapterWriter, HistoryWindow, Mutation, SubmitSeal};
use rtdb_value::{cell::CellRange, error::Anomaly, hash::Digest, timestamp::Timestamp};
use tonic::Status;

use super::{WriteCall, refusal_of, submit_grant};
use crate::protocol::{
    DataSubmitError, RefusalEffect, SubmitResult, Verb, WriterBinding,
    database::admit, lower_data_submit,
    proto::{self, refusal::Reason, submit_reply},
    status::{RefusalVerbExt as _, effect_for, reason_for_anomaly, status_after_handoff, status_from_anomaly, status_from_refusal, unsupported_status},
    verbs::{data, fields},
};

pub(in crate::data) fn target(target: &Option<proto::PublicationTarget>) -> Result<&proto::PublicationTarget, Status> {
    let target = target.as_ref().ok_or_else(|| invalid_request_status("A publication must name its target"))?;
    fields::require(!target.database.is_empty(), "A publication must name its database")?;
    fields::database(&target.database_id)?;
    fields::retry_key(&target.publication_key)?;
    Ok(target)
}

fn digest(bytes: &[u8]) -> Result<Digest, Status> {
    bytes.try_into().map_err(|_| invalid_request_status("A publication digest must contain 32 bytes"))
}

fn cell(cell: Option<proto::PublicationCell>) -> Result<PartCell, Status> {
    use proto::publication_cell::Location;

    match cell.and_then(|cell| cell.location) {
        Some(Location::Home(_)) => Ok(PartCell::HOME),
        Some(Location::Span(span)) => PartCell::range(CellRange { start: span.start, end: span.end })
            .map_err(|_| invalid_request_status("A publication cell span must be nonempty")),
        None => Err(invalid_request_status("A stage must name its placement cell or span")),
    }
}

fn refusal(verb: Verb, reason: Reason, after_handoff: bool) -> Status {
    status_from_refusal(proto::Refusal::for_verb(verb, reason, after_handoff), "Publication refused")
}

fn writer_refusal(verb: Verb, error: Anomaly) -> Status {
    let effect = effect_for(verb, &reason_for_anomaly(&error), true);
    status_from_anomaly(error, effect)
}

fn stage_body(
    writer: &WriterBinding, target: &proto::PublicationTarget, part: proto::PublicationPart, wire_bytes: usize,
) -> Result<Part, Status> {
    let lowered = lower_data_submit(writer, &proto::SubmitRequest {
        database: target.database.clone(),
        database_id: target.database_id.clone(),
        writer_epoch: target.writer_epoch,
        retry_key: target.publication_key.clone(),
        guards: part.guards,
        mutations: part.mutations,
        alternative: part.alternative,
        rows: part.rows,
        ..Default::default()
    }, wire_bytes).map_err(|error| match error {
        DataSubmitError::EnvelopeExceeded => refusal(Verb::Stage, Reason::AppendEnvelopeExceeded(proto::Empty {}), false),
        DataSubmitError::Malformed(status) => status,
        DataSubmitError::RequiresOrderedControl => unsupported_status("ordered-control", "Stage accepts transaction parts"),
    })?;
    let ops = lowered.ops.iter().chain(lowered.alternative.iter().flat_map(|arm| &arm.on_false));
    if ops.into_iter().any(|op| matches!(op, Mutation::Erase(_))) {
        return Err(unsupported_status("publication-erase", "A staged part cannot carry erasure"));
    }
    let part = Part::new(lowered.guards, lowered.ops, lowered.alternative)
        .map_err(|_| invalid_request_status("Stage accepts transaction parts"))?;
    if !part.new_units().is_empty() {
        return Err(unsupported_status("publication-unit-custody", "Protected staging requires staged-key erasure custody"));
    }
    Ok(part)
}

impl WriteCall {
    async fn publication_binding(
        &self, verb: Verb, target: &proto::PublicationTarget,
    ) -> Result<(WriterBinding, PublicationId), Status> {
        let pre = |reason| refusal(verb, reason, false);
        admit(self.database_id(), &target.database_id).map_err(pre)?;
        let binding = self.bind_writer(None).await.map_err(pre)?;
        if target.writer_epoch.is_some_and(|epoch| epoch != binding.epoch.0) {
            return Err(pre(Reason::Fenced(proto::refusal::Fenced { epoch: Some(binding.epoch.0) })));
        }
        let id = PublicationId {
            database: binding.db_log, principal: self.receipt_principal(), key: target.publication_key.to_vec(),
        };
        Ok((binding, id))
    }

    pub(in crate::data) async fn stage_part(&self, request: proto::StageRequest, wire_bytes: usize) -> Result<proto::StageReply, Status> {
        let target = target(&request.target)?;
        let key = PartKey { cell: cell(request.cell)?, name: request.part_name.to_vec() };
        fields::require(!key.name.is_empty() && key.name.len() <= rtdb_typed::model::MAX_KEY_BYTES, "The part name is outside its bounds")?;
        let expected = request.expected_part.as_deref().map(digest).transpose()?;
        let body = request.part.ok_or_else(|| invalid_request_status("A stage must contain its part"))?;
        let (writer, id) = self.publication_binding(Verb::Stage, target).await?;
        let part = stage_body(&writer, target, body, wire_bytes)?;
        self.admit_every_place(part.guards().filter_map(|guard| guard.predicate()).any(|predicate| predicate.every_place()))
            .map_err(|reason| refusal(Verb::Stage, reason, false))?;
        let staged = self.attachment().adapter_stage_publication(
            AdapterWriter { db_log: writer.db_log, epoch: writer.epoch.0 }, submit_grant(&self.principal),
            id, key, expected, part, &self.cancellation,
        )
            .await.map_err(|error| writer_refusal(Verb::Stage, error))?;
        Ok(proto::StageReply { part_digest: Bytes::copy_from_slice(&staged.part), manifest: Bytes::copy_from_slice(&staged.manifest) })
    }

    pub(in crate::data) async fn publish_parts(&self, request: proto::PublishRequest) -> Result<proto::SubmitReply, Status> {
        let target = target(&request.target)?;
        fields::require(target.writer_epoch.is_some(), "Publish requires the current writer epoch")?;
        let manifest = digest(&request.manifest)?;
        let within = request.within.as_ref().map(|window| {
            HistoryWindow::from_bounds(window.not_before_micros.map(Timestamp), window.before_micros.map(Timestamp))
                .map_err(invalid_request_status)
        }).transpose()?.flatten();
        let kind = proto::SealKind::try_from(request.seal_evidence)
            .map_err(|_| invalid_request_status("Unknown publication seal kind"))?;
        let seal = match kind {
            proto::SealKind::Covering => SubmitSeal::ReceiptOnly,
            proto::SealKind::Exact => SubmitSeal::Exact,
        };
        let (writer, id) = self.publication_binding(Verb::Publish, target).await?;
        let visibility = self.principal.reader_scope(self.database.name()).for_decision();
        let (receipt, exact) = self.attachment().adapter_publish(
            AdapterWriter { db_log: writer.db_log, epoch: writer.epoch.0 }, submit_grant(&self.principal),
            id, manifest, within, visibility, seal, &self.cancellation,
        )
            .await.map_err(|error| writer_refusal(Verb::Publish, error))?;
        let result = self.submit_receipt(writer.database, &receipt, exact, kind).await
            .map_err(|reason| refusal(Verb::Publish, reason, true))?;
        publish_reply(target.database_id.clone(), result, kind)
            .map_err(|error| status_after_handoff(Verb::Publish, error))
    }

    pub(in crate::data) async fn abandon_parts(&self, request: proto::AbandonRequest) -> Result<proto::AbandonReply, Status> {
        let target = target(&request.target)?;
        let manifest = digest(&request.manifest)?;
        let (writer, id) = self.publication_binding(Verb::Abandon, target).await?;
        let released_bytes = self.attachment().adapter_abandon(
            AdapterWriter { db_log: writer.db_log, epoch: writer.epoch.0 }, submit_grant(&self.principal),
            id, manifest, &self.cancellation,
        )
            .await.map_err(|error| writer_refusal(Verb::Abandon, error))?;
        Ok(proto::AbandonReply { released_bytes })
    }
}

fn publish_reply(database_id: Bytes, result: SubmitResult, kind: proto::SealKind) -> Result<proto::SubmitReply, Status> {
    let mut refusal_site = None;
    let outcome = match result {
        SubmitResult::Applied(applied) => {
            data::applied(&applied, &database_id)?;
            fields::seal_kind(applied.sealed.as_ref(), kind)?;
            submit_reply::Outcome::Applied(applied)
        }
        SubmitResult::Validated(validated) => {
            fields::outcome_cut(validated.cut.as_ref(), &database_id)?;
            submit_reply::Outcome::Validated(validated)
        }
        SubmitResult::Refused { recorded_at, reason, site } => {
            refusal_site = site.map(|site| site as i32);
            let refusal = match recorded_at {
                Some(cut) => {
                    data::recorded_refusal(&cut, &database_id)?;
                    proto::Refusal::recorded(cut, reason)
                }
                None => proto::Refusal::for_verb(Verb::Publish, reason, true),
            };
            submit_reply::Outcome::Refusal(refusal)
        }
    };
    Ok(proto::SubmitReply { database_id, outcome: Some(outcome), refusal_site })
}
