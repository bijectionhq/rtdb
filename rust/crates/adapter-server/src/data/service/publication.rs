//! Publication-part admission and publication delivery at the data service.

use super::*;
use crate::data::{publication_step::{Step, asks_at}, writer_step::verb_of};
use crate::protocol::{decode_client_admission_tag, decode_generation_lease};
use rtdb_typed::generation_floor::GenerationLease;
use rtdb_value::admission::ClientAdmissionTag;

/// A Publish or PublishPages admitted for routing, with the options its transport decodes.
struct PublishCall {
    request: UnaryRequest<proto::PublishRequest>,
    tag: Option<ClientAdmissionTag>,
    lease: Option<GenerationLease>,
}

impl DataService {
    async fn publication<R: Message, T, L, P>(
        &self, step: Step, request: UnaryRequest<R>, target: fn(&R) -> &Option<proto::PublicationTarget>,
        local: impl FnOnce(WriteCall, PublicationTarget, R, usize) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, WriteStatus>
    where
        L: Future<Output = Result<T, WriteStatus>> + Send,
        P: Future<Output = Result<Response<T>, Status>> + Send,
    {
        let wire_bytes = request.body.encoded_len();
        let deadline = request.controls.deadline;
        let verb = match step {
            Step::Stage => WriterVerb::AdmitPublicationPart,
            Step::Publish => WriterVerb::Publish,
            Step::Abandon => WriterVerb::Abandon,
        };
        let target = publication_target(target(&request.body)).map_err(|error| WriteStatus::before(verb_of(verb), error))?;
        let route = WriterRoute {
            verb,
            name: target.name.clone(),
            epoch: asks_at(step, target.writer_epoch),
        };
        self.unary_write(
            request, route,
            move |mut call, body, admitted, metadata| async move {
                let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                call.descendant_reader = self.family_subjects()
                    .and_then(|family| family.descendant_reader(&admitted, &metadata, deadline, digest));
                local(call, target, body, wire_bytes).await
            },
            peer,
        ).await
    }

    pub(super) async fn admit_publication_part(&self, request: Request<proto::AdmitPublicationPartRequest>) -> Result<Response<proto::AdmitPublicationPartReply>, WriteStatus> {
        let request = self.unary_request(request, UnaryBudget::Message(32))
            .map_err(|status| WriteStatus::before(Verb::AdmitPublicationPart, status))?;
        let memory = Arc::clone(request.admitted.memory());
        self.publication(Step::Stage, request, |body| &body.target,
            move |call, target, body, bytes| async move { call.stage_part(target, body, bytes, &memory).await },
            |mut client, request| async move { client.admit_publication_part(request).await },
        ).await
    }

    /// Admission precedes the writer's receipt comparison, so its refusals leave the publication's key unsettled.
    fn admit_publish(&self, verb: Verb, request: Request<proto::PublishRequest>) -> Result<PublishCall, WriteStatus> {
        let admit = || -> Result<PublishCall, Status> {
            let request = self.unary_request(request, UnaryBudget::Message(32))?;
            let tag = decode_client_admission_tag(request.body.client_admission_tag.as_ref())?;
            let lease = decode_generation_lease(&request.body.generation_lease)?;
            Ok(PublishCall { request, tag, lease })
        };
        admit().map_err(|error| WriteStatus::before(verb, error))
    }

    pub(super) async fn publish(&self, request: Request<proto::PublishRequest>) -> Result<Response<proto::SubmitReply>, WriteStatus> {
        let PublishCall { request, tag, lease } = self.admit_publish(Verb::Publish, request)?;
        let memory = Arc::clone(request.admitted.memory());
        self.publication(Step::Publish, request, |body| &body.target,
            move |call, target, body, _| async move { call.publish_parts(target, body, tag, lease, &memory).await },
            |mut client, request| async move { client.publish(request).await },
        ).await
    }

    pub(super) async fn publish_pages(&self, request: Request<proto::PublishRequest>) -> Result<Response<Replies<proto::PublicationReplyPage>>, WriteStatus> {
        let PublishCall { request, tag, lease } = self.admit_publish(Verb::PublishPages, request)?;
        let UnaryRequest { admitted, metadata, body, _charge: charged, controls, .. } = request;
        let before = |error| WriteStatus::before(Verb::PublishPages, error);
        let after = |error| WriteStatus::of_handler(Verb::PublishPages, error);
        let target = publication_target(&body.target).map_err(before)?;
        let effect = relay_effect(Verb::PublishPages);
        let deadline = controls.deadline;
        let epoch = asks_at(Step::Publish, target.writer_epoch);
        let pages: Replies<proto::PublicationReplyPage> =
            match self.writer(&admitted, &target.name, epoch, WriterVerb::PublishPages).await.map_err(before)? {
                Placed::Here(mut call, held) => {
                    let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                    call.descendant_reader = self.family_subjects()
                        .and_then(|family| family.descendant_reader(&admitted, &metadata, deadline, digest));
                    let database = Arc::clone(call.database());
                    let pages = run_until(&admitted, self.0.monotonic.as_ref(), deadline, call.publish_reply_pages(target, body, tag, lease, admitted.memory()), effect).await.map_err(after)??;
                    let service = self.clone();
                    Box::pin(async_stream::try_stream! {
                        let (_held, _charged) = (held, charged);
                        for page in pages {
                            service.check(&admitted, &database, effect)?;
                            service.check_account(&admitted, effect).await?;
                            yield page;
                        }
                    })
                }
                Placed::Peer(stream) => {
                    let response = relay_unary(Verb::PublishPages, &admitted, self.0.monotonic.as_ref(), deadline, stream, &metadata, body,
                        |mut client, request| async move { client.publish_pages(request).await },
                    ).await.map_err(after)?;
                    let mut pages = response.into_inner();
                    let monotonic = Arc::clone(&self.0.monotonic);
                    Box::pin(async_stream::try_stream! {
                        let _charged = charged;
                        while let Some(page) = run_until(&admitted, monotonic.as_ref(), deadline, pages.message(), effect).await?
                            .map_err(|error| status_from_external(error, effect))?
                        {
                            yield page;
                        }
                    })
                }
            };
        Ok(Response::new(pages))
    }

    pub(super) async fn abandon(&self, request: Request<proto::AbandonRequest>) -> Result<Response<proto::AbandonReply>, WriteStatus> {
        let request = self.unary_request(request, UnaryBudget::Message(32))
            .map_err(|status| WriteStatus::before(Verb::Abandon, status))?;
        self.publication(Step::Abandon, request, |body| &body.target,
            |call, target, body, _| async move { call.abandon_parts(target, body).await },
            |mut client, request| async move { client.abandon(request).await },
        ).await
    }
}
