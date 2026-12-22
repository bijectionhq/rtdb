//! Publication-part admission and publication delivery at the data service.

use super::*;
use crate::data::adapter::publish_route_failure;
use crate::protocol::{decode_client_admission_tag, decode_generation_lease};

impl DataService {
    async fn publication<R: Message, T, L, P>(
        &self, verb: Verb, request: UnaryRequest<R>, target: fn(&R) -> &Option<proto::PublicationTarget>,
        local: impl FnOnce(WriteCall, PublicationTarget, R, usize) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<T, Status>> + Send,
        P: Future<Output = Result<Response<T>, Status>> + Send,
    {
        let wire_bytes = request.body.encoded_len();
        let target = publication_target(target(&request.body))?;
        let route = WriterRoute {
            name: target.name.clone(),
            epoch: if verb == Verb::Publish { None } else { target.writer_epoch },
            access: WriterAccess::Scoped(Right::Write),
            purpose: WriterPurpose::Serving,
        };
        self.unary_writer_write(
            verb, request, route,
            move |mut call, body, admitted, metadata| async move {
                let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                call.descendant_reader = self.family_subjects()
                    .and_then(|family| family.descendant_reader(&admitted, &metadata, digest));
                local(call, target, body, wire_bytes).await
            },
            peer,
        ).await
    }

    pub(super) async fn admit_publication_part(&self, request: Request<proto::AdmitPublicationPartRequest>) -> Result<Response<proto::AdmitPublicationPartReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        self.publication(Verb::AdmitPublicationPart, request, |body| &body.target,
            |call, target, body, bytes| async move { call.stage_part(target, body, bytes).await },
            |mut client, request| async move { client.admit_publication_part(request).await },
        ).await
    }

    pub(super) async fn publish(&self, request: Request<proto::PublishRequest>) -> Result<Response<proto::SubmitReply>, Status> {
        self.require_keyed_write_features(request.metadata())?;
        let tag = decode_client_admission_tag(request.get_ref().client_admission_tag.as_ref())?;
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        let lease = decode_generation_lease(&request.body.generation_lease)?;
        self.publication(Verb::Publish, request, |body| &body.target,
            move |call, target, body, _| async move { call.publish_parts(target, body, tag, lease).await },
            |mut client, request| async move { client.publish(request).await },
        ).await
    }

    pub(super) async fn publish_pages(&self, request: Request<proto::PublishRequest>) -> Result<Response<Replies<proto::PublicationReplyPage>>, Status> {
        self.require_keyed_write_features(request.metadata())?;
        let UnaryRequest { admitted, metadata, body, controls, .. } =
            self.unary_request(request, UnaryBudget::Uncharged)?;
        let tag = decode_client_admission_tag(body.client_admission_tag.as_ref())?;
        let charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let lease = decode_generation_lease(&body.generation_lease)?;
        let target = publication_target(&body.target)?;
        let effect = relay_effect(Verb::PublishPages);
        let deadline = controls.deadline;
        let pages: Replies<proto::PublicationReplyPage> =
            match self.writer(&admitted, &target.name, None, Right::Write, WriterPurpose::Serving).await.map_err(publish_route_failure)? {
                Placed::Here(mut call, held) => {
                    let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                    call.descendant_reader = self.family_subjects()
                        .and_then(|family| family.descendant_reader(&admitted, &metadata, digest));
                    let database = Arc::clone(call.database());
                    let pages = run_until(&admitted, self.0.monotonic.as_ref(), deadline, call.publish_reply_pages(target, body, tag, lease, admitted.memory()), effect).await??;
                    let service = self.clone();
                    Box::pin(async_stream::try_stream! {
                        let (_held, _charged) = (held, charged);
                        for page in pages {
                            service.check(&admitted, &database, effect)?;
                            yield page;
                        }
                    })
                }
                Placed::Peer(stream) => {
                    let response = relay_unary(Verb::PublishPages, &admitted, self.0.monotonic.as_ref(), deadline, stream, &metadata, body,
                        |mut client, request| async move { client.publish_pages(request).await },
                    ).await?;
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

    pub(super) async fn abandon(&self, request: Request<proto::AbandonRequest>) -> Result<Response<proto::AbandonReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        self.publication(Verb::Abandon, request, |body| &body.target,
            |call, target, body, _| async move { call.abandon_parts(target, body).await },
            |mut client, request| async move { client.abandon(request).await },
        ).await
    }
}
