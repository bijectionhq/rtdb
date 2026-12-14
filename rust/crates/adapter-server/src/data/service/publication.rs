//! Publication-part admission and publication delivery at the data service.

use super::*;
use crate::data::adapter::publish_route_failure;
use rtdb_adapter_protocol::{Verb, decode_client_admission_tag};

impl DataService {
    async fn publication<R: Message, T, L, P>(
        &self, verb: Verb, request: Request<R>, target: fn(&R) -> &Option<proto::PublicationTarget>,
        local: impl FnOnce(WriteCall, PublicationTarget, R, usize) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<T, Status>> + Send,
        P: Future<Output = Result<Response<T>, Status>> + Send,
    {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let wire_bytes = body.encoded_len();
        let _charged = charge(admitted.memory(), wire_bytes, 32)?;
        let target = publication_target(target(&body))?;
        let effect = RefusalEffect::MayHaveApplied;
        let publishing = verb == Verb::Publish;
        let epoch = if publishing { None } else { target.writer_epoch };
        let route_failure = |error| if publishing { publish_route_failure(error) } else { error };
        match self.writer(&admitted, &target.name, epoch, Right::Write, WriterPurpose::Serving).await.map_err(route_failure)? {
            Placed::Here(mut call, _held) => {
                let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                call.descendant_reader = self.family_subjects().and_then(|family| family.descendant_reader(&admitted, &metadata, digest));
                let database = Arc::clone(call.database());
                let reply = run(&admitted, local(call, target, body, wire_bytes), effect).await??;
                self.check(&admitted, &database, effect)?;
                Ok(Response::new(reply))
            }
            Placed::Peer(stream) => {
                let client = relay_to_peer(stream).await.map_err(|error| if publishing { unsettled_write_status(error) } else { error })?;
                relayed_reply(run(&admitted, peer(client, relayed(&metadata, body)), effect).await)
            }
        }
    }

    pub(super) async fn admit_publication_part(&self, request: Request<proto::AdmitPublicationPartRequest>) -> Result<Response<proto::AdmitPublicationPartReply>, Status> {
        self.publication(Verb::AdmitPublicationPart, request, |body| &body.target,
            |call, target, body, bytes| async move { call.stage_part(target, body, bytes).await },
            |mut client, request| async move { client.admit_publication_part(request).await },
        ).await
    }

    pub(super) async fn publish(&self, request: Request<proto::PublishRequest>) -> Result<Response<proto::SubmitReply>, Status> {
        let tag = decode_client_admission_tag(request.get_ref().client_admission_tag.as_ref())?;
        self.publication(Verb::Publish, request, |body| &body.target,
            move |call, target, body, _| async move { call.publish_parts(target, body, tag).await },
            |mut client, request| async move { client.publish(request).await },
        ).await
    }

    pub(super) async fn publish_pages(&self, request: Request<proto::PublishRequest>) -> Result<Response<Replies<proto::PublicationReplyPage>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let tag = decode_client_admission_tag(body.client_admission_tag.as_ref())?;
        let charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let target = publication_target(&body.target)?;
        let effect = RefusalEffect::MayHaveApplied;
        let pages: Replies<proto::PublicationReplyPage> =
            match self.writer(&admitted, &target.name, None, Right::Write, WriterPurpose::Serving).await.map_err(publish_route_failure)? {
                Placed::Here(mut call, held) => {
                    let digest = rtdb_adapter_api::evidence::member_read::message_digest(&body);
                    call.descendant_reader = self.family_subjects().and_then(|family| family.descendant_reader(&admitted, &metadata, digest));
                    let database = Arc::clone(call.database());
                    let pages = run(&admitted, call.publish_reply_pages(target, body, tag, admitted.memory()), effect).await??;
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
                    let mut client = relay_to_peer(stream).await.map_err(unsettled_write_status)?;
                    let response = relayed_reply(run(&admitted, client.publish_pages(relayed(&metadata, body)), effect).await)?;
                    let mut pages = response.into_inner();
                    Box::pin(async_stream::try_stream! {
                        let _charged = charged;
                        while let Some(page) = run(&admitted, pages.message(), effect).await?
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
        self.publication(Verb::Abandon, request, |body| &body.target,
            |call, target, body, _| async move { call.abandon_parts(target, body).await },
            |mut client, request| async move { client.abandon(request).await },
        ).await
    }
}
