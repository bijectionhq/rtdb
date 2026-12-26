//! Routes a root scan's remote steps using the live client's authenticated ingress session.

use std::result::Result;

use futures::stream::{self, BoxStream};
use rtdb_adapter_api::{DataClient, data::v1 as proto, data_paths};
use crate::protocol::status::unsupported_status;
use crate::data::service::{MAX_MESSAGE_BYTES, serve_forwarded_member, serve_forwarded_read};
use rtdb_adapter_api::pool_relay::FAMILY_RELAY_FEATURE;
use rtdb_wire::grpc::pool::target_family_member;
use tokio::sync::mpsc;
use tonic::{Request, Response};

use super::*;
use proto::{family_scan_command::Command, family_scan_step::Step};

pub(super) fn requires_family_hits(headers: &http::HeaderMap) -> bool {
    headers
        .get_all("x-rtdb-require")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|names| names.split(',').map(str::trim))
        .any(|feature| feature == "typed.family-subject-hits")
}

fn unavailable() -> Status {
    status_from_anomaly(rtdb_database::errors::incomplete_family_member("The family scan exchange is incomplete"), RefusalEffect::NotApplied)
}

fn relay_absent(status: &Status, probe: bool) -> bool {
    ingress_step::relay_absent(
        probe,
        status.code() == tonic::Code::PermissionDenied,
        status.code() == tonic::Code::Unimplemented,
        status.details().len(),
    )
}

fn negotiated(status: Status) -> Status {
    if relay_absent(&status, false) {
        return unsupported_status(
            FAMILY_RELAY_FEATURE,
            "The pool does not serve the family member relay",
        );
    }
    status
}

impl RoutedIngress {
    fn data_client(&self, channel: Channel) -> DataClient<Channel> {
        DataClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }

    pub(super) fn forward_family(
        self: Arc<Self>,
        request: http::Request<Body>,
        client: Arc<IngressClient>,
        hint: Arc<str>,
        remote: Option<SocketAddr>,
        home: PoolName,
        fence: Arc<StreamEgress>,
        report_deadline: bool,
    ) -> BoxFuture<'static, http::Response<Body>> {
        type Replies = BoxStream<'static, Result<proto::ReadReply, Status>>;
        Box::pin(serve_forwarded_read(request, move |request: Request<proto::ReadRequest>| -> BoxFuture<'static, Result<Response<Replies>, Status>> {
            Box::pin(async move {
                let channel = Arc::clone(&self).channel(home.clone(), Arc::clone(&hint), false).await?;
                let mut root = self.data_client(channel.channel);
                if !request
                    .get_ref()
                    .queries
                    .iter()
                    .any(|query| matches!(query.shape, Some(proto::query::Shape::FamilySubjects(_))))
                {
                    let anchor = RelayAnchor::sample(self.effects.monotonic());
                    let mut reply = root
                        .read(request)
                        .await?
                        .map(|stream| Box::pin(stream) as Replies);
                    let witness = relay_witness(reply.metadata()).ok_or_else(unavailable)?;
                    let witness = self.fence_family_answer(&channel.peer, &fence, witness, &anchor)?;
                    set_witness(reply.metadata_mut(), &witness, report_deadline)?;
                    return Ok(reply);
                }

                let (metadata, _, body) = request.into_parts();
                let (commands, opening) = mpsc::channel(1);
                commands
                    .send(proto::FamilyScanCommand {
                        command: Some(Command::Open(body.clone())),
                    })
                    .await
                    .map_err(|_| unavailable())?;
                let opening = stream::unfold(opening, |mut opening| async {
                    opening.recv().await.map(|frame| (frame, opening))
                });
                let exchange = Request::from_parts(metadata.clone(), Default::default(), opening);
                let anchor = RelayAnchor::sample(self.effects.monotonic());
                let mut steps = root
                    .family_scan(exchange)
                    .await
                    .map_err(negotiated)?
                    .into_inner();
                loop {
                    match steps
                        .message()
                        .await
                        .map_err(negotiated)?
                        .and_then(|frame| frame.step)
                    {
                        Some(Step::Member(member)) => {
                            let result = self
                                .clone().forward_family_member(
                                    &client, Arc::clone(&hint), remote, &home, &metadata, &body, member, &fence,
                                )
                                .await?;
                            commands
                                .send(proto::FamilyScanCommand {
                                    command: Some(Command::Member(result)),
                                })
                                .await
                                .map_err(|_| unavailable())?;
                        }
                        Some(Step::Finished(finished)) => {
                            let reply = finished.reply.ok_or_else(unavailable)?;
                            let mut response =
                                Response::new(Box::pin(stream::iter([Ok(reply)])) as Replies);
                            if let Some(witness) = &finished.relay_witness {
                                let witness = self.fence_family_answer(&channel.peer, &fence, from_wire_witness(witness)?, &anchor)?;
                                set_witness(response.metadata_mut(), &witness, report_deadline)?;
                            } else {
                                return Err(unavailable());
                            }
                            return Ok(response);
                        }
                        None => return Err(unavailable()),
                    }
                }
            })
        }))
    }

    pub(super) fn forward_member_exchange(
        self: Arc<Self>,
        request: http::Request<Body>,
        target: PoolName,
        hint: Arc<str>,
        fence: Arc<StreamEgress>,
        report_deadline: bool,
    ) -> BoxFuture<'static, http::Response<Body>> {
        Box::pin(async move {
            match request.uri().path() {
                data_paths::FAMILY_MEMBER_PAGE => {
                    serve_forwarded_member(
                        request,
                        move |call: Request<proto::FamilyMemberPageRequest>| -> BoxFuture<'static, Result<Response<proto::FamilyMemberPageReply>, Status>> {
                            Box::pin(async move {
                                require_client_member(
                                    call.get_ref().delegation.as_ref(),
                                    call.get_ref().routed.as_ref(),
                                )?;
                                let channel = Arc::clone(&self).channel(target, hint, false).await?;
                                let mut peer = self.data_client(channel.channel);
                                require_family_relay(&mut peer, call.metadata()).await?;
                                let anchor = RelayAnchor::sample(self.effects.monotonic());
                                let reply = peer.family_member_page(call).await.map_err(negotiated)?;
                                self.forward_member_answer(reply, &channel.peer, &fence, &anchor, report_deadline)
                            })
                        },
                    )
                    .await
                }
                data_paths::DESCENDANT_BINDING_PROBE => {
                    serve_forwarded_member(
                        request,
                        move |call: Request<proto::DescendantBindingProbeRequest>| -> BoxFuture<'static, Result<Response<proto::DescendantBindingProbeReply>, Status>> {
                            Box::pin(async move {
                                require_client_member(
                                    call.get_ref().delegation.as_ref(),
                                    call.get_ref().routed.as_ref(),
                                )?;
                                let channel = Arc::clone(&self).channel(target, hint, false).await?;
                                let mut peer = self.data_client(channel.channel);
                                require_family_relay(&mut peer, call.metadata()).await?;
                                let anchor = RelayAnchor::sample(self.effects.monotonic());
                                let reply = peer
                                    .descendant_binding_probe(call)
                                    .await
                                    .map_err(negotiated)?;
                                self.forward_member_answer(reply, &channel.peer, &fence, &anchor, report_deadline)
                            })
                        },
                    )
                    .await
                }
                _ => unsupported_status(FAMILY_RELAY_FEATURE, "Only a family member exchange is relayed here").into_http(),
            }
        })
    }

    fn forward_member_answer<T>(
        &self,
        mut reply: Response<T>,
        peer: &RelaySession,
        fence: &StreamEgress,
        anchor: &RelayAnchor,
        report_deadline: bool,
    ) -> Result<Response<T>, Status> {
        let witness = self.fence_family_answer(
            peer, fence,
            relay_witness(reply.metadata()).ok_or_else(unavailable)?,
            anchor,
        )?;
        set_witness(reply.metadata_mut(), &witness, report_deadline)?;
        Ok(reply)
    }

    async fn forward_family_member(
        self: Arc<Self>,
        client: &IngressClient,
        hint: Arc<str>,
        remote: Option<SocketAddr>,
        home: &PoolName,
        metadata: &MetadataMap,
        opening: &proto::ReadRequest,
        member: proto::FamilyScanMember,
        fence: &StreamEgress,
    ) -> Result<proto::FamilyScanResult, Status> {
        let target = PoolName::try_from(member.pool).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        let mut body = member.request.ok_or_else(unavailable)?;
        let authorized = body.routed.as_ref().map(|route| route.authorized_pool == home.as_str());
        if !ingress_step::remote_member(&target == home, body.delegation.is_some(), authorized) {
            return Err(forbidden_status(
                "Invalid remote family member step",
            ));
        }
        body.query = Some(opening.clone());
        let mut call = Request::from_parts(metadata.clone(), Default::default(), body);
        target_family_member(&mut call, &target, home);
        let (metadata, _, body) = call.into_parts();
        let mut route = http::Request::builder()
            .uri(data_paths::FAMILY_MEMBER_PAGE)
            .body(body)
            .map_err(|_| unavailable())?;
        *route.headers_mut() = metadata.into_headers();
        let now = self
            .effects
            .wall()
            .now()
            .to_system_time()
            .ok_or_else(unavailable)?;
        let target = admit_route(&mut route, client, now, remote)?;
        let (parts, body) = route.into_parts();
        let call = Request::from_parts(
            MetadataMap::from_headers(parts.headers),
            Default::default(),
            body,
        );
        let channel = Arc::clone(&self).channel(target, hint, false).await?;
        let mut peer = self.data_client(channel.channel);
        require_family_relay(&mut peer, call.metadata()).await?;
        let anchor = RelayAnchor::sample(self.effects.monotonic());
        let response = peer.family_member_page(call).await.map_err(negotiated)?;
        let witness = relay_witness(response.metadata()).ok_or_else(unavailable)?;
        let witness = self.fence_family_answer(&channel.peer, fence, witness, &anchor)?;
        Ok(proto::FamilyScanResult {
            page: Some(response.into_inner()),
            relay_witness: Some(to_wire_witness(&witness)),
        })
    }

    /// Judges the origin's `witness` from this hop's `anchor` and spends the release on the client stream; returns the
    /// origin's witness unchanged for the next hop.
    fn fence_family_answer(
        &self, peer: &RelaySession, fence: &StreamEgress, witness: RelayWitness, anchor: &RelayAnchor,
    ) -> Result<RelayWitness, Status> {
        RelayAnswer::new(peer, witness, anchor, self.effects.monotonic())
            .and_then(|answer| answer.admit(fence)).ok_or_else(unavailable)
    }
}

/// Puts the origin's witness on the forwarded response for a routed caller, and strips it otherwise.
fn set_witness(metadata: &mut MetadataMap, witness: &RelayWitness, report: bool) -> Result<(), Status> {
    metadata.remove(GATEWAY_RELAY_WITNESS_HEADER);
    if report {
        set_relay_witness(metadata, witness)?;
    }
    Ok(())
}

async fn require_family_relay(
    peer: &mut DataClient<Channel>,
    metadata: &MetadataMap,
) -> Result<(), Status> {
    let absent = || {
        unsupported_status(
            FAMILY_RELAY_FEATURE,
            "The target pool does not advertise the family member relay",
        )
    };
    let mut metadata = metadata.clone();
    metadata.remove(rtdb_auth::CAPABILITY_CHAIN_HEADER);
    metadata.remove("authorization");
    metadata.remove("x-rtdb-require");
    let probe = Request::from_parts(metadata, Default::default(), proto::Empty {});
    let capabilities = peer
        .family_relay_capabilities(probe)
        .await
        .map_err(|status| if relay_absent(&status, true) { absent() } else { status })?
        .into_inner();
    if !capabilities
        .features
        .iter()
        .any(|name| name == FAMILY_RELAY_FEATURE)
    {
        return Err(absent());
    }
    Ok(())
}

fn require_client_member(
    delegation: Option<&proto::MemberReadDelegation>,
    routed: Option<&proto::RoutedFamilyMember>,
) -> Result<(), Status> {
    if !ingress_step::client_member(delegation.is_some(), routed.is_some()) {
        return Err(forbidden_status(
            "Cell ingress requires a client-authenticated family member request",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_probe_masks_a_router_denial_or_a_detailed_unimplemented_status() {
        let detailed = Status::with_details(tonic::Code::Unimplemented, "typed", bytes::Bytes::from_static(b"detail"));
        for status in [Status::permission_denied("private"), detailed] {
            assert!(relay_absent(&status, true));
            assert!(!relay_absent(&status, false));
            assert_eq!(negotiated(status.clone()).details(), status.details());
        }
        assert!(relay_absent(&Status::unimplemented("missing"), false));
        assert!(!relay_absent(&Status::unavailable("lost"), true));
    }

    #[test]
    fn ingress_refuses_pool_delegation_on_both_member_exchanges() {
        let routed = proto::RoutedFamilyMember::default();
        let delegation = proto::MemberReadDelegation::default();
        assert!(require_client_member(None, Some(&routed)).is_ok());
        assert_eq!(
            require_client_member(Some(&delegation), Some(&routed))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert!(require_client_member(Some(&delegation), None).is_err());
        assert!(require_client_member(None, None).is_err());
    }
}
