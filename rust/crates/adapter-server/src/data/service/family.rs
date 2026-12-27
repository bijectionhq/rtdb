//! `rtdb.peer.family.v1.Family`: how the nodes of one Cell read a fork family that spans pools. Only a cell ingress, or a
//! node of the same pool, calls it. The root scan hands its remote members to the ingress that proved its client's key.

use tokio::sync::mpsc;

use super::*;
use rtdb_grpc::{admission::PublicCall, origin::RequestOrigin};
use rtdb_domain::names::PoolName;
use rtdb_adapter_api::{FamilyClient, family_paths};
use super::call_step::{FamilyWitness, family_witness};
use super::family_subjects::{MAX_TIME, MemberPage, Selection, incomplete, protected};
use proto::{family_scan_command::Command, family_scan_step::Step};

pub(in crate::data) struct FamilyRelay {
    steps: mpsc::Sender<Result<proto::FamilyScanStep, Status>>,
    commands: Streaming<proto::FamilyScanCommand>,
}

impl FamilyRelay {
    pub(in crate::data) async fn read(
        &mut self,
        pool: PoolName,
        request: proto::FamilyMemberPageRequest,
    ) -> Result<proto::FamilyScanResult, Status> {
        self.steps
            .send(Ok(proto::FamilyScanStep {
                step: Some(Step::Member(proto::FamilyScanMember {
                    pool: pool.as_str().to_owned(),
                    request: Some(request),
                })),
            }))
            .await
            .map_err(|_| incomplete())?;
        match self
            .commands
            .message()
            .await?
            .and_then(|frame| frame.command)
        {
            Some(Command::Member(result)) => Ok(result),
            _ => Err(incomplete()),
        }
    }
}

/// The peer service over the state of a [`DataService`], whose listener also serves it.
#[derive(Clone)]
pub struct FamilyService(DataService);

impl NamedService for FamilyService {
    const NAME: &'static str = family_paths::SERVICE;
}

impl AdmittedRoutes for FamilyService {
    fn route(path: &str) -> Option<Route> {
        match path {
            family_paths::FAMILY_RELAY_CAPABILITIES => Some(Route::FamilyRelayCapabilities),
            family_paths::FAMILY_MEMBER_PAGE | family_paths::DESCENDANT_BINDING_PROBE => Some(Route::FamilyMember),
            family_paths::FAMILY_SCAN => Some(Route::Read),
            _ => None,
        }
    }

    fn refusal(path: &str, status: Status) -> Status { DataService::refusal(path, status) }

    fn write_state(path: &str) -> WriteState { DataService::write_state(path) }

    fn stopped(stop: Stop, write: WriteState) -> Status { DataService::stopped(stop, write) }

    /// A member page reads rows and answers, so the read time of the node ends it. A family scan has its own limit.
    fn statement_time(&self, path: &str) -> Option<Duration> {
        matches!(path, family_paths::FAMILY_MEMBER_PAGE).then_some(self.0.0.read_time)
    }
}

crate::dispatch::http_service!(FamilyService);

impl FamilyService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        if let Err(status) = rtdb_grpc::router::require_egress(request.extensions()) {
            let refused = Self::refusal(request.uri().path(), status);
            return Box::pin(async move { Ok(refused.into_http()) });
        }
        let service = self.0.clone();
        match request.uri().path() {
            family_paths::FAMILY_RELAY_CAPABILITIES => unary_route!(service, request, family_relay_capabilities, proto::Empty, proto::Capabilities,
                CheckedRequestCodec::default(), Some(crate::cell::service::MAX_PUBLIC_REQUEST_BYTES), Some(MAX_MESSAGE_BYTES)),
            family_paths::FAMILY_SCAN => streaming_route!(
                streaming, request, move |request: Request<Streaming<proto::FamilyScanCommand>>| async move { service.family_scan(request).await },
                CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            family_paths::FAMILY_MEMBER_PAGE => unary_route!(service, request, family_member_page, proto::FamilyMemberPageRequest, proto::FamilyMemberPageReply),
            family_paths::DESCENDANT_BINDING_PROBE => unary_route!(service, request, descendant_binding_probe, proto::DescendantBindingProbeRequest, proto::DescendantBindingProbeReply),
            _ => Box::pin(async move {
                Ok(crate::protocol::status::unsupported_status(family_paths::SERVICE, "Unknown rtdb.peer.family.v1.Family method").into_http())
            }),
        }
    }
}

/// Opens a family client over the peer relay to another node of this pool.
pub(in crate::data::service) async fn family_peer(peer: CellChannel) -> Result<FamilyClient<Channel>, Status> {
    let channel = rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://family-relay"), peer.into_stream()).await
        .map_err(|_| incomplete())?;
    Ok(FamilyClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
}

impl DataService {
    /// The family exchanges of this node, for the listener that serves its data.
    pub fn family(&self) -> FamilyService { FamilyService(self.clone()) }

    async fn family_relay_capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        PublicCall::of(&request)?;
        self.require_features(request.metadata())?;
        let family_subjects = self.family_member_routing().is_some();
        Ok(Response::new(advertised_capabilities(false, family_subjects)))
    }

    pub(in crate::data::service) async fn family_scan(
        &self,
        request: Request<Streaming<proto::FamilyScanCommand>>,
    ) -> Result<Response<Replies<proto::FamilyScanStep>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), true)?;
        let egress =
            rtdb_grpc::router::require_egress(request.extensions())?
                .clone();
        let (metadata, _, mut commands) = request.into_parts();
        let (steps, responses) = mpsc::channel(1);
        let service = self.clone();
        let cancellation = admitted.cancellation().clone();
        let clock = Arc::clone(&self.0.monotonic);
        let default_deadline = clock.now().saturating_add(MAX_TIME);
        let deadline = controls.deadline.map_or(default_deadline, |cutoff| cutoff.min(default_deadline));
        let driver = async move {
            let first = commands.message().await?.and_then(|frame| frame.command);
            let Some(Command::Open(body)) = first else {
                return Err(invalid_request_status(
                    "The family scan requires one opening Read",
                ));
            };
            body.check_bytes(body.encoded_len())?;
            let resumed = body.resume_bytes();
            let bytes = read_reservation(body.encoded_len(), resumed)?;
            let charged = charge(admitted.memory(), bytes, 1)?;
            let report = ReadReport::from(body.report_work);
            let relay = FamilyRelay {
                steps: steps.clone(),
                commands,
            };
            let response = service
                .family_subject_read(
                    admitted.clone(),
                    metadata,
                    body,
                    egress,
                    &report,
                    Some(relay),
                    Some(deadline),
                )
                .await
                .map_err(|error| read_status(error, &report))?;
            let witness = relay_witness(response.metadata()).as_ref().map(to_wire_witness);
            let mut replies = response.into_inner();
            let reply = replies
                .next()
                .await
                .ok_or_else(incomplete)?
                .map_err(|error| read_status(error, &report))?;
            Ok::<_, Status>((proto::FamilyScanStep {
                step: Some(Step::Finished(proto::FamilyScanFinished {
                    reply: Some(reply),
                    relay_witness: witness,
                })),
            }, charged))
        };
        // Poll the scan and its outbound instructions together. Dropping this stream cancels both.
        let replies = futures::stream::select(
            futures::stream::unfold(responses, |mut responses| async {
                responses.recv().await.map(|response| (response, responses))
            }),
            Box::pin(async_stream::try_stream! {
                let _controls = controls;
                let (finished, _charged) = tokio::select! {
                    biased;
                    result = cancellation.run_until_cancelled(driver) => result.unwrap_or_else(|| Err(incomplete())),
                    _ = clock.sleep_until(deadline) => Err(incomplete()),
                }?;
                yield finished;
            }),
        );
        Ok(Response::new(Box::pin(replies)))
    }

    pub(super) fn family_subjects(&self) -> Option<&FamilySubjects> {
        call_step::family_service(self.0.family_subjects.as_ref().map(|family| (family, family.routing().is_some())))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn family_subject_read(
        &self,
        admitted: Admitted,
        metadata: MetadataMap,
        body: proto::ReadRequest,
        egress: Arc<StreamEgress>,
        report: &ReadReport,
        relay: Option<FamilyRelay>,
        deadline: Option<Tick>,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let page = FamilySubjects::read(self.family_subjects(), &admitted, metadata, body, report, relay, deadline).await?;
        let wire_witness = match family_witness(admitted.routed_delivery(), page.cutoff.as_ref(), page.delivery.as_ref()) {
            FamilyWitness::Member(cutoff, delivery) => Some(delivery.relay_witness(cutoff)?),
            FamilyWitness::Root(cutoff) => {
                let root = self.0.catalog.serving_database(page.reply.database_id.as_ref().try_into().map_err(|_| incomplete())?)
                    .ok_or_else(relay_read_deadline)?;
                Some(origin_witness(root.placed(), cutoff).await?)
            }
            FamilyWitness::Omit => None,
        };
        let service = self.clone();
        let mut response = Response::new(Box::pin(async_stream::try_stream! {
            service.check_account(&admitted, RefusalEffect::NotApplied).await?;
            if let Some(delivery) = page.delivery {
                delivery.handoff(&egress, page.cutoff)?;
            }
            yield page.reply;
        }) as Replies<proto::ReadReply>);
        if let Some(witness) = wire_witness {
            set_relay_witness(response.metadata_mut(), &witness)?;
        }
        Ok(response)
    }

    pub(super) async fn family_member_page(
        &self,
        request: Request<proto::FamilyMemberPageRequest>,
    ) -> Result<Response<proto::FamilyMemberPageReply>, Status> {
        let family = self.family_subjects().ok_or_else(incomplete)?;
        let egress =
            rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let query = request.get_ref().query.as_ref().ok_or_else(protected)?;
        query.check_bytes(query.encoded_len())?;
        let (selection, _) = Selection::open(query)?;
        let body_bytes = request.get_ref().encoded_len();
        let resumed = query.resume_bytes();
        let charged_bytes = read_reservation(body_bytes, resumed)?;
        let page = if request.get_ref().routed.is_some() {
            let UnaryRequest { admitted, metadata, body, .. } =
                self.unary_request(request, UnaryBudget::Uncharged)?;
            let _charged = charge(admitted.memory(), charged_bytes, 1)?;
            let page = run(&admitted, family.read_family_member(
                body, &selection, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
            ), relay_effect(Verb::FamilyMemberPage)).await??;
            self.check_account(&admitted, relay_effect(Verb::FamilyMemberPage)).await?;
            page
        } else {
            let peer = PublicCall::of(&request)?;
            let _charged = charge(peer.memory(), charged_bytes, 1)?;
            let origin = RequestOrigin { relayed: true, ..Default::default() };
            peer.cancellation().run_until_cancelled(family.read_family_member(
                request.into_inner(), &selection, origin, None, peer.cancellation(),
            )).await.ok_or_else(incomplete)??
        };
        handoff_member(page, &egress)
    }

    /// Only a node of this pool asks, under the delegation that the pool signed.
    pub(in crate::data::service) async fn descendant_binding_probe(
        &self, request: Request<proto::DescendantBindingProbeRequest>,
    ) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let peer = PublicCall::of(&request)?;
        let _charged = charge(peer.memory(), request.get_ref().encoded_len(), 32)?;
        let origin = RequestOrigin { relayed: true, ..Default::default() };
        let page = peer.cancellation().run_until_cancelled(async {
            let family = self.family_subjects().ok_or_else(incomplete)?;
            family.read_descendant_probe(request.into_inner(), origin, peer.cancellation()).await
        }).await.ok_or_else(incomplete)??;
        handoff_member(page, &egress)
    }
}

/// Both member RPCs spend the release under the exact cutoff used for the outgoing witness.
fn handoff_member<R>(page: MemberPage<R>, egress: &StreamEgress) -> Result<Response<R>, Status> {
    let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
    let witness = page.delivery.relay_witness(&cutoff)?;
    let mut response = Response::new(page.reply);
    set_relay_witness(response.metadata_mut(), &witness)?;
    page.delivery.handoff(egress, Some(cutoff))?;
    Ok(response)
}
