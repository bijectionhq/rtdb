//! The private exchange between the root scan and the ingress that proved its client's key.

use tokio::sync::mpsc;

use super::*;
use rtdb_grpc::{admission::PublicCall, origin::RequestOrigin};
use rtdb_domain::names::PoolName;
use super::family_subjects::{MAX_TIME, Selection, incomplete, protected};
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

impl DataService {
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
            let charged = charge(
                admitted.memory(),
                32 * (body.encoded_len() - resumed) + 4 * resumed,
                1,
            )?;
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
        self.0.family_subjects.as_ref().filter(|family| family.routing().is_some())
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
        let wire_witness = match page.cutoff.as_ref().filter(|_| admitted.routed_delivery()) {
            Some(cutoff) => Some(match &page.delivery {
                Some(delivery) => delivery.relay_witness(cutoff)?,
                None => {
                    let root = self.0.catalog.serving_database(page.reply.database_id.as_ref().try_into().map_err(|_| incomplete())?)
                        .ok_or_else(relay_read_deadline)?;
                    origin_witness(root.placed(), cutoff).await?
                }
            }),
            None => None,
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
        let charged_bytes = 32 * (body_bytes - resumed) + 4 * resumed;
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
        let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
        let witness = page.delivery.relay_witness(&cutoff)?;
        let mut response = Response::new(page.reply);
        set_relay_witness(response.metadata_mut(), &witness)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }

    pub(in crate::data::service) async fn descendant_binding_probe(
        &self, request: Request<proto::DescendantBindingProbeRequest>,
    ) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let body_bytes = request.get_ref().encoded_len();
        let page = if request.get_ref().routed.is_some() {
            let UnaryRequest { admitted, metadata, body, _charge, controls, .. } =
                self.unary_request(request, UnaryBudget::Message(32))?;
            let page = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, async {
                let family = self.family_subjects().ok_or_else(incomplete)?;
                family.read_descendant_probe(
                    body, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
                ).await
            }, relay_effect(Verb::DescendantBindingProbe)).await??;
            self.check_account(&admitted, relay_effect(Verb::DescendantBindingProbe)).await?;
            page
        } else {
            let peer = PublicCall::of(&request)?;
            let _charged = charge(peer.memory(), body_bytes, 32)?;
            let origin = RequestOrigin { relayed: true, ..Default::default() };
            peer.cancellation().run_until_cancelled(
                async {
                    let family = self.family_subjects().ok_or_else(incomplete)?;
                    family.read_descendant_probe(request.into_inner(), origin, None, peer.cancellation()).await
                },
            ).await.ok_or_else(incomplete)??
        };
        let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
        let witness = page.delivery.relay_witness(&cutoff)?;
        let mut response = Response::new(page.reply);
        set_relay_witness(response.metadata_mut(), &witness)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }
}
