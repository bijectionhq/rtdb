//! The private exchange between the root scan and the ingress that proved its client's key.

use tokio::sync::mpsc;

use super::*;
use rtdb_grpc::{admission::PublicCall, origin::RequestOrigin};
use rtdb_value::names::PoolName;
use super::family_subjects::{Selection, incomplete, protected, set_cutoff, timeout};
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
        let egress =
            rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?
                .clone();
        let (metadata, _, mut commands) = request.into_parts();
        let (steps, responses) = mpsc::channel(1);
        let service = self.clone();
        let cancellation = admitted.cancellation().clone();
        let clock = Arc::clone(&self.0.monotonic);
        let deadline = clock.now().saturating_add(timeout(&metadata));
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
                    charged,
                    &report,
                    Some(relay),
                )
                .await
                .map_err(|error| read_status(error, &report))?;
            let answer_deadline_nanos = response
                .metadata()
                .get(GATEWAY_ANSWER_DEADLINE_HEADER)
                .and_then(|value| value.to_str().ok()?.parse().ok());
            let mut replies = response.into_inner();
            let reply = replies
                .next()
                .await
                .ok_or_else(incomplete)?
                .map_err(|error| read_status(error, &report))?;
            Ok(proto::FamilyScanStep {
                step: Some(Step::Finished(proto::FamilyScanFinished {
                    reply: Some(reply),
                    answer_deadline_nanos,
                })),
            })
        };
        // Poll the scan and its outbound instructions together. Dropping this stream cancels both.
        let replies = futures::stream::select(
            futures::stream::unfold(responses, |mut responses| async {
                responses.recv().await.map(|response| (response, responses))
            }),
            futures::stream::once(async move {
                tokio::select! {
                    result = cancellation.run_until_cancelled(driver) => result.ok_or_else(incomplete)?,
                    _ = clock.sleep_until(deadline) => Err(incomplete()),
                }
            }),
        );
        Ok(Response::new(Box::pin(replies)))
    }

    pub(super) fn family_subjects(&self) -> Option<&FamilySubjects> {
        self.0.family_subjects.as_ref().filter(|family| family.routing().is_some())
    }

    pub(super) async fn family_subject_read(
        &self,
        admitted: Admitted,
        metadata: MetadataMap,
        body: proto::ReadRequest,
        egress: Arc<ConnectionEgress>,
        charged: Arc<MemoryReservation>,
        report: &ReadReport,
        relay: Option<FamilyRelay>,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let page = FamilySubjects::read(self.family_subjects(), &admitted, metadata, body, report, relay).await?;
        let wire_cutoff = admitted.routed_delivery().then(|| page.cutoff.clone()).flatten();
        let mut response = Response::new(Box::pin(async_stream::try_stream! {
            let _charged = charged;
            if let Some(delivery) = page.delivery {
                delivery.handoff(&egress, page.cutoff)?;
            }
            yield page.reply;
        }) as Replies<proto::ReadReply>);
        if let Some(cutoff) = wire_cutoff {
            set_cutoff(response.metadata_mut(), &cutoff)?;
        }
        Ok(response)
    }

    pub(super) async fn family_member_page(
        &self,
        request: Request<proto::FamilyMemberPageRequest>,
    ) -> Result<Response<proto::FamilyMemberPageReply>, Status> {
        let family = self.family_subjects().ok_or_else(incomplete)?;
        let egress =
            rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let query = request.get_ref().query.as_ref().ok_or_else(protected)?;
        query.check_bytes(query.encoded_len())?;
        let (selection, _) = Selection::open(query)?;
        let body_bytes = request.get_ref().encoded_len();
        let resumed = query.resume_bytes();
        let charged_bytes = 32 * (body_bytes - resumed) + 4 * resumed;
        let page = if request.get_ref().routed.is_some() {
            self.require_features(request.metadata())?;
            let admitted = Admitted::of(&request)?;
            let (metadata, _, body) = request.into_parts();
            let _charged = charge(admitted.memory(), charged_bytes, 1)?;
            run(&admitted, family.read_family_member(
                body, &selection, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
            ), RefusalEffect::NotApplied).await??
        } else {
            let peer = PublicCall::of(&request)?;
            let _charged = charge(peer.memory(), charged_bytes, 1)?;
            let origin = RequestOrigin { relayed: true, ..Default::default() };
            peer.cancellation().run_until_cancelled(family.read_family_member(
                request.into_inner(), &selection, origin, None, peer.cancellation(),
            )).await.ok_or_else(incomplete)??
        };
        let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
        let mut response = Response::new(page.reply);
        set_cutoff(response.metadata_mut(), &cutoff)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }

    pub(in crate::data::service) async fn descendant_binding_probe(
        &self, request: Request<proto::DescendantBindingProbeRequest>,
    ) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
        let egress = rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let body_bytes = request.get_ref().encoded_len();
        let page = if request.get_ref().routed.is_some() {
            self.require_features(request.metadata())?;
            let admitted = Admitted::of(&request)?;
            let (metadata, _, body) = request.into_parts();
            let _charged = charge(admitted.memory(), body_bytes, 32)?;
            run(&admitted, async {
                let family = self.family_subjects().ok_or_else(incomplete)?;
                family.read_descendant_probe(
                    body, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
                ).await
            }, RefusalEffect::NotApplied).await??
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
        let mut response = Response::new(page.reply);
        set_cutoff(response.metadata_mut(), &cutoff)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }
}
