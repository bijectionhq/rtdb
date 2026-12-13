//! The private exchange between the root scan and the ingress that proved its client's key.

use tokio::sync::mpsc;

use super::*;
use proto::{family_scan_command::Command, family_scan_step::Step};

pub(in crate::data::service) struct FamilyRelay {
    steps: mpsc::Sender<Result<proto::FamilyScanStep, Status>>,
    commands: Streaming<proto::FamilyScanCommand>,
}

impl FamilyRelay {
    pub(super) async fn read(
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
                .map_err(|error| read_status(error, &report, service.cut_verifier()))?;
            let answer_deadline_nanos = response
                .metadata()
                .get(GATEWAY_ANSWER_DEADLINE_HEADER)
                .and_then(|value| value.to_str().ok()?.parse().ok());
            let mut replies = response.into_inner();
            let reply = replies
                .next()
                .await
                .ok_or_else(incomplete)?
                .map_err(|error| read_status(error, &report, service.cut_verifier()))?;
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
}
