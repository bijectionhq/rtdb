//! Admission and execution for unary reads routed to the writer.

use super::*;

pub(super) struct UnaryRead<R> {
    admitted: Admitted,
    metadata: MetadataMap,
    pub(super) body: R,
    _charge: Arc<MemoryReservation>,
}

pub(super) fn refusal(verb: Verb, why: Reason, explanation: &str) -> Status {
    status_from_refusal(proto::Refusal::for_verb(verb, why, false), explanation)
}

impl DataService {
    pub(super) fn unary_read_request<R: Message>(
        &self, request: Request<R>, expansion: usize,
    ) -> Result<UnaryRead<R>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let size = body.encoded_len();
        require_read_request_budget(size)?;
        let _charge = charge(admitted.memory(), size, expansion)?;
        Ok(UnaryRead { admitted, metadata, body, _charge })
    }

    pub(super) async fn unary_writer_read<R, T, L, P>(
        &self,
        verb: Verb,
        request: UnaryRead<R>,
        address: impl FnOnce(&R) -> (&str, Option<u64>, &[u8]),
        explanation: &'static str,
        local: impl FnOnce(ReadCall, R, Admitted) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<T, Status>>,
        P: Future<Output = Result<Response<T>, Status>>,
    {
        let UnaryRead { admitted, metadata, body, _charge } = request;
        let (name, epoch, expected) = address(&body);
        match self.at_writer(&admitted, name, epoch).await? {
            Placed::Here(call, _held) => {
                rtdb_adapter_protocol::database::admit(call.database_id(), expected)
                    .map_err(|why| refusal(verb, why, explanation))?;
                let database = call.database().clone();
                let reply = run(&admitted, local(call, body, admitted.clone()), RefusalEffect::NotApplied).await??;
                self.check_read(&admitted, &database)?;
                Ok(Response::new(reply))
            }
            Placed::Peer(stream) => {
                let client = relay_to_peer(stream).await?;
                relayed_read_reply(run(&admitted, peer(client, relayed(&metadata, body)), RefusalEffect::NotApplied).await)
            }
        }
    }
}
