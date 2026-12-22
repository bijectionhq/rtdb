//! Admission and execution of bounded Data RPCs.

use super::*;

pub(super) enum UnaryBudget {
    Uncharged,
    Message(usize),
    Read(usize),
}

pub(super) struct UnaryRequest<R> {
    pub(super) admitted: Admitted,
    pub(super) metadata: MetadataMap,
    pub(super) body: R,
    pub(super) _charge: Option<Arc<MemoryReservation>>,
    pub(super) controls: RequestControls,
}

pub(super) enum WriterAccess {
    Scoped(Right),
    Whole(Right),
}

pub(super) struct WriterRoute {
    pub(super) name: String,
    pub(super) epoch: Option<u64>,
    pub(super) access: WriterAccess,
    pub(super) purpose: WriterPurpose,
}

pub(super) fn relay_effect(verb: Verb) -> RefusalEffect {
    effect_for(verb, &Reason::Unavailable(proto::Empty {}), true)
}

pub(super) fn refusal(verb: Verb, why: Reason, explanation: &str) -> Status {
    status_from_refusal(proto::Refusal::for_verb(verb, why, false), explanation)
}

pub(super) async fn relay_unary<R, T, P>(
    verb: Verb, admitted: &Admitted, monotonic: &dyn Monotonic, deadline: Option<Tick>,
    peer: rtdb_identity::network_caps::CellChannel, metadata: &MetadataMap, body: R,
    forward: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
) -> Result<Response<T>, Status>
where
    P: Future<Output = Result<Response<T>, Status>>,
{
    let effect = relay_effect(verb);
    let relayed_req = relayed_with_deadline(metadata, body, monotonic, deadline, RefusalEffect::NotApplied)
        .map_err(|error| status_before_handoff(verb, error))?;
    let client = relay_to_peer(peer).await.map_err(|error| status_before_handoff(verb, error))?;
    relayed_reply(run_until(admitted, monotonic, deadline, forward(client, relayed_req), effect).await, effect)
}

impl DataService {
    pub(super) fn unary_request<R: Message>(
        &self, request: Request<R>, budget: UnaryBudget,
    ) -> Result<UnaryRequest<R>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(request.metadata(), matches!(budget, UnaryBudget::Read(_)))?;
        let (metadata, _, body) = request.into_parts();
        let _charge = match budget {
            UnaryBudget::Uncharged => None,
            UnaryBudget::Message(expansion) => Some(charge(admitted.memory(), body.encoded_len(), expansion)?),
            UnaryBudget::Read(expansion) => {
                let bytes = body.encoded_len();
                require_read_request_budget(bytes)?;
                Some(charge(admitted.memory(), bytes, expansion)?)
            }
        };
        Ok(UnaryRequest { admitted, metadata, body, _charge, controls })
    }

    /// The local reply leaves only as a [`UnaryAnswer`]: under the caller's read authority, with its closure check or
    /// the reason it owes none.
    pub(super) async fn unary_writer_read<R, T, L, P>(
        &self,
        verb: Verb,
        request: UnaryRequest<R>,
        address: impl FnOnce(&R) -> (&str, Option<u64>, &[u8]),
        explanation: &'static str,
        local: impl FnOnce(ReadCall, R, Admitted) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<UnaryAnswer<T>, Status>>,
        P: Future<Output = Result<Response<T>, Status>>,
    {
        let UnaryRequest { admitted, metadata, body, _charge, controls } = request;
        let (name, epoch, expected) = address(&body);
        match self.at_writer(&admitted, name, epoch).await? {
            Placed::Here(call, _held) => {
                crate::protocol::database::admit(call.database_id(), expected)
                    .map_err(|why| refusal(verb, why, explanation))?;
                let database = call.database().clone();
                let answer = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, local(call, body, admitted.clone()), relay_effect(verb)).await??;
                self.check_read(&admitted, &database)?;
                Ok(Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?))
            }
            Placed::Peer(stream) => relay_unary(verb, &admitted, self.0.monotonic.as_ref(), controls.deadline, stream, &metadata, body, peer).await,
        }
    }

    /// The writer port serves both mutations and the reads that require its authority.
    pub(super) async fn unary_writer_write<R, T, L, P>(
        &self,
        verb: Verb,
        request: UnaryRequest<R>,
        route: WriterRoute,
        local: impl FnOnce(WriteCall, R, Admitted, MetadataMap) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<T, Status>>,
        P: Future<Output = Result<Response<T>, Status>>,
    {
        let UnaryRequest { admitted, metadata, body, _charge, controls } = request;
        let right = match route.access {
            WriterAccess::Scoped(right) => right,
            WriterAccess::Whole(right) => {
                self.admit_whole(&admitted, &route.name, right)?;
                right
            }
        };
        let placed = self.writer(&admitted, &route.name, route.epoch, right, route.purpose).await
            .map_err(|error| status_before_handoff(verb, error))?;
        match placed {
            Placed::Here(call, _held) => {
                let database = Arc::clone(call.database());
                let effect = relay_effect(verb);
                let reply = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, local(call, body, admitted.clone(), metadata), effect).await??;
                self.check(&admitted, &database, effect)?;
                Ok(Response::new(reply))
            }
            Placed::Peer(stream) => relay_unary(verb, &admitted, self.0.monotonic.as_ref(), controls.deadline, stream, &metadata, body, peer).await,
        }
    }

    pub(super) async fn released_directory<R, T, L>(
        &self, verb: Verb, request: UnaryRequest<R>, local: impl FnOnce(BoundHeads, R) -> L,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<UnaryAnswer<T>, Status>>,
    {
        self.unary_directory(verb, request, None, |heads, body, _| async move {
            let answer = local(heads, body).await?;
            released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
        }).await
    }

    pub(super) async fn unary_directory<R, T, L>(
        &self, verb: Verb, request: UnaryRequest<R>, epoch: Option<u64>,
        local: impl FnOnce(BoundHeads, R, Admitted) -> L,
    ) -> Result<Response<T>, Status>
    where
        L: Future<Output = Result<T, Status>>,
    {
        let UnaryRequest { admitted, body, _charge, controls, .. } = request;
        let heads = self.heads(&admitted, epoch)?;
        let reply = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, local(heads, body, admitted.clone()), relay_effect(verb)).await??;
        Ok(Response::new(reply))
    }
}
