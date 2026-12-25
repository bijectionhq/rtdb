//! Admission and execution of bounded Data RPCs.

use super::*;
use crate::data::writer_step::verb_of;
use crate::protocol::ingress_step::{WriterRead, writer_read_verb};
use crate::protocol::status::status_before_handoff;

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
    /// The answer egress of the call, which a relayed read spends its release on.
    pub(super) egress: Option<Arc<StreamEgress>>,
}

pub(super) struct WriterRoute {
    pub(super) verb: WriterVerb,
    pub(super) name: String,
    pub(super) epoch: Option<u64>,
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
        let controls = self.admit_controls(&admitted, request.metadata(), matches!(budget, UnaryBudget::Read(_)))?;
        let egress = request.extensions().get::<Arc<StreamEgress>>().cloned();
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
        Ok(UnaryRequest { admitted, metadata, body, _charge, controls, egress })
    }

    /// The local reply leaves only as a [`UnaryAnswer`]: under the caller's read authority, with its closure check or
    /// the reason it owes none. A routed one also carries the witness its next hop judges it by, and a reply relayed
    /// from the writer's node leaves only under the witness that node took for it.
    pub(super) async fn unary_writer_read<R, T, L, P>(
        &self,
        read: WriterRead,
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
        let verb = writer_read_verb(read);
        let UnaryRequest { admitted, metadata, body, _charge, controls, egress } = request;
        let (name, epoch, expected) = address(&body);
        match self.at_writer(&admitted, name, epoch).await? {
            Placed::Here(call, _held) => {
                crate::protocol::database::admit(call.database_id(), expected)
                    .map_err(|why| refusal(verb, why, explanation))?;
                let database = call.database().clone();
                let answer = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, local(call, body, admitted.clone()), relay_effect(verb)).await??;
                let witness = if admitted.routed_delivery() {
                    let cutoff = answer.relay_cutoff(Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
                        .ok_or_else(relay_read_deadline)?;
                    Some(origin_witness(database.serving(), &cutoff).await?)
                } else {
                    None
                };
                self.check_read(&admitted, &database)?;
                let mut reply = Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?);
                if let Some(witness) = witness {
                    set_relay_witness(reply.metadata_mut(), &witness)?;
                }
                Ok(reply)
            }
            Placed::Peer(stream) => {
                let egress = egress.ok_or_else(relay_read_deadline)?;
                let session = stream.relay_member(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
                let anchor = RelayAnchor::sample(&self.0.monotonic);
                let mut reply = relay_unary(verb, &admitted, self.0.monotonic.as_ref(), controls.deadline, stream, &metadata, body, |client, mut request| {
                    request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
                    peer(client, request)
                }).await?;
                let witness = relay_witness(reply.metadata()).ok_or_else(relay_read_deadline)?;
                let witness = RelayAnswer::new(&session, witness, &anchor, &self.0.monotonic)
                    .and_then(|answer| answer.admit(&egress)).ok_or_else(relay_read_deadline)?;
                reply.metadata_mut().remove(GATEWAY_RELAY_WITNESS_HEADER);
                if admitted.routed_delivery() {
                    set_relay_witness(reply.metadata_mut(), &witness)?;
                }
                Ok(reply)
            }
        }
    }

    /// [`Self::unary_writer_write`] of a call that writes. Its handler says of each failure how far the write had come.
    pub(super) async fn unary_write<R, T, L, P>(
        &self,
        request: UnaryRequest<R>,
        route: WriterRoute,
        local: impl FnOnce(WriteCall, R, Admitted, MetadataMap) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, WriteStatus>
    where
        L: Future<Output = Result<T, WriteStatus>>,
        P: Future<Output = Result<Response<T>, Status>>,
    {
        let verb = verb_of(route.verb);
        self.unary_writer_write(request, route, local, peer).await.map_err(|status| WriteStatus::of_handler(verb, status))
    }

    /// The writer port serves both mutations and the reads that require its authority.
    pub(super) async fn unary_writer_write<R, T, E, L, P>(
        &self,
        request: UnaryRequest<R>,
        route: WriterRoute,
        local: impl FnOnce(WriteCall, R, Admitted, MetadataMap) -> L,
        peer: impl FnOnce(DataClient<Channel>, Request<R>) -> P,
    ) -> Result<Response<T>, Status>
    where
        E: Into<Status>,
        L: Future<Output = Result<T, E>>,
        P: Future<Output = Result<Response<T>, Status>>,
    {
        let UnaryRequest { admitted, metadata, body, _charge, controls, .. } = request;
        let verb = verb_of(route.verb);
        let placed = self.writer(&admitted, &route.name, route.epoch, route.verb).await
            .map_err(|error| status_before_handoff(verb, error))?;
        match placed {
            Placed::Here(call, _held) => {
                let database = Arc::clone(call.database());
                let effect = relay_effect(verb);
                let reply = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, local(call, body, admitted.clone(), metadata), effect).await?.map_err(Into::<Status>::into)?;
                self.check(&admitted, &database, effect)?;
                self.check_account(&admitted, effect).await?;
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
