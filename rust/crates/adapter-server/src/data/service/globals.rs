//! The retained global register projection through the database's serving writer.

use crate::protocol::ingress_step::WriterRead;
use super::*;

#[path = "globals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod globals_step;

use std::collections::BTreeSet;

use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_database::read_progress::AppliedProgress;
use rtdb_typed::submit::global_changes::{Cursor, Page};
use rtdb_value::coord::Version;

impl DataService {
    pub(super) async fn observe_transitions(
        &self, request: Request<proto::ObserveTransitionsRequest>,
    ) -> Result<Response<proto::ObserveTransitionsReply>, Status> {
        use rtdb_typed::replication::observation::MAX_WIRE_BYTES;
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        if body.nonce.len() != 32 || body.selection.len() > MAX_WIRE_BYTES || body.writer_epoch.is_none() {
            return Err(invalid_request_status("Invalid transition observation envelope"));
        }
        self.unary_writer_read(
            WriterRead::ObserveTransitions, request, |body| (&body.database, body.writer_epoch, &body.database_id),
            "Transition observation refused",
            |call, body, admitted| async move {
                let _charge = charge(admitted.memory(), MAX_WIRE_BYTES, 4)?;
                let refused = |why| refusal(Verb::ObserveTransitions, why, "Transition observation refused");
                let (reply, release) = call.observe_transitions(body).await.map_err(refused)?;
                Ok(UnaryAnswer::cleared(reply, release))
            },
            |mut client, request| async move { client.observe_transitions(request).await },
        ).await
    }

    pub(super) async fn read_global_generations(
        &self, request: Request<proto::ReadGlobalGenerationsRequest>,
    ) -> Result<Response<proto::ReadGlobalGenerationsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        if !page_fits(body.records.len(), rtdb_typed::model::MAX_QUERIES) {
            return Err(invalid_request_status("ReadGlobalGenerations names one to 64 records"));
        }
        let records = body.records.iter().map(rtdb_adapter_api::typed::global_ref_from_wire).collect::<Result<Vec<_>, _>>()?;
        self.unary_writer_read(
            WriterRead::ReadGlobalGenerations, request, |body| (&body.database, body.writer_epoch, &body.database_id), "Global generation read refused",
            move |call, body, _| async move {
                let refused = |why| refusal(Verb::ReadGlobalGenerations, why, "Global generation read refused");
                let (reply, release) = call.global_generations(&records, body.at).await.map_err(refused)?;
                Ok(UnaryAnswer::cleared(reply, release))
            },
            |mut client, request| async move { client.read_global_generations(request).await },
        ).await
    }
}

/// A caller-driven subscription. Each poll captures only the committed named-global projection.
struct GlobalSubscription {
    service: DataService,
    admitted: Admitted,
    call: ReadCall,
    keys: BTreeSet<Vec<u8>>,
    cursor: Cursor,
    deadline: Option<Tick>,
    _held: Held,
    _charge: Arc<MemoryReservation>,
}

impl GlobalSubscription {
    /// The next page, or the refusal of a call whose deadline passed.
    async fn next_page(self) -> Result<Option<(proto::GlobalChangesPage, Self)>, Status> {
        let (admitted, monotonic, deadline) = (self.admitted.clone(), Arc::clone(&self.service.0.monotonic), self.deadline);
        run_until(&admitted, monotonic.as_ref(), deadline, self.changed_page(), RefusalEffect::NotApplied).await?
    }

    async fn changed_page(mut self) -> Result<Option<(proto::GlobalChangesPage, Self)>, Status> {
        loop {
            let (page, mut progress) = global_page(&self.call, &self.admitted, &self.keys, Some(self.cursor)).await?;
            self.service.check_read(&self.admitted, self.call.database())?;
            self.cursor = page.cursor;
            if globals_step::page_leaves(page.changes.len()) {
                let release = read_release(&self.admitted, &self.call).await?;
                let page = self.service.released_globals(&self.admitted, self.call.database(), page, release).await?;
                return Ok(Some((page, self)));
            }
            run(&self.admitted, progress.local_changed(), RefusalEffect::NotApplied).await?.map_err(pre)?;
        }
    }
}

async fn global_page(
    call: &ReadCall, admitted: &Admitted, keys: &BTreeSet<Vec<u8>>, after: Option<Cursor>,
) -> Result<(Page, AppliedProgress), Status> {
    let refused = |reason| status_from_refusal(
        settled_refusal(reason), "Named global changes refused",
    );
    run(admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
    let page = run(admitted, call.named_global_changes(keys, after), RefusalEffect::NotApplied).await?.map_err(pre)?;
    run(admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
    Ok(page)
}

fn global_changes_to_wire(page: Page) -> proto::GlobalChangesPage {
    proto::GlobalChangesPage {
        cursor: Some(proto::GlobalChangesCursor {
            position: page.cursor.position.0,
            incarnation: page.cursor.incarnation.bytes().to_vec().into(),
        }),
        changes: page.changes.into_iter().map(|change| proto::global_changes_page::Change {
            key: change.key.into(), generation: change.generation.0,
        }).collect(),
        relay_witness: None,
    }
}

/// The pages of a peer, each judged by the origin's witness that it carries, as a hop judges the frames of a change feed
/// ([`relayed_feed`]). `anchor` was sampled before the subscription was opened upstream. A page without a witness is refused.
pub(crate) fn relayed_globals(
    mut pages: Replies<proto::GlobalChangesPage>, session: RelaySession, anchor: RelayAnchor,
    monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, routed: bool,
) -> Replies<proto::GlobalChangesPage> {
    Box::pin(async_stream::try_stream! {
        let mut held: Option<RelayWitness> = None;
        while let Some(page) = pages.next().await {
            let mut page = page?;
            let arrived = page.relay_witness.take();
            let sends = page_witness(true, arrived.is_some(), routed);
            let arrived = globals_step::judging_witness(arrived, sends == PageWitness::Missing).ok_or_else(relay_read_deadline)?;
            let witness = from_wire_witness(&arrived)?;
            let judged = held.map_or(witness, |held| held.meet(&witness));
            held = Some(judged);
            let release = AnswerRelease::relayed(session.answer(), &judged, &anchor, &monotonic).ok_or_else(relay_read_deadline)?;
            let answer = UnaryAnswer::cleared(Cleared::relayed(page, &judged), release);
            let mut page = released_reply(answer, Arc::clone(&monotonic), Arc::clone(&wall))?;
            page.relay_witness = globals_step::sent_witness(arrived, sends == PageWitness::Arrived);
            yield page;
        }
    })
}

/// The keys that a subscription names, one to 64 and each once.
fn subscribed_keys(body: &proto::SubscribeGlobalChangesRequest) -> Result<BTreeSet<Vec<u8>>, Status> {
    if !page_fits(body.keys.len(), rtdb_typed::model::MAX_QUERIES) {
        return Err(invalid_request_status("SubscribeGlobalChanges names one to 64 keys"));
    }
    let keys = body.keys.iter().map(|key| rtdb_adapter_api::typed::global_key(key)).collect::<Result<BTreeSet<_>, _>>()?;
    if !globals_step::keys_are_distinct(body.keys.len(), keys.len()) {
        return Err(invalid_request_status("SubscribeGlobalChanges requires distinct keys"));
    }
    Ok(keys)
}

fn resumed_cursor(cursor: &proto::GlobalChangesCursor) -> Result<Cursor, Status> {
    Ok(Cursor {
        position: Version(cursor.position),
        incarnation: rtdb_adapter_api::typed::fences::incarnation(&cursor.incarnation)?,
    })
}

/// A subscription that the node of the writer serves, as its caller asked for it.
struct PeerSubscription {
    admitted: Admitted,
    metadata: MetadataMap,
    body: proto::SubscribeGlobalChangesRequest,
    deadline: Option<Tick>,
    charge: Arc<MemoryReservation>,
}

impl DataService {
    /// One page enters the stream under the caller's read authority minted for it. For another hop it carries a keeper round
    /// of `database`, whose window ends no later than that authority.
    async fn released_globals(
        &self, admitted: &Admitted, database: &Reading, page: Page, release: AnswerRelease,
    ) -> Result<proto::GlobalChangesPage, Status> {
        let page = Cleared::unerasable(global_changes_to_wire(page), NoErasable::GlobalGenerations);
        let answer = UnaryAnswer::cleared(page, release);
        let witness = match page_witness(false, false, admitted.routed_delivery()) {
            PageWitness::Fresh => {
                let cutoff = answer.relay_cutoff(Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall)).ok_or_else(relay_read_deadline)?;
                let witness = origin_witness(database.serving(), &cutoff).await?;
                self.check_read(admitted, database)?;
                Some(to_wire_witness(&witness))
            }
            PageWitness::Nothing => None,
            PageWitness::Arrived | PageWitness::Missing => return Err(relay_read_deadline()),
        };
        let mut page = released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?;
        page.relay_witness = witness;
        Ok(page)
    }

    pub(super) async fn subscribe_global_changes(
        &self, request: Request<proto::SubscribeGlobalChangesRequest>,
    ) -> Result<Response<Replies<proto::GlobalChangesPage>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let deadline = self.admit_controls(&admitted, request.metadata(), false)?.deadline;
        let monotonic = Arc::clone(&self.0.monotonic);
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let charge = charge(admitted.memory(), bytes, 20)?;
        let database = crate::protocol::decode::data::database(&body.database_id)?;
        let keys = subscribed_keys(&body)?;
        let cursor = body.resume.as_ref().map(resumed_cursor).transpose()?;
        let (call, held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                return self.peer_subscription(PeerSubscription { admitted, metadata, body, deadline, charge }, peer).await;
            }
        };
        let refused = |reason| status_from_refusal(
            settled_refusal(reason), "Named global subscription refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let (first, _) = run_until(&admitted, monotonic.as_ref(), deadline, global_page(&call, &admitted, &keys, cursor), RefusalEffect::NotApplied).await??;
        self.check_read(&admitted, call.database())?;
        let release = read_release(&admitted, &call).await?;
        let (service, opener, database) = (self.clone(), admitted.clone(), call.database().clone());
        let clock = Arc::clone(&monotonic);
        let subscription = GlobalSubscription {
            service: self.clone(), admitted, call, keys, cursor: first.cursor, deadline, _held: held, _charge: charge,
        };
        let pages = futures::stream::once(async move {
            let page = service.released_globals(&opener, &database, first, release);
            run_until(&opener, clock.as_ref(), deadline, page, RefusalEffect::NotApplied).await?
        })
            .chain(futures::stream::try_unfold(subscription, GlobalSubscription::next_page)).boxed();
        Ok(Response::new(pages))
    }

    async fn peer_subscription(
        &self, asked: PeerSubscription, peer: CellChannel,
    ) -> Result<Response<Replies<proto::GlobalChangesPage>>, Status> {
        let PeerSubscription { admitted, metadata, body, deadline, charge } = asked;
        let monotonic = Arc::clone(&self.0.monotonic);
        let session = peer.relay_member(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let mut request = relayed_with_deadline(&metadata, body, monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
        request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let mut client = relay_to_peer(peer).await?;
        let routed = admitted.routed_delivery();
        let anchor = RelayAnchor::sample(&monotonic);
        let peer = run_until(&admitted, monotonic.as_ref(), deadline, client.subscribe_global_changes(request), RefusalEffect::NotApplied).await?
            .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?.into_inner();
        let stream = futures::stream::try_unfold((admitted, monotonic, peer, charge), move |(admitted, monotonic, mut peer, charge)| async move {
            Ok::<_, Status>(next_until(&admitted, monotonic.as_ref(), deadline, &mut peer, RefusalEffect::NotApplied).await?
                .map(|page| (page, (admitted, monotonic, peer, charge))))
        }).boxed();
        let pages = relayed_globals(stream, session, anchor, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall), routed);
        Ok(Response::new(pages))
    }
}
