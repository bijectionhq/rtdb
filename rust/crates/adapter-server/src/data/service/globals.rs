//! The retained global register projection through the database's serving writer.

use crate::protocol::ingress_step::WriterRead;
use super::*;

use std::collections::BTreeSet;

use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_database::read_progress::AppliedProgress;
use rtdb_typed::submit::global_changes::{Cursor, Page};
use rtdb_value::coord::Version;

impl DataService {
    pub(super) async fn read_global_generations(
        &self, request: Request<proto::ReadGlobalGenerationsRequest>,
    ) -> Result<Response<proto::ReadGlobalGenerationsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        if !(1..=rtdb_typed::model::MAX_QUERIES).contains(&body.records.len()) {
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
            if !page.changes.is_empty() {
                let release = read_release(&self.admitted, &self.call).await?;
                return Ok(Some((self.service.released_globals(page, release)?, self)));
            }
            run(&self.admitted, progress.local_changed(), RefusalEffect::NotApplied).await?.map_err(pre)?;
        }
    }
}

async fn global_page(
    call: &ReadCall, admitted: &Admitted, keys: &BTreeSet<Vec<u8>>, after: Option<Cursor>,
) -> Result<(Page, AppliedProgress), Status> {
    let refused = |reason| status_from_refusal(
        proto::Refusal::new(reason, RefusalEffect::NotApplied), "Named global changes refused",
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
    }
}

impl DataService {
    /// One page enters the stream under the caller's read authority minted for it.
    fn released_globals(&self, page: Page, release: AnswerRelease) -> Result<proto::GlobalChangesPage, Status> {
        let page = Cleared::unerasable(global_changes_to_wire(page), NoErasable::GlobalGenerations);
        released_reply(UnaryAnswer::cleared(page, release), Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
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
        if !(1..=rtdb_typed::model::MAX_QUERIES).contains(&body.keys.len()) {
            return Err(invalid_request_status("SubscribeGlobalChanges names one to 64 keys"));
        }
        let keys = body.keys.iter().map(|key| rtdb_adapter_api::typed::global_key(key)).collect::<Result<BTreeSet<_>, _>>()?;
        if keys.len() != body.keys.len() {
            return Err(invalid_request_status("SubscribeGlobalChanges requires distinct keys"));
        }
        let cursor = body.resume.as_ref().map(|cursor| -> Result<_, Status> {
            Ok(Cursor {
                position: Version(cursor.position),
                incarnation: rtdb_adapter_api::typed::fences::incarnation(&cursor.incarnation)?,
            })
        }).transpose()?;
        let (call, held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let request = relayed_with_deadline(&metadata, body, monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
                let mut client = relay_to_peer(peer).await?;
                let peer = run_until(&admitted, monotonic.as_ref(), deadline, client.subscribe_global_changes(request), RefusalEffect::NotApplied).await?
                    .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?.into_inner();
                let stream = futures::stream::try_unfold((admitted, monotonic, peer, charge), move |(admitted, monotonic, mut peer, charge)| async move {
                    Ok::<_, Status>(next_until(&admitted, monotonic.as_ref(), deadline, &mut peer, RefusalEffect::NotApplied).await?
                        .map(|page| (page, (admitted, monotonic, peer, charge))))
                }).boxed();
                return Ok(Response::new(stream));
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Named global subscription refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let (first, _) = run_until(&admitted, monotonic.as_ref(), deadline, global_page(&call, &admitted, &keys, cursor), RefusalEffect::NotApplied).await??;
        self.check_read(&admitted, call.database())?;
        let release = read_release(&admitted, &call).await?;
        let service = self.clone();
        let subscription = GlobalSubscription {
            service: self.clone(), admitted, call, keys, cursor: first.cursor, deadline, _held: held, _charge: charge,
        };
        let pages = futures::stream::once(async move { service.released_globals(first, release) })
            .chain(futures::stream::try_unfold(subscription, GlobalSubscription::next_page)).boxed();
        Ok(Response::new(pages))
    }
}
