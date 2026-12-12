//! The retained global register projection through the database's serving writer.

use super::*;

use std::collections::BTreeSet;

use rtdb_database::read_progress::AppliedProgress;
use rtdb_typed::submit::global_changes::{Cursor, Page};
use rtdb_value::coord::Version;

impl DataService {
    pub(super) async fn read_global_generations(
        &self, request: Request<proto::ReadGlobalGenerationsRequest>,
    ) -> Result<Response<proto::ReadGlobalGenerationsReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(admitted.memory(), bytes, 2)?;
        let database = crate::data::decode::database(&body.database_id)?;
        if !(1..=rtdb_typed::model::MAX_QUERIES).contains(&body.records.len()) {
            return Err(invalid_request_status("ReadGlobalGenerations names one to 64 records"));
        }
        let records = body.records.iter().map(rtdb_adapter_api::typed::global_ref_from_wire).collect::<Result<Vec<_>, _>>()?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.read_global_generations(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Global generation read refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        let reply = run(&admitted, call.global_generations(&records, body.at), RefusalEffect::NotApplied).await?
            .map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(reply))
    }
}

/// A caller-driven subscription. Each poll captures only the committed named-global projection.
struct GlobalSubscription {
    service: DataService,
    admitted: Admitted,
    call: ReadCall,
    keys: BTreeSet<Vec<u8>>,
    progress: AppliedProgress,
    cursor: Cursor,
    _held: Held,
    _charge: Arc<MemoryReservation>,
}

impl GlobalSubscription {
    async fn next_page(mut self) -> Result<Option<(proto::GlobalChangesPage, Self)>, Status> {
        loop {
            self.progress.mark_seen();
            let page = global_page(&self.call, &self.admitted, &self.keys, Some(self.cursor)).await?;
            self.service.check_read(&self.admitted, self.call.database())?;
            self.cursor = page.cursor;
            if !page.changes.is_empty() {
                return Ok(Some((global_changes_to_wire(page), self)));
            }
            run(&self.admitted, self.progress.local_changed(), RefusalEffect::NotApplied).await?.map_err(pre)?;
        }
    }
}

async fn global_page(
    call: &ReadCall, admitted: &Admitted, keys: &BTreeSet<Vec<u8>>, after: Option<Cursor>,
) -> Result<Page, Status> {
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
    pub(super) async fn subscribe_global_changes(
        &self, request: Request<proto::SubscribeGlobalChangesRequest>,
    ) -> Result<Response<Replies<proto::GlobalChangesPage>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let charge = charge(admitted.memory(), bytes, 20)?;
        let database = crate::data::decode::database(&body.database_id)?;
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
                let mut client = relay(peer).await?;
                let peer = run(&admitted, client.subscribe_global_changes(relayed(&metadata, body)), RefusalEffect::NotApplied).await?
                    .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?.into_inner();
                let stream = futures::stream::try_unfold((admitted, peer, charge), |(admitted, mut peer, charge)| async move {
                    Ok::<_, Status>(next(&admitted, &mut peer, RefusalEffect::NotApplied).await?
                        .map(|page| (page, (admitted, peer, charge))))
                }).boxed();
                return Ok(Response::new(stream));
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Named global subscription refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        let progress = run(&admitted, call.open_named_global_changes(), RefusalEffect::NotApplied).await?.map_err(pre)?;
        let first = global_page(&call, &admitted, &keys, cursor).await?;
        self.check_read(&admitted, call.database())?;
        let subscription = GlobalSubscription {
            service: self.clone(), admitted, call, keys, progress, cursor: first.cursor, _held: held, _charge: charge,
        };
        let pages = futures::stream::once(async move { Ok(global_changes_to_wire(first)) })
            .chain(futures::stream::try_unfold(subscription, GlobalSubscription::next_page)).boxed();
        Ok(Response::new(pages))
    }
}
