//! What `Read` and `Changes` answer of a terminally sealed database: an exact read that no live placement serves, and the
//! change feed of a sealed range. Both read the archive that this pool keeps through its terminal hold, under the caller's
//! own authority at each answer.

use super::*;
use crate::protocol::decode::data::DecodedSealedChanges;

/// The archive that a routed answer was read from.
pub(crate) struct ArchiveSource {
    heads: Arc<NodeHeads>,
    pool: String,
}

impl ArchiveSource {
    fn new(routes: &PoolData) -> Self {
        Self { heads: Arc::clone(&routes.heads), pool: routes.ingress.pool().to_owned() }
    }

    /// The witness of a fresh keeper round of the archive's log, for the next peer.
    pub(super) async fn witness(&self) -> Result<RelayWitness, Status> {
        let now = self.heads.access().archive_round(&self.pool).await.map_err(pre)?;
        rtdb_database::delivery::origin_witness(now.lower().bound_us(), now.upper().0).ok_or_else(relay_read_deadline)
    }
}

impl RtdbService {
    /// Answers a read that no live placement serves from the archive of its sealed database. Where the caller has no such
    /// archive, or asks for what an archive cannot give, `refused` stands.
    pub(super) async fn archived_read(
        &self, admitted: &Admitted, request: DecodedRead, refused: Status, deadline: Option<Tick>,
    ) -> Result<Response<Replies<rtdb_adapter_api::v1::QueryFrame>>, Status> {
        let archive = self.archive_source(admitted).and_then(|source| request.into_sealed().map(|request| (source, request)));
        let Some((source, request)) = archive else { return Err(refused) };
        let backend = self.heads(admitted, None)?;
        let answer = run_until(admitted, self.0.monotonic.as_ref(), deadline,
            verbs::sealed_read(&backend, request), RefusalEffect::NotApplied).await??;
        let Some(answer) = answer else { return Err(refused) };
        let mut metadata = MetadataMap::new();
        if admitted.routed_delivery() {
            set_relay_witness(&mut metadata, &source.witness().await?)?;
        }
        let reply = answer.into_reply();
        let mut response = Response::new(futures::stream::once(std::future::ready(Ok(reply))).boxed());
        *response.metadata_mut() = metadata;
        Ok(response)
    }

    fn archive_source(&self, admitted: &Admitted) -> Option<ArchiveSource> {
        let routes = match &self.0.routes { DataRoutes::Pool(routes) => routes, DataRoutes::Catalog => return None };
        service_step::archive_reader(Some(routes), read_right(admitted).is_ok()).map(ArchiveSource::new)
    }

    /// The feed of the sealed `range` that `open` asks for, page by page until its end. The open is the feed's only
    /// command: its interests are in the range, under the authority of the stream.
    pub(super) fn sealed_feed(
        &self, admitted: Admitted, open: proto::ChangesOpen, range: proto::SealedRange, deadline: Option<Tick>,
    ) -> Result<Replies<Delivery>, Status> {
        read_right(&admitted)?;
        let DataRoutes::Pool(routes) = &self.0.routes else {
            return Err(unsupported_status("data.directory", "Sealed ranges are not served on this listener"));
        };
        let charged = charge(admitted.memory(), open.encoded_len(), 32)?;
        DecodedSealedChanges::page(&open, &range)?;
        let witness = if admitted.routed_delivery() {
            FeedWitness::Archive(ArchiveSource::new(routes))
        } else {
            FeedWitness::Unrouted
        };
        let mut replies = released_feed(self.sealed_pages(admitted.clone(), open, range, deadline),
            witness);
        let monotonic = Arc::clone(&self.0.monotonic);
        Ok(Box::pin(async_stream::try_stream! {
            let _charged = charged;
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                yield reply;
            }
        }))
    }

    fn sealed_pages(
        &self, admitted: Admitted, mut open: proto::ChangesOpen, mut range: proto::SealedRange, deadline: Option<Tick>,
    ) -> Replies<FeedFrame> {
        let service = self.clone();
        Box::pin(async_stream::try_stream! {
            loop {
                let page = DecodedSealedChanges::page(&open, &range)?;
                let step = run_until(&admitted, service.0.monotonic.as_ref(), deadline,
                    service.sealed_page(&admitted, page), RefusalEffect::NotApplied).await??;
                yield step.frame;
                let Some(next) = step.next else { break };
                open.after = next.after;
                range.expected_registry_digest = next.registry_digest;
            }
        })
    }

    async fn sealed_page(&self, admitted: &Admitted, mut page: DecodedSealedChanges) -> Result<verbs::SealedFeedStep, Status> {
        let origin = admitted.origin();
        match (&origin.authorized_pool, &self.0.routes) {
            (None, _) => verbs::sealed_page(&self.heads(admitted, page.writer_epoch)?, page).await,
            (Some(authorized_pool), DataRoutes::Pool(routes)) => {
                let (range, report) = (page.range, page.work.clone());
                let scope = page.owner_scope.take()
                    .ok_or_else(|| invalid_request_status("The routed request names no owner scope"))?;
                let answer = OwnerFeedPort::sealed(Arc::clone(&routes.heads), page, scope, authorized_pool.as_str(),
                    Arc::clone(admitted.principal())).await;
                verbs::sealed_feed_step(range, &report, answer)
            }
            (Some(_), DataRoutes::Catalog) => Err(forbidden_status("An owner-scoped archive requires a data pool")),
        }
    }
}
