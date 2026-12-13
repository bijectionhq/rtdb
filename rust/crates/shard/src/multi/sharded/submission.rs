//! Routes requests to the owning writer and settles coordinated submissions.

use crate::HeadPlacement as _;
use super::*;
use rtdb_log::no_writer;
use rtdb_writer::{
    runtime::{ExactStream, LifecycleStream, WriteStream, SeatedOrder},
    writer::{Origin, Reply as WriterReply, SealJob},
};
use tokio::sync::mpsc;
use rtdb_fold_persisted::{catalog::Admission, persisted::stored_receipt_anchors};
use rtdb_tx::transact::read_until;
use rtdb_value::id::Place;

impl Sharded {
    /// Routes `request` by its anchor place (SHARD-v1 §3 step 1) to the queue of the writer that owns it, home's for
    /// `HOME` and for every operation only home runs, starting every writer at rest first; the writer answers on
    /// `reply`. A writer that answers `Moved` catches up on the placement map and the request is routed again; past
    /// [`REROUTES`](crate::REROUTES) the `Moved` is the answer. Waits on nothing: the pipeline goes on at once.
    pub(crate) fn dispatch(&mut self, request: ShardRequest, reply: Reply) {
        self.resume();
        use crate::multi::erase_runs::{self, Admission};
        let mut job = Job { request: Work::Request(request), hops: 0, reply };
        if self.home.placement().scopes_erasure()
            && let Work::Request(request) = &job.request
            && let Some(key) = erase_runs::scoped_run(self.routes.owner(&job.request), request.transact())
            && let Reply::Receipt(reply) = job.reply
        {
            job.reply = match self.erase_runs.admit(key, request.transact(), request.into(), reply) {
                Admission::Join => return,
                Admission::Start(run) => Reply::Tracked(Box::new(run)),
                Admission::Separate(reply) => Reply::Receipt(reply),
            };
        }
        self.routes.enqueue(job);
    }

    /// Orders `commit`, a change of the anchor table, at the writer of the shard owning the cell `at` with every lane running,
    /// so the `Xact` it may be holds its participants (SHARD-v2 §5.1 K3, R37), then brings every writer to rest again and
    /// answers its receipt.
    pub(crate) async fn commit_anchors(&mut self, at: rtdb_value::cell::Cell, commit: rtdb_tx::anchors::AnchorCommit) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.resume();
        self.routes.dispatch(Job { request: Work::Anchors { at, commit }, hops: 0, reply: Reply::Receipt(reply) });
        let receipt = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every anchor change")));
        self.rest().await?;
        receipt
    }

    /// Answers `request` as [`Sharded::dispatch`] routes it, then brings every writer to rest and flushes each shard
    /// a shard over `U` asks: the serial entry point, after which every writer can be looked at ([`Sharded::writer`]).
    pub async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.dispatch(ShardRequest::Plain(request.clone()), Reply::Receipt(reply));
        let reply = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every request")));
        self.rest().await?;
        // The anchors of the places several shards own sample them on the tick that follows every serial commit, as an unsplit
        // place advances at its own commit (SHARD-v2 R57 §3.1). A tick that cannot sample yet retries at the next one.
        self.sample_text().await?;
        self.enforce_flush().await?;
        reply
    }

    /// Routes a K12 resolution to the running Home lane so the other lanes remain available during its turn.
    pub(crate) async fn resolve_family(&mut self, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt> {
        self.resume();
        let (reply, answer) = oneshot::channel();
        self.routes.dispatch(Job { request: Work::Resolve(resolution.clone()), hops: 0, reply: Reply::Receipt(reply) });
        answer.await.unwrap_or_else(|_| Err(rtdb_writer::writer::pipeline_closed()))
    }
}

#[async_trait::async_trait]
impl rtdb_writer::runtime::SeatedOrder for Sharded {
    fn resume(&mut self) -> Arc<tokio::sync::Notify> {
        Sharded::resume(self);
        self.flush_due()
    }

    async fn flush(&mut self, stream: &mut dyn LifecycleStream) -> Result<Option<logkeeper_contract::Lsn>> {
        self.flush_ordered(stream).await
    }

    async fn enforce_flush(&mut self, stream: &mut dyn LifecycleStream) -> Result<()> {
        self.enforce_ordered_flush(stream).await
    }

    async fn prepare_park(&mut self, stream: &mut dyn LifecycleStream) -> Result<()> {
        if self.home.placement_requested() {
            return Err(Anomaly::from_code(rtdb_writer::errors::PARK_UNSETTLED, "Parking waits for the pending placement"));
        }
        // Once Home gives up the stream, the aligned writer cannot settle an owed shard erasure.
        self.refresh_order_masks(stream).await?;
        stream.finish_owed_for_flush().await?;
        self.install_mask_reading(stream.erasure_reader());
        self.staging = stream.staging_ground().ok();
        let remote: Vec<ShardId> = self.placement().own_streams().map(|(shard, _)| shard)
            .filter(|&shard| self.seated_elsewhere(shard)).collect();
        for shard in remote {
            self.merge_seated_owner(shard, Arc::clone(stream.memory()), stream.buffers()).await?;
        }
        self.merge_for_park().await
    }

    async fn raise_floor(&mut self, stream: &mut dyn LifecycleStream, requested: Version) -> Result<rtdb_tx::floor::FloorRaise> {
        self.raise_ordered_floor(stream, requested).await
    }

    async fn restore(&mut self, stream: &mut dyn LifecycleStream, time: Timestamp, keep_undone: Option<String>) -> Result<rtdb_writer::Restored> {
        let head = self.home_head().ok_or_else(no_writer)?;
        let context = super::restore::ordered_context(stream, head, Arc::clone(self.home_log())).await?;
        let restored = self.restore_to_time(context, time, keep_undone).await?;
        super::restore::publish_marker(stream, &restored).await?;
        Ok(restored.restored)
    }

    async fn fork_point(&mut self, stream: &mut dyn LifecycleStream, from: ForkFrom) -> Result<ShardedPoint> {
        let ForkPoint { at, root, cut, root_time, home, .. } = Sharded::fork_point(self, from, &stream.buffers()).await?;
        stream.publish_home_checkpoint(self.home().home_epoch().0).await?;
        Ok(ShardedPoint { at, root, cut, through: root_time, home })
    }

    async fn pin_fork(&mut self, stream: &dyn LifecycleStream, pinned: rtdb_history::lineage::ForkPinned) -> Result<()> {
        let now = stream.commit_time().await?;
        Sharded::pin_fork(self, stream.unit_store().as_ref(), now, pinned).await
    }

    async fn compose_fork(
        &mut self, stream: &mut dyn LifecycleStream, child: uuid::Uuid, from: ForkFrom,
    ) -> Result<ComposedChild> {
        let composed = self.fork_birth(child, from, &stream.buffers(), stream.fold_limits()).await?;
        stream.publish_home_checkpoint(self.home().home_epoch().0).await?;
        Ok(composed)
    }

    async fn submit(
        &mut self, stream: &mut dyn WriteStream, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin,
    ) {
        if request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits()) {
            if !stream.has_deadline_index() {
                return origin.refuse(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
            }
            if request.read_scope() != Some(&rtdb_value::labels::ReaderScope::Unrestricted) {
                return origin.refuse(Anomaly::from_code(
                    rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
                    "Reaction edits require unrestricted database read authority"));
            }
        }
        self.order_write(stream, seal_jobs, request, origin).await;
    }

    async fn settle_erase(&mut self, stream: &mut dyn WriteStream, receipt: Receipt) -> Result<Receipt> {
        if self.home.placement().scopes_erasure() {
            self.publish_masks(stream, receipt.basis.version()).await?;
        } else {
            stream.finish_owed_erase(receipt.basis.position()).await?;
            self.install_mask_reading(stream.erasure_reader());
        }
        Ok(receipt)
    }

    async fn publish_masks(&mut self, stream: &mut dyn WriteStream, through: Version) -> Result<()> {
        super::custody::publish_ordered_scoped_masks(self, stream, through).await
    }

    async fn exact(
        &mut self, stream: &mut dyn ExactStream, receipt: Receipt,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        stream.apply_through(receipt.basis.position()).await?;
        let reads = self.reads();
        let seal = match &receipt.adapter {
            Some(rtdb_typed::submit::Evidence::Applied { .. }) if reads.placement.mark_fold_state().placed_from() > 0
                && receipt.basis.position() >= reads.placement.mark_fold_state().placed_from() =>
            {
                reads.exact_applied_frame(self.database, &receipt).await?
            }
            _ => stream.aligned_exact(&receipt).await?,
        };
        Ok((receipt, seal))
    }
}

#[allow(clippy::large_enum_variant)]
pub(in crate::multi) enum AdapterOrder {
    Retained(Receipt),
    Fresh(ShardRequest),
}

pub(in crate::multi) async fn shard_adapter(
    sharded: &Sharded, core: &dyn WriteStream, epoch: u64, transact: GuardedWrite, grant: Option<rtdb_typed::submit::SubmitGrant>,
) -> Result<AdapterOrder> {
    if let Some(receipt) = retained_adapter_receipt(sharded, core, &transact).await? {
        return Ok(AdapterOrder::Retained(receipt));
    }
    match &grant {
        Some(grant) => {
            let kind = rtdb_writer::writer::granted_kind(&transact, grant.erases);
            core.require_grant(sharded.home().home_epoch().0, epoch, grant.expiry, kind).await?;
        }
        None => {
            let home_epoch = sharded.home().home_epoch().0;
            if epoch != home_epoch {
                return Err(rtdb_writer::adapter_submit::fenced(Some(home_epoch)).with_prior_use_unknown());
            }
        }
    }
    let transact = core.erasure().admit_erase_ancestry(&transact).await?;
    let transact = anchor_typed(core, transact)?;
    let transact = if transact.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
        let home = sharded.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        core.authorize_fences(transact, &home.meta).await?
    } else {
        transact
    };
    Ok(AdapterOrder::Fresh(match grant {
        Some(grant) => ShardRequest::Granted { transact, expiry: grant.expiry },
        None => ShardRequest::Plain(transact),
    }))
}

async fn retained_adapter_receipt(sharded: &Sharded, core: &dyn WriteStream, request: &GuardedWrite) -> Result<Option<Receipt>> {
    let reads = sharded.reads();
    let namespace = request.receipt_namespace(None);

    // Every receipt decided before the first Place is at the unchanged Home identity.
    let home = reads.fresh(&BTreeSet::from([ShardId::HOME]), None).await?;
    let home_head = &home.heads.iter().find(|owner| owner.shard == ShardId::HOME)
        .ok_or_else(|| crate::owner::reads::fresh::not_running(ShardId::HOME))?.head;
    if let Some(receipt) = receipt_at(core, home_head, request, Place::Home).await? {
        return Ok(Some(receipt));
    }

    if reads.placement.mark_fold_state().placed_from() == 0 {
        return Ok(None);
    }

    // A placed retry uses the receipt's stored key. Until a merge composes,
    // Home's pending masks leave the moved cells in the giver's custody.
    let pending = home_head.catalog().pending_merges();
    let owners = reads.placement.shards().filter(|shard| !reads.placement.ranges_of(*shard).is_empty())
        .chain(reads.placement.merged_streams().filter(|(_, merge)| pending.contains_key(&Version(merge.place())))
            .map(|(_, merge)| merge.shard()))
        .chain([ShardId::HOME]).collect();
    let fresh = reads.fresh(&owners, Some(home.version)).await?;
    let buffers = core.buffers();
    let mut found = None;
    for owner in &fresh.heads {
        let mut admission = Admission::read(core.memory())?;
        let anchors = stored_receipt_anchors(&owner.head, &buffers, namespace, &request.key, owner.head.cut(), &mut admission).await?;
        for anchor in anchors {
            if receipt_holder(&reads.placement, pending, anchor)? != owner.shard {
                continue;
            }
            if let Some(receipt) = receipt_at(core, &owner.head, request, anchor).await? {
                if found.replace(receipt).is_some() {
                    return Err(Anomaly::from_code(rtdb_tx::errors::RECEIPT_ROW,
                        "One adapter retry key is retained at two anchors"));
                }
            }
        }
    }
    Ok(found)
}

fn receipt_holder(
    placement: &crate::shard_placement::ShardPlacement,
    pending: &BTreeMap<Version, rtdb_value::cell::CellMask>,
    anchor: Place,
) -> Result<ShardId> {
    let cell = anchor.anchor_cell();
    if let Some((at, _)) = pending.iter().rev().find(|(_, moved)| moved.holds(cell)) {
        return Ok(placement.owner_at(cell, at.0 - 1)?.shard);
    }
    Ok(placement.owner(cell).shard)
}

#[cfg(test)]
#[test]
fn a_pending_merge_reads_its_receipt_from_the_giver_until_composition() {
    use crate::shard_placement::ShardPlacement;
    use rtdb_fold_persisted::history::PlacedRange;
    use rtdb_value::cell::CellMask;

    let start = 5u32;
    let anchor = Place::At(start.to_be_bytes());
    let range = [PlacedRange::Prefixes { start, end: Some(6) }];
    let giver = ShardId(1);
    let mut placement = ShardPlacement::default();
    placement.stream(giver, [7; 16], 5).unwrap();
    placement.place(&range, giver, 1, 10).unwrap();
    assert_eq!(receipt_holder(&placement, &BTreeMap::new(), anchor).unwrap(), giver);

    placement.place(&range, ShardId::HOME, 0, 20).unwrap();
    let pending = BTreeMap::from([(Version(20), CellMask::of(anchor.cells()))]);
    assert_eq!(receipt_holder(&placement, &pending, anchor).unwrap(), giver);
    assert_eq!(receipt_holder(&placement, &pending, Place::Home).unwrap(), ShardId::HOME);
    assert_eq!(receipt_holder(&placement, &BTreeMap::new(), anchor).unwrap(), ShardId::HOME);
}

async fn receipt_at(core: &dyn WriteStream, head: &HeadState, request: &GuardedWrite, anchor: Place) -> Result<Option<Receipt>> {
    let memory = Arc::clone(core.memory());
    let mut admission = Admission::read(&memory)?;
    let state = crate::write::receipt::placed_state(head.clone(), memory)
        .with_adapter_receipt_retention(core.receipt_retention());
    let key = TransactState::anchored_receipt_read_key(&request.key, request.receipt_namespace(None), anchor);
    read_until(state.head(), &core.buffers(), &mut admission, BTreeSet::from([key]),
        |reads| state.retry_receipt_at(reads, request, None, anchor)).await.map(|(receipt, _)| receipt)
}

fn anchor_typed(core: &dyn WriteStream, mut transact: GuardedWrite) -> Result<GuardedWrite> {
    let Some((_, submit)) = transact.adapter_submit() else { return Ok(transact) };
    if submit.sweep_entries().is_some() {
        return Ok(transact);
    }
    let head = core.durable_head();
    let reach = rtdb_tx::typed::spread::reach(head.snapshot(), submit);
    if reach.is_home() {
        return Ok(transact);
    }
    transact.anchor = reach.anchor(head.meta.shard_placement()).ok_or_else(crate::owner::writer::typed_global_mixed)?;
    Ok(transact)
}

impl Sharded {
    /// An ordinary or admitted transaction on a database of shards: the authenticated caller's visibility travels in
    /// `request` to the shard writer, whose decision, and a cross-shard coordinator's reads of every other shard, refuse a row
    /// it hides (SHARD-v2 §4). An erase by unit is acknowledged only once its ledger entry is written and its family-resolution
    /// due is armed from it (SHARD-v2 R5c), as the unsharded path does before it answers.
    ///
    /// A hold erase takes this same path (§2.10-H.2.1): its coordinator runs the hold instance inside its turn, a retry is answered
    /// from the receipt there (H.2.8), and the front rests no lane for it.
    async fn order_ordinary(&mut self, stream: &mut dyn WriteStream, request: ShardRequest, reply: WriterReply<Receipt>) {
        if !request.transact().uses_erasure() {
            return self.dispatch(request, Reply::Receipt(reply));
        }
        let answered = self.order_shard_request(request).await;
        let result = match answered {
            Ok(receipt) if receipt.erasure.is_some() => self.settle_erase(stream, receipt).await,
            other => other,
        };
        drop(reply.send(result));
    }

    async fn order_shard_request(&mut self, request: ShardRequest) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.dispatch(request, Reply::Receipt(reply));
        answer.await.map_err(|_| rtdb_writer::writer::pipeline_closed())?
    }

    /// Routes a queued write of a database of more than one shard to the queues of its shard writers, each running as its
    /// own task and answering for itself (SHARD-v1 §3): a scoped write is refused, a serving write is checked against its
    /// grant at home's writer epoch, and a typed submit runs under its epoch with the seal it asked for.
    async fn order_write(&mut self, stream: &mut dyn WriteStream, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin) {
        match origin {
            Origin::Scoped(_, reply) => {
                let _ = reply.send(Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                    "A database of shards runs no scoped transaction in stage 1")));
            }
            Origin::Local(reply) => self.order_ordinary(stream, ShardRequest::Plain(request), reply).await,
            Origin::Admitted { visibility, namespace, reply } => {
                let request = match namespace {
                    Some(namespace) => ShardRequest::native(request, visibility, namespace),
                    None => ShardRequest::admitted(request, visibility),
                };
                self.order_ordinary(stream, request, reply).await;
            }
            Origin::Serving { epoch, expiry, reply } => {
                match stream.require_grant(self.home().home_epoch().0, epoch, expiry, rtdb_writer::writer::granted_kind(&request, false)).await {
                    Ok(()) if request.hold_units().is_some() =>
                        self.order_ordinary(stream, ShardRequest::Granted { transact: request, expiry }, reply).await,
                    Ok(()) => self.dispatch(ShardRequest::Granted { transact: request, expiry }, Reply::Receipt(reply)),
                    Err(error) => drop(reply.send(Err(error))),
                }
            }
            Origin::Typed { epoch, grant, seal, reply, .. } => {
                let settles_hold = request.hold_units().is_some();
                let request = match shard_adapter(self, stream, epoch, request, grant).await {
                    Ok(AdapterOrder::Fresh(request)) => request,
                    Ok(AdapterOrder::Retained(receipt)) => {
                        let result = async {
                            let receipt = if settles_hold && receipt.erasure.is_some() {
                                self.settle_erase(stream, receipt).await?
                            } else {
                                receipt
                            };
                            if seal == rtdb_typed::submit::SubmitSeal::Exact {
                                self.exact(stream, receipt).await
                            } else {
                                Ok((receipt, None))
                            }
                        }.await;
                        return drop(reply.send(result));
                    }
                    Err(error) => return drop(reply.send(Err(error))),
                };
                // A hold erase is coordinated as any erase (§2.10-H.2.1) and acknowledged once its entry is written and its mark passed
                // it (K8), as before the switch.
                if request.transact().hold_units().is_some() {
                    let receipt = match self.order_shard_request(request).await {
                        Ok(receipt) if receipt.erasure.is_some() => self.settle_erase(stream, receipt).await,
                        other => other,
                    };
                    let result = match receipt {
                        Ok(receipt) if seal == rtdb_typed::submit::SubmitSeal::Exact => self.exact(stream, receipt).await,
                        Ok(receipt) => Ok((receipt, None)),
                        Err(error) => Err(error),
                    };
                    return drop(reply.send(result));
                }
                let counter_home = request.transact().adapter_submit()
                    .filter(|(_, submit)| submit.has_owner_counter_effects()).map(|_| Arc::clone(self.home()));
                let (receipt, answer) = oneshot::channel();
                self.dispatch(request, Reply::Receipt(receipt));
                let answer = async move {
                    let receipt = answer.await.unwrap_or_else(|_| Err(rtdb_writer::writer::pipeline_closed()))?;
                    if let Some(home) = counter_home {
                        home.publish_owner_counter_advance(&receipt).await?;
                    }
                    Ok(receipt)
                };
                match seal {
                    rtdb_typed::submit::SubmitSeal::ReceiptOnly => {
                        drop(tokio::spawn(async move { drop(reply.send(answer.await.map(|receipt| (receipt, None)))) }));
                    }
                    rtdb_typed::submit::SubmitSeal::Exact => {
                        // The actor does not wait for the answer: the submit is queued at its lane and the actor returns, so
                        // concurrent Exact submits group at the lane. The task follows durability, then hands the receipt
                        // back to the actor, which seals it (`shard_seal`) and answers.
                        let seal_jobs = seal_jobs.clone();
                        drop(tokio::spawn(async move {
                            match answer.await {
                                Ok(receipt) => {
                                    if let Err(closed) = seal_jobs.send((receipt, reply)) {
                                        let (_, reply) = closed.0;
                                        drop(reply.send(Err(no_writer())));
                                    }
                                }
                                Err(error) => drop(reply.send(Err(error))),
                            }
                        }));
                    }
                }
            }
        }
    }
}
