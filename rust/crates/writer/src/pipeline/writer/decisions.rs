//! Owns write admission and selects the decision at the writer predecessor.

use super::*;
use rtdb_unit_store::crypt::lineage::hold_fence::{FencePhase, HoldFence};

impl WriteView<'_> {
    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(in crate::pipeline) fn admit(&self, request: &GuardedWrite) -> Result<Admission> {
        self.database.require_admitted(transact_kind(request))?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?, Throttle::unless_erasing(request))
    }

    /// A family erase resolution is an erasure: a suspended database admits it, and an ordered park can resolve
    /// before it publishes its files.
    pub(super) fn admit_resolution(&self) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Erasure)?;
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        self.reserve_unpublished(std::iter::empty(), 0, Throttle::Never)
    }

    pub(super) fn reserve_unpublished<'a>(&self, tables: impl Iterator<Item = &'a TableRef>, bytes: u64, throttle: Throttle) -> Result<Admission> {
        let head = self.database.durable_transactions().head();
        let max_l0 = tables.map(|table| head.catalog().l0_count(table)).max().unwrap_or(0);
        match throttle {
            Throttle::Always => self.database.write_state.unpublished.admit(bytes, max_l0),
            Throttle::Never => self.database.write_state.unpublished.admit_erasing(bytes, max_l0),
        }
    }

    pub(super) fn require_available_for_admission(&self) -> Result<()> {
        if self.database.seat.parking {
            return Err(Anomaly::from_code(crate::errors::PARKING,
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        Ok(())
    }
}

impl Writes<'_> {
    /// Decides and commits this database's resolution of a family erase (`spec/erasure.allium`
    /// `MemberResolvesFamilyEraseInOrder`), answering the receipt of the one it committed before where it did. It holds
    /// no family closure first: holding the closure is what resolves.
    pub(in crate::pipeline) async fn apply_resolution(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        let result = Box::pin(self.apply_resolution_once(resolution)).await;
        if result.is_err() {
            Box::pin(self.recover_after_failure()).await;
        }
        result
    }

    async fn apply_resolution_once(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        let mut admission = self.database.write_view().admit_resolution()?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.witness().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let family_mask_read = self.database.family_hold_mask_read();
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, commit_ts, rtdb_tx::time_window::TimeWindow::OPEN)?;
        let kernel = Request::Resolve(resolution.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let (key, _) = resolution.retry();
        match plan(decision, authority, stream, writer.pipeline.newest_staged(), family_mask_read)?.holding(admission) {
            Planned::Answer(receipt) => Ok(receipt),
            Planned::Append(write) => {
                let position = stream.version(write.at)?.0;
                let (_, receipts) = self.commit_one(authority, write).await?;
                receipt_for(receipts, position, &key.key)
            }
        }
    }

    /// Decides `request` alone on the speculative head, from the reads its caller `prefetched` at a snapshot when it
    /// has them ([`first_reads`]).
    pub(in crate::pipeline) async fn decide_one(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, basis: Option<SpeculativeGeneration>,
    ) -> Result<Planned> {
        if let Some(receipt) = self.database.retry_transaction(request, order).await? {
            return Ok(Planned::Answer(receipt));
        }
        self.decide_fresh(request, order, claims, prefetched, basis).await
    }

    async fn decide_fresh(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, basis: Option<SpeculativeGeneration>,
    ) -> Result<Planned> {
        let scope = order.authority();
        self.database.require_speculative_basis(basis)?;
        if let Some(turn) = request.turn() {
            self.database.require_keyed_turn(turn)?;
        }
        if request.uses_erasure() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        let closure = self.database.erasure_work().hold_family_closure().await;
        self.database.require_speculative_basis(basis)?;
        closure?;
        request.admit_fresh_escrow_issue()?;
        if request.needs_fresh_revocations() && request.observed_revocations().is_none() {
            return Err(revocations::unavailable());
        }
        let mut admission = self.database.write_view().admit(request)?;
        let reaction_edits = request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits());
        if reaction_edits {
            if self.database.options.row_deadline_store.is_none() || self.database.db_log.seat().is_none() {
                return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
            }
            rtdb_typed::submit::reaction::require_read_scope(request.read_scope())?;
        }

        let buffers = Arc::clone(&self.database.buffers);
        let witnessed = self.database.write_view().write_witness(request).await?;
        let features = self.database.write_view().write_features();
        let write = self.database.erasure().admit_erase_ancestry(request).await?;
        let head = self.database.write_state.writer.as_ref().map(|writer| writer.pipeline.meta())
            .unwrap_or_else(|| self.database.durable_transactions().head().meta.as_ref());
        let write = self.database.authorize_escrow_issuer(write, head).await?;
        let write = if write.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
            self.database.authorize_fence_writes(write, head).await?
        } else {
            write
        };
        let write = if write.fence_premises().is_some_and(|premises| !premises.claims.is_empty()) {
            let head = self.database.write_state.writer.as_ref().map(|writer| writer.pipeline.meta())
                .unwrap_or_else(|| self.database.durable_transactions().head().meta.as_ref());
            self.database.with_local_fence_gate(write, head)?
        } else {
            write
        };
        if let Some((namespace, read_count)) = write.fence_read_count() {
            self.database.require_fence_drain_count(namespace, read_count)?;
        }
        let kernel = Request::Write(Box::new(write));
        let write_features = if scope.and_then(|authority| authority.labels).is_some() { SCOPED_FEATURES } else { features };
        let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
        let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope).with_visibility(order.visibility())
            .with_answer_replays(&answer_replays);
        if request.validates_only() {
            let now = match witnessed {
                Some(time) => time.lower(),
                None if request.window.not_before.is_some() || request.window.not_after.is_some() => self.database.keeper_time().await?.lower(),
                None => self.database.durable_transactions().cut().system_time,
            };
            let mut validating = match self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering) {
                Some(_) => None,
                None => Some(self.database.write_view().new_pipeline()?),
            };
            let pipeline = match validating.as_mut() {
                Some(pipeline) => pipeline,
                None => &mut self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline,
            };
            // A validation answers at the durable head and takes no position.
            let (head, keys) = pipeline.read_keys_for(&kernel, scope)?;
            let reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
            let frame = witnessed.map_or(Frame::at(Version(0)), |time| Frame::at(Version(0))
                .with_witnessed_lower(time.lower()).with_commit_ts(time.upper()));
            let context = rtdb_tx::decide::DecisionContext::for_write(frame, now, write_ctx);
            return match resolve_reads(
                pipeline,
                head,
                &buffers,
                reads,
                &mut admission,
                Some(&answer_replays),
                None,
                |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
            ).await? {
                Decision::Answer(receipt) => Ok(Planned::Answer(receipt)),
                Decision::NotYet { retry_after } => Err(rtdb_tx::decide::window_pending(retry_after)),
                Decision::Append { .. } | Decision::NeedReads(_) => Err(order_error("Validation allocated a log record")),
            };
        }
        let witnessed = witnessed.ok_or_else(no_writer)?;
        let now = witnessed.lower();
        let writer_epoch = self.database.authority()?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let checked = self.database.check_local_turn(request, self.database.reservation_now().max(now))?;
        let stream = self.database.state().stream;
        let family_mask_read = self.database.family_hold_mask_read();
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, commit_ts, rtdb_tx::time_window::TimeWindow::of(request))?;
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let prefetched = prefetched.filter(|_| scope.is_none());
        let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
        let context = rtdb_tx::decide::DecisionContext::for_write(
            grant.frame().with_witnessed_lower(witnessed.lower()).with_commit_ts(commit_ts), now,
            write_ctx.with_counter_epoch(writer_epoch.epoch));
        let decision = resolve_reads(
            &mut writer.pipeline,
            head,
            &buffers,
            reads,
            &mut admission,
            Some(&answer_replays),
            checked.as_ref(),
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let mut planned = plan(decision, writer_epoch, stream, writer.pipeline.newest_staged(), family_mask_read)?.holding(admission);
        if let Planned::Append(write) = &mut planned {
            write.reaction_edits = reaction_edits;
            if reaction_edits {
                write.reaction_receipts = Some(Arc::clone(writer.pipeline.meta().index()));
            }
        }
        if let Planned::Append(write) = &mut planned
            && let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref())
        {
            write.admit_before = Some(ticket.lapse());
            write.entry.record = Record::Reservation(ReservationRecord {
                sequence: ticket.sequence(), event: ReservationEvent::Ended,
            });
        }
        Ok(planned)
    }

    /// Decides `requests` in order on the speculative head, each from the reads its caller prefetched at a snapshot
    /// when it has them ([`first_reads`]).
    pub(super) async fn decide_group(
        &mut self,
        requests: Vec<(&GuardedWrite, Option<Prefetched>, TransactionOrder<'_>, Option<SpeculativeGeneration>)>,
        claims: &dyn ClaimVerifier,
    ) -> Vec<Result<Planned>> {
        let features = self.database.write_view().write_features();
        let buffers = Arc::clone(&self.database.buffers);
        let mut decisions = Vec::with_capacity(requests.len());
        let closure = self.database.erasure_work().hold_family_closure().await;
        let family_mask_read = self.database.family_hold_mask_read();
        let mut group_commit_time = None;
        for (request, prefetched, order, basis) in requests {
            let decision = async {
                if let Some(receipt) = self.database.retry_transaction(request, order).await? {
                    return Ok(Planned::Answer(receipt));
                }
                self.database.require_speculative_basis(basis)?;
                closure.as_ref().map_err(Clone::clone)?;
                let authority = order.authority();
                request.admit_fresh_escrow_issue()?;
                let mut admission = self.database.write_view().admit(request)?;
                let writer_epoch = self.database.authority()?;
                let witnessed = self.database.write_view().write_witness(request).await?.ok_or_else(no_writer)?;
                let commit_ts = match group_commit_time {
                    Some(time) => time,
                    None => {
                        let time = self.database.commit_time_at(witnessed.upper()).await?;
                        group_commit_time = Some(time);
                        time
                    }
                };
                let now = witnessed.lower();
                if self.database.authority()?.epoch != writer_epoch.epoch { return Err(no_writer()); }
                let stream = self.database.state().stream;
                let admitted = self.database.erasure().admit_erase_ancestry(request).await?;
                let head = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?.pipeline.meta();
                let kernel = Request::Write(Box::new(self.database.with_local_fence_gate(admitted, head)?));
                let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
                let commit_ts = commit_ts.max(writer.pipeline.meta().census_fold().moment_time());
                let commit_ts = commit_ts.max(witnessed.upper());
                let grant = writer.grant_witnessed(stream, &witnessed, commit_ts, rtdb_tx::time_window::TimeWindow::of(request))?;
                let (head, keys) = writer.pipeline.read_keys_for(&kernel, authority)?;
                let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
                let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
                let context = rtdb_tx::decide::DecisionContext::for_write(
                    grant.frame().with_witnessed_lower(witnessed.lower()).with_commit_ts(commit_ts),
                    now,
                    rtdb_tx::decide::WriteContext::new(features, claims, authority).with_visibility(order.visibility())
                        .with_answer_replays(&answer_replays).with_counter_epoch(writer_epoch.epoch),
                );
                let decision = resolve_reads(
                    &mut writer.pipeline,
                    head,
                    &buffers,
                    reads,
                    &mut admission,
                    Some(&answer_replays),
                    None,
                    |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
                ).await?;
                writer.took(stream, grant, &decision)?;
                let planned = plan(decision, writer_epoch, stream, writer.pipeline.newest_staged(), family_mask_read.clone())?;
                Ok(planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }
}

/// Prefetches the first-round keys of `request` within its admission and decides; a decision that names more keys prefetches them at the same cut and decides again (§2.5).
pub async fn resolve_rounds(
    pipeline: &mut SpeculativeHead,
    buffers: &Arc<BufferPool>,
    request: &GuardedWrite,
    authority: Option<WriteAuthority<'_>>,
    admission: &mut Admission,
    decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let head = pipeline.read_head(request)?;
    let keys = pipeline.read_keys(request, authority);
    resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await
}

pub async fn resolve_prefetched(
    pipeline: &mut SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: &mut Admission,
    decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let reads = prefetch(&head, buffers, &keys, head.cut(), admission).await?;
    resolve_reads(pipeline, head, buffers, reads, admission, None, None, decide).await
}

/// The first round of a write's reads at `head`, the writer's speculative head: the reads its caller prefetched at a
/// snapshot, brought forward by reading again only the keys the decisions staged since touched
/// ([`ReadSet::touched`], [`ReadSet::rebase`]) and any first-round key the snapshot did not read. Without a usable
/// snapshot read (none was prefetched, or the head is no longer the snapshot plus decisions staged on it) every key is
/// read at `head`. The prefetched reads move from their read admission to `admission`, the write's.
async fn first_reads(
    pipeline: &SpeculativeHead,
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    prefetched: Option<Prefetched>,
    admission: &mut Admission,
) -> Result<ReadSet> {
    let cut = head.cut();
    let Some(Prefetched { mark, mut reads, admission: snapshot_admission }) = prefetched else {
        return prefetch(head, buffers, &keys, cut, admission).await;
    };
    let Some((written, staged)) = pipeline.staged_since(mark) else {
        return prefetch(head, buffers, &keys, cut, admission).await;
    };
    let touched = reads.touched(mark.position, &written);
    admission.charge(reads.bytes() as u64)?;
    drop(snapshot_admission);
    let mut stale = reads.bring_forward(touched, &staged, cut, head.snapshot().lineage_erasures(), admission)?;
    stale.extend(keys.into_iter().filter(|key| !reads.contains(key)));
    let fresh = prefetch(head, buffers, &stale, cut, admission).await?;
    reads.rebase(cut, fresh)
}

/// Decides with `reads`, read at `head`; a decision that names more keys prefetches them at the same cut and decides
/// again (§2.5).
#[allow(clippy::too_many_arguments)]
async fn resolve_reads(
    pipeline: &mut SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    mut reads: ReadSet,
    admission: &mut Admission,
    answer_replays: Option<&rtdb_tx::transact::answer_replay::AnswerReplays>,
    reservation: Option<&rtdb_typed::reservation::Check>,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let cut = head.cut();
    loop {
        pipeline.settle_deadline_reads(&head, &mut reads, admission).await?;
        match pipeline.within_room(admission.staging_room(), |pipeline| decide(pipeline, &reads))? {
            Decision::NeedReads(more) => {
                if let Some(replays) = answer_replays { replays.read_at(&head, buffers, admission).await?; }
                reads.merge(prefetch(&head, buffers, &more, cut, admission).await?)?;
            }
            decided @ Decision::Append { position, .. } => {
                if let Some(check) = reservation {
                    let allowed = order_local_candidate(pipeline, position, check, &reads, &head, buffers).await;
                    if let Err(error) = allowed {
                        pipeline.discard_unpublished_from(position);
                        return Err(error);
                    }
                }
                admission.hold_staged(pipeline.newest_staged_bytes())?;
                return Ok(decided);
            }
            decided => return Ok(decided),
        }
    }
}

/// A held candidate is decided over the same read set as its effects, before taking its position.
async fn order_local_candidate(
    pipeline: &SpeculativeHead, position: u64, check: &rtdb_typed::reservation::Check, reads: &ReadSet, base: &HeadState,
    buffers: &BufferPool,
) -> Result<()> {
    if check.lapse.is_some_and(|lapse| pipeline.predecessor().system_time >= lapse) {
        return Err(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
    }
    if check.rivals.is_empty() { return Ok(()); }
    let Some((at, write)) = pipeline.newest_staged().filter(|(at, _)| *at == position) else {
        return Err(order_error("A reservation check requires the staged write at its decision version"));
    };
    let changes = rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?;
    let mut occupied = BTreeSet::new();
    for probe in check.occupancy_probes(write.index()) {
        let mut retained = false;
        rtdb_fold_persisted::index::visit_occupancy_runs(
            base.snapshot(), buffers, probe.table, &probe.range(), base.cut().basis.position(), buffers.read_memory(),
            |entries| {
                retained |= rtdb_index::occupancy::has_retained(entries, probe.generation)?;
                Ok(())
            },
        ).await?;
        if retained { occupied.insert(probe); }
    }
    if let Some(until) = check.defer_with_occupancy(&changes, write.index(), &occupied) {
        return Err(rtdb_tx::transact::reservation_deferred(until));
    }
    Ok(())
}

/// Decides at the proposed versions and time, and takes them if the decision appends.
#[allow(clippy::too_many_arguments)]
pub(in crate::pipeline) async fn resolve_at_next(
    writer: &mut Speculation,
    stream: FrameCoordinates,
    grant: super::super::sequencer::Grant,
    buffers: &Arc<BufferPool>,
    request: &GuardedWrite,
    authority: Option<WriteAuthority<'_>>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, Frame, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let decision = resolve_rounds(&mut writer.pipeline, buffers, request, authority, admission,
        |pipeline, reads| decide(pipeline, grant.frame(), reads)).await?;
    writer.took(stream, grant, &decision)?;
    Ok(decision)
}

impl WriterCore {
    /// Applies a transaction inside an operation that already owns this database.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn apply_transaction(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.apply_serial_transaction(request, TransactionOrder::Local, None).await.map(|resolved| resolved.receipt)
    }

    pub(in crate::pipeline) async fn apply_serial_transaction(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, basis: Option<SpeculativeGeneration>,
    ) -> Result<SerialReceipt> {
        let mut attempts = 0usize;
        let observation_epoch = request.observed_revocations().and_then(|_| self.authority().ok());
        let mut resolved = loop {
            match Box::pin(self.resolve_serial_transaction(request, order, basis)).await {
                Ok(resolved) => break resolved,
                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => return Err(error),
                Err(error) => {
                    Box::pin(self.writes().recover_after_failure()).await;
                    if let Some((epoch, observed)) = observation_epoch.zip(request.observed_revocations())
                        && self.authority().is_ok_and(|current| current.epoch == epoch.epoch)
                    {
                        // Settle an ambiguous append before inspecting its fold.
                        Box::pin(self.ingest_principal_revocations(epoch, observed)).await?;
                    }
                    if !request.needs_fresh_revocations() && error.is(&Kind::Conflict(ConflictKind::ReadFenceAdvanced)) && attempts < 3 {
                        attempts += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        };
        if !matches!(order, TransactionOrder::Granted { .. }) {
            resolved.receipt = self.write_view().project_receipt(resolved.receipt, order.authority()).await?;
        }
        Ok(resolved)
    }

    /// A granted transaction's scope: the grant's writer epoch, and, unless the transaction is a granted erasure
    /// ([`granted_kind`]), an unsuspended database. A suspension never blocks the right to erasure.
    pub(in crate::pipeline) async fn require_granted_scope(&self, request: &GuardedWrite, epoch: u64, erases: bool) -> Result<()> {
        self.require_scope_admitting(epoch, None, granted_kind(request, erases)).await
    }

    /// Compares the receipt at the durable owner before admitting a fresh order.
    pub(super) async fn retry_transaction(&self, request: &GuardedWrite, order: TransactionOrder<'_>) -> Result<Option<Receipt>> {
        let receipt = self.write_view().retry_receipt(request, order.authority()).await?;
        if receipt.is_none() {
            self.require_fresh_transaction_order(request, order).await?;
        }
        Ok(receipt)
    }

    async fn require_fresh_transaction_order(&self, request: &GuardedWrite, order: TransactionOrder<'_>) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry, erases } = order {
            self.require_granted_scope(request, epoch, erases).await.map_err(Anomaly::with_prior_use_unknown)?;
            self.require_grant_unexpired(expiry).map_err(Anomaly::with_prior_use_unknown)?;
        }
        if let TransactionOrder::Bound { epoch } = order {
            self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;
        }
        Ok(())
    }

    pub(super) fn require_grant_unexpired(&self, expiry: Timestamp) -> Result<()> {
        if Timestamp(self.options.wall.now().as_micros()) >= expiry {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision"));
        }
        Ok(())
    }

    async fn resolve_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>, basis: Option<SpeculativeGeneration>,
    ) -> Result<SerialReceipt> {
        self.require_speculative_basis(basis)?;
        if basis.is_some() && request.validates_only() {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A speculative basis requires a write decision"));
        }
        let refreshed = if request.validates_only() { self.refresh().await } else { self.refresh_for_write().await };
        self.require_speculative_basis(basis)?;
        refreshed?;
        if let Some(receipt) = self.retry_transaction(request, order).await? {
            return self.finish_transaction_replay(receipt).await;
        }
        if let Some((fence, request, _capture)) = self.prepare_family_hold(request).await? {
            let result = Box::pin(self.resolve_admitted_serial_transaction(&request, order, basis, Some(&fence))).await;
            if result.is_err() {
                self.writes().recover_writer().await.map_err(interrupted)?;
                // H.19 G4: a hold erase that landed leaves the entry it owes; its instance becomes the publication of that
                // mark before anything publishes it. One that did not land is removed below.
                if let Some(position) = self.state().transactions.owed_notice().map(|owed| owed.at().0) {
                    fence.publish_hold(self.store.as_ref(), |phase| *phase == FencePhase::Captured, position).await
                        .map_err(interrupted)?;
                }
                self.erasure_work().finish_owed_erasure().await.map_err(interrupted)?;
            }
            // Removes the hold instance where it did not become its publication; a no-op where it did.
            self.close_family_hold(&fence).await.map_err(interrupted)?;
            return result;
        }
        self.resolve_admitted_serial_transaction(request, order, basis, None).await
    }

    async fn resolve_admitted_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        basis: Option<SpeculativeGeneration>,
        hold: Option<&HoldFence>,
    ) -> Result<SerialReceipt> {
        let scope = order.authority();
        let claims = verify_claims_in(
            self.options.database,
            self.tokens.as_ref(),
            request.claims(),
            scope.and_then(|authority| authority.labels),
        )
        .await;
        let planned = match self.writes().decide_fresh(request, order, &claims, None, basis).await {
            Err(error) if !request.needs_fresh_revocations() && error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_one(request, order, &claims, None, basis).await?
            }
            planned => planned?,
        };
        let planned = match planned {
            Planned::Answer(receipt) if receipt.replayed => return self.finish_transaction_replay(receipt).await,
            planned => planned,
        };
        if let Err(error) = self.require_fresh_transaction_order(request, order).await {
            return Err(match planned {
                Planned::Answer(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        let write = match planned {
            Planned::Answer(receipt) => {
                if !receipt.replayed && let Some(observed) = request.observed_revocations() {
                    let epoch = self.authority()?;
                    let edit = self.durable_transactions().head().meta.principal_revocations().delta(observed)?;
                    if let Some(edit) = edit {
                        self.writes().append_trust_only(epoch, &edit).await?;
                    }
                }
                if matches!(&receipt.adapter, Some(rtdb_typed::submit::Evidence::Unrecorded(
                    rtdb_typed::submit::Refusal::DescendantBindingUnread { .. },
                ))) {
                    return Ok(SerialReceipt { receipt, new_position: None });
                }
                if !receipt.replayed && let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref()) {
                    if self.reservation_now() >= ticket.lapse() {
                        return Err(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
                    }
                    let writer = self.authority()?;
                    self.writes().append_control(writer, Record::Reservation(ReservationRecord {
                        sequence: ticket.sequence(), event: ReservationEvent::Ended,
                    })).await?;
                }
                if receipt.erasure.is_some() {
                    self.erasure_work().finish_owed_erasure().await?;
                }
                return Ok(SerialReceipt { receipt, new_position: None });
            }
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        if request.uses_erasure() {
            self.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline.next_generation();
        }
        let (_, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
        if request.uses_erasure() {
            // H.19 G4: an N = 1 hold erase committed at v becomes the publication of v's mark by one CAS of its own Captured
            // instance, so the mask publishes under every-unit gating and the hold is never removed after publishing.
            if let Some(fence) = hold
                && self.state().transactions.owed_notice().is_some_and(|owed| owed.at().0 == receipt.basis.position())
            {
                fence.publish_hold(self.store.as_ref(), |phase| *phase == FencePhase::Captured, receipt.basis.position()).await?;
            }
            self.discard_stages_closed_at(receipt.basis.position()).await?;
            self.erasure().write_owed_ledger_entry(receipt.basis.position()).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.erasure_work().refresh_ledgers().await?;
            self.publish_exact_mirror();
            self.erasure().report_due().await;
        }
        Ok(SerialReceipt { new_position: Some(receipt.basis.position()), receipt })
    }

    async fn finish_transaction_replay(&mut self, receipt: Receipt) -> Result<SerialReceipt> {
        if receipt.erasure.is_some() {
            self.erasure_work().finish_owed_erasure().await.map_err(Anomaly::with_prior_use_unknown)?;
        }
        Ok(SerialReceipt { receipt, new_position: None })
    }
}

pub(in crate::pipeline) struct SerialReceipt {
    pub(in crate::pipeline) receipt: Receipt,
    pub(super) new_position: Option<u64>,
}
