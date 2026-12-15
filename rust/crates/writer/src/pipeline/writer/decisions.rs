//! Owns write admission and selects the decision at the writer predecessor.

use super::*;
use rtdb_lineage::{lineage::hold_fence::FencePhase, lineage::hold_fence::HoldFence};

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
        if self.database.seat.phase.prefix().is_none() {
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
        if self.database.seat.phase.parking() {
            return Err(Anomaly::from_code(crate::errors::PARKING,
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.phase.prefix().is_none() {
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
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.witness().await?;
        let census_moment = self.database.census_moment_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let family_mask_read = self.database.family_hold_mask_read();
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::OPEN)?;
        let kernel = Request::Resolve(resolution.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let masks = head.snapshot().lineage_erasures().for_family_resolution_reads();
        let head = head.with_lineage_erasures(Arc::new(masks));
        let frame = grant.frame().with_census_moment(census_moment.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            &kernel,
            context,
            None,
        ).await?;
        let (key, _) = resolution.retry();
        match stage_ordered(writer, decision, grant, authority, stream, family_mask_read)?.holding(admission) {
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
        if let Some(receipt) = self.database.retry_transaction(request, order, basis).await? {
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
        self.decide_fresh_gated(request, order, claims, prefetched, basis, None).await
    }

    /// Decides a fresh order; with the firing gate's definite verdict `firing`, the typed Submit is decided as that
    /// recorded refusal and no arm is judged.
    pub(super) async fn decide_fresh_gated(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, basis: Option<SpeculativeGeneration>,
        firing: Option<&rtdb_tx::transact::FiringRefusal>,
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
        let head = self.database.seat.phase.writer().map(|writer| writer.pipeline.meta())
            .unwrap_or_else(|| self.database.durable_transactions().head().meta.as_ref());
        let write = if write.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
            self.database.authorize_fence_writes(write, head).await?
        } else {
            write
        };
        let write = if write.fence_premises().is_some_and(|premises| !premises.claims.is_empty()) {
            let head = self.database.seat.phase.writer().map(|writer| writer.pipeline.meta())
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
            .with_answer_replays(&answer_replays).with_firing_refusal(firing);
        if request.validates_only() {
            let now = match witnessed {
                Some(time) => time.lower(),
                None if request.window.not_before.is_some() || request.window.not_after.is_some() => self.database.keeper_time().await?.lower(),
                None => self.database.durable_transactions().cut().system_time,
            };
            let mut validating = match self.database.seat.phase.serving() {
                Some(_) => None,
                None => Some(self.database.write_view().new_pipeline()?),
            };
            let pipeline = match validating.as_mut() {
                Some(pipeline) => pipeline,
                None => &mut self.database.seat.phase.writer_mut().ok_or_else(no_writer)?.pipeline,
            };
            // A validation answers at the durable head and takes no position.
            let (head, keys) = pipeline.read_keys_for(&kernel, scope)?;
            let reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
            let frame = witnessed.map_or(Frame::at(Version(0)), |time| Frame::at(Version(0))
                .with_witnessed_lower(time.lower()).with_census_moment(time.upper()));
            let context = rtdb_tx::decide::DecisionContext::for_write(frame, now, write_ctx);
            return match resolve_reads(
                pipeline,
                head,
                &buffers,
                reads,
                &mut admission,
                Some(&answer_replays),
                None,
                &kernel,
                context,
                None,
            ).await? {
                SpeculationDecision::Answer(receipt) => Ok(Planned::Answer(receipt)),
                SpeculationDecision::NotYet { retry_after } => Err(rtdb_tx::time_window::window_pending(retry_after)),
                SpeculationDecision::Append(_) | SpeculationDecision::NeedReads(_) | SpeculationDecision::Publication(_) => {
                    Err(order_error("Validation produced a log decision"))
                }
            };
        }
        let witnessed = witnessed.ok_or_else(no_writer)?;
        let now = witnessed.lower();
        let writer_epoch = self.database.authority()?;
        let census_moment = if let Some(cutoff) = request.publication_live_until() {
            let at = self.database.publication_decision_time(witnessed.upper()).await?;
            self.database.require_live_publication_time(at, cutoff).await?;
            at
        } else if request.has_generation_lease() {
            self.database.publication_decision_time(witnessed.upper()).await?
        } else {
            self.database.census_moment_at(witnessed.upper()).await?
        };
        let checked = self.database.check_local_turn(request, self.database.reservation_now().max(now))?;
        let stream = self.database.state().stream;
        let family_mask_read = self.database.family_hold_mask_read();
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?;
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let prefetched = prefetched.filter(|_| scope.is_none());
        let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
        let context = rtdb_tx::decide::DecisionContext::for_write(
            grant.frame().with_witnessed_lower(witnessed.lower()).with_census_moment(census_moment), now,
            write_ctx.with_counter_epoch(writer_epoch.epoch));
        let decision = resolve_reads(
            &writer.pipeline,
            head,
            &buffers,
            reads,
            &mut admission,
            Some(&answer_replays),
            checked.as_ref(),
            &kernel,
            context,
            None,
        ).await?;
        let mut planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read)?.holding(admission);
        if let Planned::Append(write) = &mut planned {
            write.reaction_edits = reaction_edits;
            if reaction_edits {
                write.reaction_receipts = Some(Arc::clone(writer.pipeline.meta().index()));
            }
        }
        if let Planned::Append(write) = &mut planned
            && let Some(ticket) = request.ticket()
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
        let mut group_census_moment = None;
        for (request, prefetched, order, basis) in requests {
            let decision = async {
                if let Some(receipt) = self.database.retry_transaction(request, order, basis).await? {
                    return Ok(Planned::Answer(receipt));
                }
                closure.as_ref().map_err(Clone::clone)?;
                let authority = order.authority();
                let mut admission = self.database.write_view().admit(request)?;
                let writer_epoch = self.database.authority()?;
                let witnessed = self.database.write_view().write_witness(request).await?.ok_or_else(no_writer)?;
                let census_moment = match group_census_moment {
                    Some(time) => time,
                    None => {
                        let time = self.database.census_moment_at(witnessed.upper()).await?;
                        group_census_moment = Some(time);
                        time
                    }
                };
                let now = witnessed.lower();
                if self.database.authority()?.epoch != writer_epoch.epoch { return Err(no_writer()); }
                let checked = self.database.check_local_turn(request, self.database.reservation_now().max(now))?;
                let stream = self.database.state().stream;
                let admitted = self.database.erasure().admit_erase_ancestry(request).await?;
                let head = self.database.seat.phase.writer().ok_or_else(no_writer)?.pipeline.meta();
                let kernel = Request::Write(Box::new(self.database.with_local_fence_gate(admitted, head)?));
                let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
                let census_moment = census_moment.max(writer.pipeline.meta().census_fold().moment_time());
                let census_moment = census_moment.max(witnessed.upper());
                let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?;
                let (head, keys) = writer.pipeline.read_keys_for(&kernel, authority)?;
                let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
                let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
                let context = rtdb_tx::decide::DecisionContext::for_write(
                    grant.frame().with_witnessed_lower(witnessed.lower()).with_census_moment(census_moment),
                    now,
                    rtdb_tx::decide::WriteContext::new(features, claims, authority).with_visibility(order.visibility())
                        .with_answer_replays(&answer_replays).with_counter_epoch(writer_epoch.epoch),
                );
                let decision = resolve_reads(
                    &writer.pipeline,
                    head,
                    &buffers,
                    reads,
                    &mut admission,
                    Some(&answer_replays),
                    checked.as_ref(),
                    &kernel,
                    context,
                    None,
                ).await?;
                let planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read.clone())?;
                Ok(planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_prefetched(
    pipeline: &SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: &mut Admission,
    kernel: &Request,
    context: rtdb_tx::decide::DecisionContext<'_>,
    resident: Option<&HeadState>,
) -> Result<SpeculationDecision> {
    let reads = prefetch(&head, buffers, &keys, head.cut(), admission).await?;
    resolve_reads(pipeline, head, buffers, reads, admission, None, None, kernel, context, resident).await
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
    pipeline: &SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    mut reads: ReadSet,
    admission: &mut Admission,
    answer_replays: Option<&rtdb_tx::transact::answer_replay::AnswerReplays>,
    reservation: Option<&rtdb_typed::reservation::Check>,
    kernel: &Request,
    context: rtdb_tx::decide::DecisionContext<'_>,
    resident: Option<&HeadState>,
) -> Result<SpeculationDecision> {
    let cut = head.cut();
    loop {
        pipeline.settle_deadline_reads(&head, &mut reads, admission).await?;
        match pipeline.decide_kernel(kernel, &reads, context, resident, admission.staging_room())? {
            SpeculationDecision::NeedReads(more) => {
                if let Some(replays) = answer_replays { replays.read_at(&head, buffers, admission).await?; }
                reads.merge(prefetch(&head, buffers, &more, cut, admission).await?)?;
            }
            SpeculationDecision::Append(candidate) => {
                if let Some(check) = reservation {
                    order_local_candidate(&candidate, check, &reads, &head, buffers).await?;
                }
                admission.hold_staged(candidate.write().retained_batch_bytes())?;
                return Ok(SpeculationDecision::Append(candidate));
            }
            decided => return Ok(decided),
        }
    }
}

/// A held candidate is decided over the same read set as its effects, before taking its position.
async fn order_local_candidate(
    candidate: &UnpublishedDecision, check: &rtdb_typed::reservation::Check, reads: &ReadSet, base: &HeadState,
    buffers: &BufferPool,
) -> Result<()> {
    if check.lapse.is_some_and(|lapse| candidate.cut().system_time >= lapse) {
        return Err(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
    }
    if check.rivals.is_empty() { return Ok(()); }
    let at = candidate.cut().basis.position();
    let write = candidate.write();
    let changes = rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?;
    let probes = check.occupancy_probes(write.index());
    let mut occupied = BTreeSet::new();
    if !probes.is_empty() {
        let tables = probes.iter().map(|probe| probe.table).collect::<BTreeSet<_>>();
        let tables = tables.into_iter().cloned().collect::<Vec<_>>();
        let cut = base.cut();
        let open = rtdb_fold_persisted::read::open(base, cut, &tables).await?;
        for probe in probes {
            let mut retained = false;
            rtdb_fold_persisted::index::visit_occupancy_runs(
                open.snapshot(), buffers, probe.table, &probe.range(), cut.basis.position(), buffers.read_memory(),
                |entries| {
                    retained |= rtdb_index::occupancy::has_retained(entries, probe.generation)?;
                    Ok(())
                },
            ).await?;
            if retained { occupied.insert(probe); }
        }
    }
    if let Some(until) = check.defer_with_occupancy(&changes, write.index(), &occupied) {
        return Err(rtdb_tx::transact::reservation_deferred(until));
    }
    Ok(())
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
        let mut resolved = loop {
            match Box::pin(self.resolve_serial_transaction(request, order, basis)).await {
                Ok(resolved) => break resolved,
                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => return Err(error),
                Err(error) => {
                    Box::pin(self.writes().recover_after_failure()).await;
                    if error.is(&Kind::Conflict(ConflictKind::ReadFenceAdvanced)) && attempts < 3 {
                        attempts += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        };
        if resolved.receipt.replayed {
            // An exact retry discloses the admission its original decision committed, read from that entry before
            // projection can move the basis off it.
            resolved.receipt = self.write_view().disclose_admission(resolved.receipt).await?;
        }
        if !matches!(order, TransactionOrder::Granted { .. } | TransactionOrder::Typed { grant: Some(_), .. }) {
            resolved.receipt = self.write_view().project_receipt(resolved.receipt, order.authority()).await?.into_receipt();
        }
        Ok(resolved)
    }

    /// A granted transaction's scope: the grant's writer epoch, and, unless the transaction is a granted erasure
    /// ([`granted_kind`]), an unsuspended database. A suspension never blocks the right to erasure.
    pub(in crate::pipeline) async fn require_granted_scope(&self, request: &GuardedWrite, epoch: u64, erases: bool) -> Result<()> {
        self.require_scope_admitting(epoch, None, granted_kind(request, erases)?).await
    }

    /// Compares the receipt at the durable owner before admitting a fresh order.
    async fn retry_transaction(
        &self, request: &GuardedWrite, order: TransactionOrder<'_>, basis: Option<SpeculativeGeneration>,
    ) -> Result<Option<Receipt>> {
        use rtdb_tx::transact::RetryVerdict;
        match order {
            TransactionOrder::Maintenance(permit) => permit.check(self, request)?,
            _ => {
                if let Some((_, submit)) = request.adapter_submit() {
                    maintenance_authority::require_public_submit(submit)?;
                }
            }
        }
        let view = self.write_view();
        match view.retry_receipt(request, order.authority()).await? {
            Some(RetryVerdict::Replay(receipt)) => Ok(Some(receipt)),
            Some(RetryVerdict::KeyConflict(receipt)) => Err(view.retry_conflict(receipt, order.authority(), request).await),
            None => {
                self.require_speculative_basis(basis)?;
                self.require_fresh_transaction_order(request, order).await?;
                Ok(None)
            }
        }
    }

    async fn require_fresh_transaction_order(&self, request: &GuardedWrite, order: TransactionOrder<'_>) -> Result<()> {
        let (order, require_dedicated_turn) = match order {
            TransactionOrder::Maintenance(permit) => return permit.check(self, request),
            TransactionOrder::Typed { epoch, grant, scope, require_dedicated_turn } => {
                if let Some(scope) = scope {
                    self.require_scope_in_pool(scope.epoch, scope.pool.as_deref()).await.map_err(Anomaly::with_prior_use_unknown)?;
                }
                let order = match grant {
                    Some(grant) => TransactionOrder::Granted { epoch, expiry: grant.expiry, erases: grant.erases },
                    None => TransactionOrder::Bound { epoch },
                };
                (order, require_dedicated_turn)
            }
            order => (order, false),
        };
        if let TransactionOrder::Granted { epoch, expiry, erases } = order {
            self.require_granted_scope(request, epoch, erases).await.map_err(Anomaly::with_prior_use_unknown)?;
            self.require_grant_unexpired(expiry).map_err(Anomaly::with_prior_use_unknown)?;
        }
        if let TransactionOrder::Bound { epoch } = order {
            self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;
        }
        if require_dedicated_turn {
            self.require_dedicated_turn().map_err(Anomaly::with_prior_use_unknown)?;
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
        let refreshed = if request.validates_only() { self.refresh().await } else { self.refresh_for_write().await };
        refreshed.map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(receipt) = self.retry_transaction(request, order, basis).await? {
            return self.finish_transaction_replay(receipt).await;
        }
        if basis.is_some() && request.validates_only() {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A speculative basis requires a write decision"));
        }
        // G1 steps 3 and 4: every gated reaction arm is re-authorized against one observation before any arm is judged.
        let gated = self.gate_firing(request).await?;
        if let super::firing_sources::Gated::Refuse(firing) = &gated {
            // The recorded refusal commits no effect, so it holds nothing.
            return self.resolve_admitted_serial_transaction(request, order, basis, None, Some(firing)).await;
        }
        if let Some((fence, request, _capture)) = self.prepare_family_hold(request).await? {
            let result = Box::pin(self.resolve_admitted_serial_transaction(&request, order, basis, Some(&fence), None)).await;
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
        self.resolve_admitted_serial_transaction(request, order, basis, None, None).await
    }

    async fn resolve_admitted_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        basis: Option<SpeculativeGeneration>,
        hold: Option<&HoldFence>,
        firing: Option<&rtdb_tx::transact::FiringRefusal>,
    ) -> Result<SerialReceipt> {
        let scope = order.authority();
        let claims = verify_claims_in(
            self.options.database,
            self.tokens.as_ref(),
            request.claims(),
            scope.and_then(|authority| authority.labels),
        )
        .await;
        let planned = match self.writes().decide_fresh_gated(request, order, &claims, None, basis, firing).await {
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                // The re-decision is a new attempt: it dedupes and gates again, and never reuses a verdict.
                match self.retry_transaction(request, order, basis).await? {
                    Some(receipt) => Planned::Answer(receipt),
                    None => {
                        let regated = self.gate_firing(request).await?;
                        let firing = match &regated {
                            super::firing_sources::Gated::Refuse(firing) => Some(firing),
                            super::firing_sources::Gated::Judge => None,
                        };
                        self.writes().decide_fresh_gated(request, order, &claims, None, basis, firing).await?
                    }
                }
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
        // The firing gate's recorded refusal commits no effect, so it erases nothing however the Submit was written.
        let erases = request.uses_erasure() && firing.is_none();
        if erases {
            self.seat.phase.writer_mut().ok_or_else(no_writer)?.pipeline.next_generation();
        }
        let (_, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
        if erases {
            // H.19 G4: an N = 1 hold erase committed at v becomes the publication of v's mark by one CAS of its own Captured
            // instance, so the mask publishes under every-unit gating and the hold is never removed after publishing.
            if let Some(fence) = hold
                && self.state().transactions.owed_notice().is_some_and(|owed| owed.at().0 == receipt.basis.position())
            {
                fence.publish_hold(self.store.as_ref(), |phase| *phase == FencePhase::Captured, receipt.basis.position()).await?;
            }
            self.retire_staged_payload_keys().await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    #[tokio::test]
    async fn an_expired_reservation_leaves_the_published_prefix_and_footprints_intact() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(9, 9, "prefix")).await.unwrap();
        let rejected = put(1, 1, "rejected");
        let kernel = Request::Write(Box::new(rejected.clone()));
        let mut admission = database.write_view().admit(&rejected).unwrap();
        let stream = database.state().stream;
        let writer = database.seat.phase.writer().unwrap();
        let snapshot = writer.pipeline.decision_snapshot().unwrap();
        let next = writer.next;
        let witnessed = writer.keeper_time.witness().await.unwrap();
        let grant = writer.grant_witnessed(stream, &witnessed, witnessed.upper(), rtdb_tx::time_window::TimeWindow::OPEN).unwrap();
        let reservation = rtdb_typed::reservation::Check { lapse: Some(grant.time.assigned().unwrap()), ..Default::default() };
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, None).unwrap();
        let reads = prefetch(&head, &database.buffers, &keys, head.cut(), &mut admission).await.unwrap();
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_write(
            grant.frame().with_witnessed_lower(witnessed.lower()).with_census_moment(witnessed.upper()),
            witnessed.lower(),
            rtdb_tx::decide::WriteContext::new(FEATURES, &claims, None),
        );

        let refused = resolve_reads(
            &writer.pipeline, head, &database.buffers, reads, &mut admission, None, Some(&reservation), &kernel, context, None,
        ).await.err().expect("the reservation expires at the decision time");

        let expired = rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired);
        assert_eq!(refused.code, expired.code);
        assert_eq!(refused.message, expired.message);
        assert!(!writer.pipeline.is_deciding(&rejected.key, None));
        assert_eq!(writer.pipeline.decision_snapshot().unwrap().mark, snapshot.mark);
        assert_eq!(writer.next, next);
        drop(admission);

        let replacement = put(2, 2, "replacement");
        let Planned::Append(write) = database.writes().decide_one(&replacement, TransactionOrder::Local, &claims, None, None).await.unwrap()
        else { panic!("the fresh decision takes the available position") };
        let pipeline = &database.seat.phase.writer().unwrap().pipeline;
        let (footprints, effects) = pipeline.staged_since(snapshot.mark).unwrap();
        assert!(snapshot.is_live());
        assert_eq!(write.at, next);
        assert_eq!(footprints.len(), 1);
        assert_eq!(footprints[0].position(), grant.version.0);
        assert_eq!(effects.len(), 1);
    }

    #[tokio::test]
    async fn an_exact_retry_and_tx_status_disclose_the_admission_committed_at_the_receipts_position() {
        use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
        use rtdb_domain::{names::CellName, tenant::TenantSelector};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
            AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12).unwrap(),
            PermitOrigin::Configured { actor: TenantSelector::Local { realm: realm.clone(), subject: "writer".into() }, grant: [3; 32] },
        ).unwrap();
        let tag = rtdb_value::admission::ClientAdmissionTag::from_versioned(1, &[7, 0, 7]).unwrap();
        let request = put(4, 4, "admitted").with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance)).unwrap();
        let committed = database.apply_transaction(&request).await.unwrap();
        assert!(!committed.replayed);
        assert!(committed.admission.is_some());
        assert_eq!(committed.admission, request.write_admission);

        let retried = database.apply_transaction(&request).await.unwrap();
        assert!(retried.replayed);
        assert_eq!(retried.basis, committed.basis);
        assert_eq!(retried.admission, committed.admission, "the retry reads the committed entry");

        let status = database.writes().tx_status(&request.key).await.unwrap();
        assert_eq!(status.admission, committed.admission, "TxStatus reads the committed entry");

        let unadmitted = put(5, 5, "unadmitted");
        database.apply_transaction(&unadmitted).await.unwrap();
        assert_eq!(database.writes().tx_status(&unadmitted.key).await.unwrap().admission, None);
    }
}
