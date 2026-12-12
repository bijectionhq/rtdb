//! Owns write admission and selects the decision at the writer predecessor.

use super::*;

impl WriteView<'_> {
    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(in crate::multi) fn admit(&self, request: &GuardedWrite) -> Result<Admission> {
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
    pub(in crate::multi) async fn apply_resolution(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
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
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let family_mask_read = self.database.family_hold_mask_read();
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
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
    pub(in crate::multi) async fn decide_one(
        &mut self,
        request: &GuardedWrite,
        scope: Option<ScopedTransact<'_>>,
        visibility: Option<&DecisionVisibility>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, basis: Option<SpeculativeGeneration>,
    ) -> Result<Planned> {
        self.database.require_speculative_basis(basis)?;
        if let Some(turn) = request.turn() {
            self.database.require_current_turn(turn)?;
        }
        if basis.is_none() && let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {
            return Ok(Planned::Answer(receipt));
        }
        if request.uses_erasure() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        let closure = self.database.erasure_work().hold_family_closure().await;
        self.database.require_speculative_basis(basis)?;
        closure?;
        if basis.is_some() && let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {
            return Ok(Planned::Answer(receipt));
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
        let write = if write.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
            let head = self.database.write_state.writer.as_ref().map(|writer| writer.pipeline.meta())
                .unwrap_or_else(|| self.database.durable_transactions().head().meta.as_ref());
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
        let write_features = if scope.is_some() { SCOPED_FEATURES } else { features };
        let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
        let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope).with_visibility(visibility)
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
            let context = rtdb_tx::decide::DecisionContext::for_write(Frame::at(Version(0)), now, write_ctx);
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
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let prefetched = prefetched.filter(|_| scope.is_none());
        let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
        let context = rtdb_tx::decide::DecisionContext::for_write(grant.frame().with_commit_ts(commit_ts), now, write_ctx);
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
            write.entry.record = Record::Shard(ShardRecord::Reservation {
                sequence: ticket.sequence(), event: ReservationEvent::Ended,
            });
        }
        Ok(planned)
    }

    /// Decides `requests` in order on the speculative head, each from the reads its caller prefetched at a snapshot
    /// when it has them ([`first_reads`]).
    pub(super) async fn decide_group(
        &mut self,
        requests: Vec<(GuardedWrite, Option<Prefetched>, Option<DecisionVisibility>, Option<SpeculativeGeneration>)>,
        claims: &dyn ClaimVerifier,
    ) -> Vec<Result<Planned>> {
        let features = self.database.write_view().write_features();
        let buffers = Arc::clone(&self.database.buffers);
        let mut decisions = Vec::with_capacity(requests.len());
        let closure = match self.database.require_family_hold_admission().await {
            Ok(()) => self.database.erasure_work().hold_family_closure().await,
            Err(error) => Err(error),
        };
        let family_mask_read = self.database.family_hold_mask_read();
        let mut group_commit_time = None;
        for (request, prefetched, visibility, basis) in requests {
            let request = &request;
            let decision = async {
                self.database.require_speculative_basis(basis)?;
                closure.as_ref().map_err(Clone::clone)?;
                if let Some(receipt) = self.database.write_view().retry_receipt(request, None).await? {
                    return Ok(Planned::Answer(receipt));
                }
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
                let head = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?.pipeline.meta();
                let kernel = Request::Write(Box::new(self.database.with_local_fence_gate(request.clone(), head)?));
                let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
                let commit_ts = commit_ts.max(writer.pipeline.meta().census_fold().moment_time());
                let commit_ts = commit_ts.max(witnessed.upper());
                let grant = writer.grant_witnessed(stream, &witnessed)?;
                let (head, keys) = writer.pipeline.read_keys_for(&kernel, None)?;
                let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
                let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
                let context = rtdb_tx::decide::DecisionContext::for_write(
                    grant.frame().with_commit_ts(commit_ts),
                    now,
                    rtdb_tx::decide::WriteContext::new(features, claims, None).with_visibility(visibility.as_ref())
                        .with_answer_replays(&answer_replays),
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
                plan(decision, writer_epoch, stream, writer.pipeline.newest_staged(), family_mask_read).map(|planned| planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }
}
