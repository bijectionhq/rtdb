use super::*;

impl ReplicationDriver {
    /// Whether the leader may resolve its next source record at `now`.
    pub(super) fn ready_source(&self) -> bool {
        let serving_source_ready = self.default_erasure.is_none()
            && self
                .serving
                .as_ref()
                .is_none_or(NativeServing::source_ready);
        !self.waiting_for_checkpoint()
            && self.placed_slot.is_none()
            && serving_source_ready
            && self.leader.as_ref().is_some_and(|leader| {
                leader.ready_source()
                    && (self.pending_block.is_none()
                        || !matches!(
                            leader.waiting_strict_source,
                            Some(StrictSource::DeferredFlush(_) | StrictSource::Interactive(_))
                        ))
                    && (!matches!(
                        leader.waiting_strict_source,
                        Some(StrictSource::Interactive(_))
                    ) || !self
                        .serving
                        .as_ref()
                        .is_some_and(NativeServing::main_write_pending))
            })
    }
    pub(super) async fn source_polled(
        &mut self,
        tail: PartitionReplay,
        head: Result<Option<ReplayHead>>,
    ) -> Result<()> {
        let Some(leader) = &mut self.leader else {
            return Ok(());
        };
        leader.source_poll = None;
        leader.source_tail = Some(tail);
        leader.source_head = head?;
        self.flush_if_due().await
    }

    /// Resolves the rest of the source batch, a record at a time, while the leader may resolve and the next record is
    /// already durable and within the batch. A record whose resolution is in flight ends this call; its completion
    /// continues the batch. The batch ends where the leader stops.
    pub(super) async fn continue_source_batch(&mut self) -> Result<()> {
        loop {
            let Some(leader) = &mut self.leader else {
                return Ok(());
            };
            if leader.resolution.is_some() {
                return Ok(());
            }
            let Some(end) = leader.source_batch_end else {
                return Ok(());
            };
            if leader.source_head.is_none() && leader.waiting_strict_source.is_none() {
                if let Some(polled) = leader
                    .source_poll
                    .as_mut()
                    .and_then(futures::FutureExt::now_or_never)
                {
                    let (tail, head) = polled;
                    self.source_polled(tail, head).await?;
                }
            }
            self.prepare_turn().await?;
            let ready = self.ready_source();
            let Some(leader) = &mut self.leader else {
                return Ok(());
            };
            let next = leader
                .source_head
                .map(|head| self.logs.source_position(head.metadata))
                .transpose()?;
            let within = next.is_some_and(|position| position <= end);
            if !ready || !within || leader.waiting_strict_source.is_some() {
                leader.source_batch_end = None;
                return Ok(());
            }
            self.resolve_next_source().await?;
        }
    }

    pub(super) async fn resolution_finished(
        &mut self,
        resolver: TxResolver,
        result: Result<Arc<ResolvedTx>>,
    ) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let mut resolution = leader
            .resolution
            .take()
            .ok_or_else(|| invalid("Resolved transaction has no in-flight owner"))?;
        let external = resolution.completion.0.is_some();
        leader.resolver = Some(resolver);
        match result {
            Ok(resolved) => {
                let interactive = resolution
                    .interactive
                    .take()
                    .map(|slot| {
                        Arc::try_unwrap(slot)
                            .ok()
                            .and_then(OnceLock::into_inner)
                            .ok_or_else(|| {
                                invalid("Interactive resolution lost its publication owner")
                            })
                    })
                    .transpose()?;
                self.enqueue_resolved_with_preparation(
                    resolved,
                    resolution.completion.0.take(),
                    resolution.direct_admission,
                    interactive,
                )
                .await?
            }
            Err(error) => {
                if let Some(sender) = resolution.completion.0.take() {
                    let _ = sender.send(Err(error.clone()));
                }
                if !external || !error.is_caller_error() {
                    return Err(error);
                }
            }
        }
        // Records read back meanwhile stay held while the next record of the batch resolves.
        self.continue_source_batch().await?;
        let Some(leader) = self.leader.as_mut() else {
            return Ok(());
        };
        if leader.resolution.is_some() {
            return Ok(());
        }
        let held = std::mem::take(&mut leader.held);
        leader.held_bytes = 0;
        for record in held {
            self.apply_admitted(record).await?;
        }
        let previous = self.installed;
        self.update_installed_prefix()?;
        if self.installed != previous {
            self.publish_status(self.role());
        }
        Ok(())
    }
    pub(super) async fn resolve_next_source(&mut self) -> Result<()> {
        #[cfg(feature = "checkpoint-bench")]
        let started = write_path_trace::start(&self.resolve.database);
        let deferred_checkpoint = self.has_deferred_checkpoint();
        let checkpoint_pending = self.pending_block.is_some();
        let serving_pending = self
            .serving
            .as_ref()
            .is_some_and(NativeServing::main_write_pending);
        let permits_interactive = self.prepares_local_interactive();
        let Some(leader) = &mut self.leader else {
            return Ok(());
        };
        let deferred = if leader.waiting_strict_source.is_some() {
            if !leader.ready_source() {
                return Ok(());
            }
            let source = leader
                .waiting_strict_source
                .take()
                .expect("checked for a waiting strict source");
            match source {
                StrictSource::Physical { record, decode } => Some((record, Some(decode))),
                StrictSource::DeferredFlush(position) => {
                    leader.resolver_mut()?.advance_source(position)?;
                    return self.cut().await;
                }
                StrictSource::Transaction(source) | StrictSource::Interactive(source) => {
                    return self.admit_source(source);
                }
                StrictSource::Serving { position, request } => {
                    return self.admit_serving_source(position, Ok(request)).await;
                }
                StrictSource::Compaction {
                    position,
                    log_time,
                    message,
                    _decode_charge,
                } => {
                    return self
                        .admit_fact_compaction(position, log_time, message)
                        .await;
                }
            }
        } else {
            None
        };
        let (record, decode_reservation) = if let Some(deferred) = deferred {
            deferred
        } else if let Some(head) = leader.source_head {
            let tail = leader
                .source_tail
                .as_mut()
                .ok_or_else(|| invalid("Prepared source head has no tail"))?;
            let local = if self.logs.uses_volatile_intake() {
                tail.read_local_attachment(head)?
            } else {
                None
            };
            let record = if let Some(local) = local {
                (local, None)
            } else {
                let Some(record) = read_replay_head(
                    tail,
                    head,
                    &self.resolve.memory,
                    source_decode_bound,
                    &self.cancellation,
                )
                .await?
                else {
                    return Ok(());
                };
                (record.raw, Some(record.decode_reservation))
            };
            leader.source_head = None;
            record
        } else {
            return Ok(());
        };
        let metadata = record.metadata;
        let position = self.logs.source_position(metadata)?;
        #[cfg(feature = "checkpoint-bench")]
        write_path_trace::record(&self.resolve.database, position.0, "source_read", started);
        if let Some(attachment) = record.local_attachment.as_ref() {
            if record.payload.as_ref() != crate::logs::LOCAL_INTERACTIVE_MARKER
                || !permits_interactive
            {
                return Err(invalid(
                    "An interactive attachment requires the standalone single journal",
                ));
            }
            let request = attachment
                .get::<SourceTransaction>()
                .and_then(SourceTransaction::clone_local_interactive)
                .ok_or_else(|| invalid("An interactive attachment has no staged transaction"))?;
            if position <= leader.resolver()?.source_position() {
                return Err(invalid("Source reader did not advance"));
            }
            let work = SourceWork::Resolve(request, None);
            let source = SourceInput {
                position,
                log_time: metadata.timestamp,
                work,
                placement: None,
                _decode_charge: None,
            };
            if checkpoint_pending || serving_pending || !leader.drained_for_strict_source() {
                leader.waiting_strict_source = Some(StrictSource::Interactive(source));
                return Ok(());
            }
            return self.admit_source(source);
        }
        if record.payload.as_ref() == crate::logs::LOCAL_INTERACTIVE_MARKER {
            return Err(invalid(
                "An interactive intake marker lost its local attachment",
            ));
        }
        let decode_charge = match decode_reservation {
            Some(reservation) => reservation,
            None => self
                .resolve
                .memory
                .reserve(source_decode_bound(record.payload.len())?)?,
        };
        let message = SourceMessage::decode_bytes(record.payload.clone())?;
        if self
            .serving
            .as_ref()
            .is_some_and(NativeServing::main_write_pending)
            && matches!(
                &message,
                Some(SourceMessage::Protobuf(
                    SourceBody::Tx(_)
                        | SourceBody::AttachDatabase(_)
                        | SourceBody::DetachDatabase(_)
                ))
            )
        {
            leader.waiting_strict_source = Some(StrictSource::Physical {
                record,
                decode: decode_charge,
            });
            return Ok(());
        }
        let payload = record.payload;
        let durable = self.partition.snapshot();
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        if position <= leader.resolver()?.source_position() {
            return Err(invalid("Source reader did not advance"));
        }
        let block = durable.block_index();
        let resolved = match message {
            Some(message @ SourceMessage::Protobuf(SourceBody::Tx(_))) => {
                if self.config.external_source {
                    return Err(Anomaly::incorrect(
                        "xtdb/external-source-transaction",
                        "Client transactions are disabled for an external-source database",
                    ));
                }
                let direct = SourceTransaction::direct_placed_message(&message)?;
                let work = if self.config.skipped_transactions.contains(&position) {
                    SourceWork::Skip(message)
                } else {
                    let operations = match &message {
                        SourceMessage::Protobuf(SourceBody::Tx(tx)) => tx.tx_ops.clone(),
                        _ => None,
                    };
                    SourceWork::Resolve(
                        SourceTransaction::decode(&message, &self.resolve.memory)?,
                        operations,
                    )
                };
                let original = match &work {
                    SourceWork::Resolve(request, _) => request.placed_attempt(position)?,
                    SourceWork::Skip(message) => {
                        SourceTransaction::skipped_attempt(message, position)?
                    }
                    SourceWork::Fence => unreachable!("only recovery constructs a placed fence"),
                };
                let placement = original.map(|attempt| {
                    let admission = PlacedReservation::new(attempt, metadata.timestamp, &payload);
                    if direct {
                        SourcePlacement::Direct(admission)
                    } else {
                        SourcePlacement::Reserved(admission)
                    }
                });
                let needs_reservation = matches!(&placement, Some(SourcePlacement::Reserved(_)));
                let source = SourceInput {
                    position,
                    log_time: metadata.timestamp,
                    work,
                    placement,
                    _decode_charge: Some(decode_charge),
                };
                // Keep this position as the source head until every previously queued replica
                // write has been read back. In particular, none can still be offloading a body.
                if (needs_reservation
                    || matches!(&source.work, SourceWork::Resolve(request, _) if request.requires_durable_predecessor()))
                    && !leader.drained_for_strict_source()
                {
                    leader.waiting_strict_source = Some(StrictSource::Transaction(source));
                } else {
                    self.admit_source(source)?;
                }
                None
            }
            Some(SourceMessage::Protobuf(SourceBody::ServingTransact(bytes))) => {
                if self.config.external_source {
                    return Err(invalid(
                        "External-source database received a serving transaction",
                    ));
                }
                let serving = self.serving.as_ref().ok_or_else(serving::unavailable)?;
                let mut request = serving.source_authority.open(&bytes).await?;
                if let Ok(request) = &mut request {
                    request.transaction.request_memory = Some(decode_charge);
                }
                return self.admit_serving_source(position, request).await;
            }
            Some(SourceMessage::Protobuf(SourceBody::AttachDatabase(message))) => {
                if self.config.external_source {
                    return Err(invalid(
                        "External-source database received attach operation",
                    ));
                }
                let operation = DbOp::AttachDatabase(message);
                let verdict = check_db_op(self.effects.as_ref(), leader.resolver()?, &operation);
                Some(
                    leader
                        .resolver_mut()?
                        .resolve_db_op(
                            durable,
                            position,
                            metadata.timestamp,
                            operation,
                            verdict,
                            &self.resolve,
                        )
                        .await?,
                )
            }
            Some(SourceMessage::Protobuf(SourceBody::DetachDatabase(message))) => {
                if self.config.external_source {
                    return Err(invalid(
                        "External-source database received detach operation",
                    ));
                }
                let operation = DbOp::DetachDatabase(message);
                let verdict = check_db_op(self.effects.as_ref(), leader.resolver()?, &operation);
                Some(
                    leader
                        .resolver_mut()?
                        .resolve_db_op(
                            durable,
                            position,
                            metadata.timestamp,
                            operation,
                            verdict,
                            &self.resolve,
                        )
                        .await?,
                )
            }
            Some(SourceMessage::Protobuf(SourceBody::TriesAdded(mut message))) => {
                if crate::fact_history::needs_census(&message) {
                    if !leader.drained_for_strict_source() {
                        leader.waiting_strict_source = Some(StrictSource::Compaction {
                            position,
                            log_time: metadata.timestamp,
                            message,
                            _decode_charge: decode_charge,
                        });
                        return Ok(());
                    }
                    return self
                        .admit_fact_compaction(position, metadata.timestamp, message)
                        .await;
                }
                message.source_msg_id = Some(position.0);
                leader.enqueue(
                    WriteBody::Message(ReplicaBody::TriesAdded(message)),
                    block,
                    None,
                    &self.resolve.memory,
                )?;
                leader.resolver_mut()?.advance_source(position)?;
                None
            }
            Some(SourceMessage::Protobuf(SourceBody::ArtefactsAdded(mut message))) => {
                let store = self.resolve.storage.object_store();
                let rejected = accept_artefacts(
                    &mut message,
                    &durable,
                    self.logs.storage_version.0,
                    self.logs.storage_epoch.0,
                    store.requires_search_publication(),
                );
                let mut message =
                    admit_search_intents(message, &durable, store.as_ref(), &self.cancellation)
                        .await?;
                message.source_msg_id = Some(position.0);
                leader.enqueue(
                    WriteBody::Message(ReplicaBody::ArtefactsAdded(message)),
                    block,
                    None,
                    &self.resolve.memory,
                )?;
                leader.resolver_mut()?.advance_source(position)?;
                // Readers treat a missing artefact as absent, so these deletes are best effort, and must not hold up resolution.
                if !rejected.is_empty() {
                    let store = Arc::clone(self.resolve.storage.object_store());
                    tokio::spawn(async move {
                        for key in rejected {
                            let _ = store.delete(&key).await;
                        }
                    });
                }
                None
            }
            Some(SourceMessage::Protobuf(SourceBody::ArtefactsRemoved(mut message))) => {
                if message.storage_version != Some(self.logs.storage_version.0)
                    || message.storage_epoch.unwrap_or_default() != self.logs.storage_epoch.0
                {
                    message.entries.clear();
                }
                message.source_msg_id = Some(position.0);
                leader.enqueue(
                    WriteBody::Message(ReplicaBody::ArtefactsRemoved(message)),
                    block,
                    None,
                    &self.resolve.memory,
                )?;
                leader.resolver_mut()?.advance_source(position)?;
                None
            }
            Some(SourceMessage::Protobuf(SourceBody::FlushBlock(message))) => {
                let expected = self
                    .partition
                    .value()
                    .table_catalog()
                    .block_index()
                    .map_or(-1, |index| index.0);
                if deferred_checkpoint && message.expected_block_idx == Some(expected) {
                    leader.waiting_strict_source = Some(StrictSource::DeferredFlush(position));
                    return Ok(());
                }
                leader.resolver_mut()?.advance_source(position)?;
                if message.expected_block_idx == Some(expected) && self.pending_block.is_none() {
                    self.cut().await?;
                } else {
                    leader.enqueue(
                        WriteBody::Message(ReplicaBody::NoOp(proto::NoOp {
                            src_msg_id: Some(position.0),
                            ..Default::default()
                        })),
                        block,
                        None,
                        &self.resolve.memory,
                    )?;
                }
                None
            }
            None => {
                leader.resolver_mut()?.advance_source(position)?;
                leader.enqueue(
                    WriteBody::Message(ReplicaBody::NoOp(proto::NoOp {
                        src_msg_id: Some(position.0),
                        ..Default::default()
                    })),
                    block,
                    None,
                    &self.resolve.memory,
                )?;
                None
            }
        };
        if let Some(resolved) = resolved {
            self.enqueue_resolved(resolved, None, None).await?;
        }
        Ok(())
    }

    async fn admit_serving_source(
        &mut self,
        position: SourcePosition,
        request: Result<SourceRequest>,
    ) -> Result<()> {
        let request = match request {
            Ok(request)
                if request.transaction.uses_erasure()
                    && !self.effects.secondary_databases()?.is_empty() =>
            {
                Err(default_erasure::unsupported())
            }
            request => request,
        };
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let serving = self.serving.as_ref().ok_or_else(serving::unavailable)?;
        let request = match request {
            Ok(request)
                if serving.request_pending(&request)
                    || (request.transaction.uses_erasure() || request.funding.is_some())
                        && !leader.drained_for_strict_source()
                    || leader
                        .pending
                        .iter()
                        .any(|write| matches!(&write.body, WriteBody::Resolved(..))) =>
            {
                leader.waiting_strict_source = Some(StrictSource::Serving { position, request });
                return Ok(());
            }
            request => request,
        };
        let request = match request {
            Ok(request)
                if self.logs.default_erasure_kafka_topics().is_some()
                    && serving.needs_erasure_history(&request) =>
            {
                self.cancellation
                    .run_until_cancelled(
                        self.logs
                            .validate_default_erasure_kafka_history(position, self.read_position),
                    )
                    .await
                    .ok_or_else(stopped)?
                    .map(|()| request)
            }
            request => request,
        };
        let mut request = request;
        if let Ok(candidate) = &mut request
            && candidate.funding.is_some()
        {
            let clock = self
                .resolve
                .decision_clock
                .as_ref()
                .filter(|clock| clock.supports_funded_offers());
            if let Some(clock) =
                clock.filter(|_| self.logs.replica_timed_original_append_limit().is_some())
            {
                self.cancellation
                    .run_until_cancelled(candidate.verify_funding(serving, clock.as_ref()))
                    .await
                    .ok_or_else(stopped)?;
            } else {
                request = Err(rtdb_tx::transact::funding_unsupported());
            }
        }
        let floor = request.as_ref().ok().and_then(|request| {
            let supplied = request.transaction.store_writer_reading_floor();
            let inherited = (request.transaction.store_append().is_some() || supplied.is_some())
                .then(|| serving.last_store_reading())
                .flatten();
            inherited.into_iter().chain(supplied).max()
        });
        let now = self
            .cancellation
            .run_until_cancelled(rtdb_tx::transact::sample_store_clock(
                &*self.clock,
                floor,
                SERVING_CLOCK_UNCERTAINTY_MICROS,
            ))
            .await
            .ok_or_else(stopped)?;
        let serving = self.serving.as_mut().ok_or_else(serving::unavailable)?;
        let message = serving.decide_source(position, now, request)?;
        let block = self.partition.value().live().block_index();
        leader.cycle.resolved(1)?;
        leader.enqueue(
            WriteBody::Message(ReplicaBody::NoOp(message)),
            block,
            None,
            &self.resolve.memory,
        )?;
        leader.resolver_mut()?.advance_source(position)?;
        if self.block_needs_cut() {
            self.cut().await?;
        }
        Ok(())
    }

    async fn admit_fact_compaction(
        &mut self,
        position: SourcePosition,
        log_time: Timestamp,
        mut message: proto::TriesAdded,
    ) -> Result<()> {
        let snapshot = self.partition.snapshot();
        let block = snapshot.block_index();
        let admitted = async {
            if message.storage_version != Some(self.logs.storage_version.0)
                || message.storage_epoch.unwrap_or_default() != self.logs.storage_epoch.0
            {
                return Err(crate::fact_history::uncovered(
                    "A compaction belongs to another storage epoch",
                ));
            }
            crate::fact_history::admit(
                self.blocks.object_store(),
                snapshot,
                &additions(&message.tries)?,
                log_time,
                &self.resolve.memory,
                &self.cancellation,
            )
            .await
        };
        let accepted = self
            .cancellation
            .run_until_cancelled(admitted)
            .await
            .ok_or_else(stopped)?;
        let body = match accepted {
            Ok(()) => {
                message.source_msg_id = Some(position.0);
                ReplicaBody::TriesAdded(message)
            }
            Err(error) => {
                tracing::warn!(
                    "FactStore compaction retained the previous history: {}",
                    error.code
                );
                ReplicaBody::NoOp(proto::NoOp {
                    src_msg_id: Some(position.0),
                    ..Default::default()
                })
            }
        };
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.enqueue(WriteBody::Message(body), block, None, &self.resolve.memory)?;
        leader.resolver_mut()?.advance_source(position)?;
        Ok(())
    }

    fn admit_source(&mut self, source: SourceInput) -> Result<()> {
        let Some(SourcePlacement::Reserved(reservation)) = source.placement else {
            if let Some(SourcePlacement::Direct(admission)) = source.placement
                && self.resolve.owned_witness_scope != Some(admission.attempt.scope())
            {
                return Err(invalid(
                    "The direct placed attempt belongs to another receiver",
                ));
            }
            return self.begin_source_resolution(source);
        };
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        if self.placed_slot.is_some()
            || leader.awaiting_placed.is_some()
            || self.resolve.owned_witness_scope != Some(reservation.attempt.scope())
        {
            return Err(invalid(
                "Cannot reserve a placed attempt for another receiver",
            ));
        }
        let record = ReplicaBody::NoOp(proto::NoOp {
            src_msg_id: None,
            placed_slot_reservation: Some(reservation.encode()),
            ..Default::default()
        });
        leader.enqueue(
            WriteBody::Message(record),
            self.partition.value().live().block_index(),
            None,
            &self.resolve.memory,
        )?;
        leader.awaiting_placed = Some(source);
        Ok(())
    }

    pub(super) fn drive_placed_slot(&mut self) -> Result<()> {
        let Some(slot) = self.placed_slot else {
            return Ok(());
        };
        let Some(leader) = &mut self.leader else {
            return Ok(());
        };
        if !leader.confirmed
            || !leader.activation.is_active()
            || leader.settling_placed
            || leader.resolution.is_some()
            || !leader.drained_for_strict_source()
            || self.pending_block.is_some()
        {
            return Ok(());
        }
        let source = if slot.term == leader.term {
            leader
                .awaiting_placed
                .take()
                .filter(|source| {
                    source.placement == Some(SourcePlacement::Reserved(slot.reservation))
                })
                .ok_or_else(|| {
                    invalid("The installed reservation differs from the writer's original input")
                })?
        } else {
            if slot.term >= leader.term || leader.awaiting_placed.is_some() {
                return Err(invalid(
                    "Only a successor of the installed receiver can close its lost input",
                ));
            }
            SourceInput {
                position: slot.reservation.attempt.position(),
                log_time: slot.reservation.submitted_at,
                work: SourceWork::Fence,
                placement: Some(SourcePlacement::Reserved(slot.reservation)),
                _decode_charge: Some(self.resolve.memory.reserve(1024)?),
            }
        };
        leader.settling_placed = true;
        self.begin_source_resolution(source)
    }

    pub(super) fn begin_source_resolution(&mut self, source: SourceInput) -> Result<()> {
        let durable = self.partition.snapshot();
        let classic_authority = self
            .serving
            .as_ref()
            .map(|serving| serving.classic_write_authority().clone());
        let classic_shares_main = self.serving.as_ref().map(NativeServing::shares_main);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let mut resolver = leader
            .resolver
            .take()
            .ok_or_else(|| invalid("Source resolution has no idle resolver"))?;
        let context = Arc::clone(&self.resolve);
        let clock = Arc::clone(&self.clock);
        let maximum_inline_bytes = self.logs.replica_guarded_append_limit();
        let maximum_timed_original_bytes = self.logs.replica_timed_original_append_limit();
        let node_id = self.config.node_id.clone();
        let partition = Arc::clone(&self.partition);
        let direct_admission = match source.placement {
            Some(SourcePlacement::Direct(admission)) => Some(admission),
            _ => None,
        };
        let logs = Arc::clone(&self.logs);
        let skipped = self.config.skipped_transactions.contains(&source.position);
        let interactive = matches!(&source.work, SourceWork::Resolve(request, _) if request.local_interactive_rejection_budget().is_some())
            .then(|| Arc::new(OnceLock::new()));
        let publication = interactive.clone();
        leader.resolution = Some(Resolution {
            completion: Completion(None),
            direct_admission,
            interactive,
            future: Box::pin(async move {
                let SourceInput {
                    position,
                    log_time,
                    work,
                    placement,
                    _decode_charge,
                } = source;
                #[cfg(feature = "checkpoint-bench")]
                write_path_trace::record(
                    &context.database,
                    position.0,
                    "resolve_start",
                    write_path_trace::start(&context.database),
                );
                let _resolution = rtdb_plan::ExecutionSample::new(
                    context.execution_observer.clone(),
                    rtdb_plan::ExecutionTimer::ResolveSource,
                );
                let result = match work {
                    SourceWork::Resolve(request, _) if publication.is_some() => {
                        let result = resolver
                            .resolve_local_interactive(
                                durable,
                                position,
                                log_time,
                                request,
                                &context,
                                classic_authority.as_ref(),
                                skipped,
                                |tx, memory| {
                                    let revision = partition.prepare_write(tx.writes())?;
                                    let body = tx.to_replica_body(memory)?;
                                    let io =
                                        logs.prepay_interactive_replica(body.body(), memory)?;
                                    let classic = classic_shares_main.map(|shared| {
                                        NativeServing::prepare_classic_observation(
                                            shared,
                                            tx.writes(),
                                            memory,
                                        )
                                    });
                                    Ok(PreparedInteractivePublication {
                                        revision: parking_lot::Mutex::new(Some(revision)),
                                        classic: parking_lot::Mutex::new(classic),
                                        body,
                                        io,
                                        rejected: None,
                                    })
                                },
                            )
                            .await;
                        result.and_then(|(resolved, mut prepared, rejected)| {
                            prepared.rejected = rejected;
                            publication
                                .expect("matched interactive resolution")
                                .set(prepared)
                                .map_err(|_| {
                                    invalid("Interactive publication was prepared twice")
                                })?;
                            Ok(resolved)
                        })
                    }
                    SourceWork::Resolve(mut request, operations) => {
                        let prepared = async {
                            if request.proposal_generation_reading()?.is_some() {
                                let key = resolver.prepared_publication_key(position, log_time)?;
                                request
                                    .prepare_proposal_generation(
                                        || durable.clone(),
                                        key,
                                        log_time,
                                        &context,
                                    )
                                    .await?;
                            }
                            Ok::<_, Anomaly>(())
                        }
                        .await;
                        match prepared {
                            Ok(_) => {
                                let result = resolver
                                    .resolve_source_with_authority(
                                        durable,
                                        position,
                                        log_time,
                                        request,
                                        &context,
                                        Some(WriterPublication {
                                            clock: clock.as_ref(),
                                            maximum_inline_bytes,
                                            maximum_timed_original_bytes,
                                        }),
                                        classic_authority.as_ref(),
                                    )
                                    .await;
                                if let Err(failure) = &result
                                    && crate::crash_log::applies(&failure.error)
                                {
                                    let value = partition.value();
                                    let site = failure.operation.as_ref().map(|operation| {
                                        crate::crash_log::CrashSite {
                                            table: operation.table.clone(),
                                            message: operation.message,
                                            open_tx: operation.open_tx.as_deref(),
                                            query_rel: None,
                                        }
                                    });
                                    let slices = crate::crash_log::Slices {
                                        tx_ops: operations.as_ref(),
                                        live: value.live(),
                                        site,
                                    };
                                    crate::crash_log::write(
                                        &**context.storage.object_store(),
                                        &node_id,
                                        clock(),
                                        &failure.error,
                                        slices,
                                        &context.memory,
                                    )
                                    .await;
                                }
                                result.map_err(Anomaly::from)
                            }
                            Err(error) if error.is_caller_error() => {
                                resolver
                                    .resolve_source_abort(
                                        durable,
                                        position,
                                        log_time,
                                        placement.as_ref().map(SourcePlacement::attempt),
                                        &context,
                                        error,
                                        false,
                                    )
                                    .await
                            }
                            Err(error) => Err(error),
                        }
                    }
                    SourceWork::Fence => {
                        let Some(SourcePlacement::Reserved(reservation)) = placement else {
                            return (
                                resolver,
                                Err(invalid("Placed fence lost its original slot")),
                            );
                        };
                        resolver
                            .resolve_placed_fence(durable, reservation.attempt, log_time, &context)
                            .await
                    }
                    SourceWork::Skip(mut message) => {
                        async {
                            let attempt = SourceTransaction::skipped_attempt(&message, position)?;
                            if let SourceMessage::Protobuf(SourceBody::Tx(tx)) = &mut message {
                                tx.user_metadata = None;
                                tx.idempotency_guard = None;
                                tx.bounded_retry = None;
                                tx.replay_submission = None;
                                tx.placed_attempt_seed = None;
                                tx.direct_placed_commit = None;
                            }
                            let key = rtdb_storage::ObjectKey::new(
                                rtdb_format::keys::skipped_tx_key(position),
                            )?;
                            let reservation = context.memory.reserve(
                                message.encoded_len().checked_add(128).ok_or_else(|| {
                                    invalid("Skipped payload exceeds allocation range")
                                })?,
                            )?;
                            let payload = bytes::Bytes::from_owner(ArchivedPayload {
                                bytes: message.encode()?,
                                _reservation: reservation,
                            });
                            context.storage.object_store().put(&key, payload).await?;
                            resolver
                                .resolve_skipped(durable, position, log_time, attempt, &context)
                                .await
                        }
                        .await
                    }
                };
                #[cfg(feature = "checkpoint-bench")]
                write_path_trace::record(
                    &context.database,
                    position.0,
                    "resolve_end",
                    write_path_trace::start(&context.database),
                );
                (resolver, result)
            }),
        });
        Ok(())
    }
    pub(super) async fn enqueue_resolved(
        &mut self,
        resolved: Arc<ResolvedTx>,
        completion: Option<oneshot::Sender<Result<Applied>>>,
        direct_admission: Option<PlacedReservation>,
    ) -> Result<()> {
        self.enqueue_resolved_with_preparation(resolved, completion, direct_admission, None)
            .await
    }

    async fn enqueue_resolved_with_preparation(
        &mut self,
        resolved: Arc<ResolvedTx>,
        completion: Option<oneshot::Sender<Result<Applied>>>,
        direct_admission: Option<PlacedReservation>,
        interactive: Option<PreparedInteractivePublication>,
    ) -> Result<()> {
        #[cfg(feature = "checkpoint-bench")]
        write_path_trace::record(
            &self.resolve.database,
            resolved.source_position().0,
            "replica_enter",
            write_path_trace::start(&self.resolve.database),
        );
        let mut completion = Completion(completion);
        let result = async {
            let strict = resolved.staging_clock_upper().is_some();
            let search_delta = if !strict
                && interactive.is_none()
                && resolved.result().committed()
                && let Some(builder) = self
                    .serving_search
                    .as_ref()
                    .filter(|builder| builder.journals_deltas())
            {
                let leader = self.leader.as_ref().ok_or_else(term_ended)?;
                let snapshot = leader
                    .resolver()?
                    .resolving_snapshot(self.partition.value().snapshot())?;
                builder
                    .prepare_delta(
                        snapshot,
                        Arc::clone(resolved.writes()),
                        &leader.cancellation,
                    )
                    .await?
            } else {
                None
            };
            let leader = self.leader.as_mut().ok_or_else(term_ended)?;
            leader.cycle.resolved(resolved.writes().row_count()?)?;
            let block = self.partition.value().live().block_index();
            if let Some(publication) = interactive {
                if direct_admission.is_some()
                    || resolved.placed_attempt().is_some()
                    || completion.0.is_some()
                {
                    return Err(invalid(
                        "Interactive publication cannot carry a placed or external admission",
                    ));
                }
                let write = PendingWrite::prepared_interactive(resolved, block, publication)?;
                leader.appender.enqueue(Arc::clone(&write))?;
                leader.pending.push_back(write);
            } else if let Some(admission) = direct_admission {
                if resolved.placed_attempt() != Some(admission.attempt)
                    || self.placed_slot.is_some()
                    || strict
                    || completion.0.is_some()
                {
                    return Err(invalid(
                        "The resolved direct commit differs from its admission",
                    ));
                }
                let write = PendingWrite::direct_placed(
                    WriteBody::Resolved(resolved, search_delta),
                    block,
                    admission,
                    &self.resolve.memory,
                )?;
                leader.appender.enqueue(Arc::clone(&write))?;
                leader.pending.push_back(write);
                if self.block_needs_cut() {
                    self.cut().await?;
                }
            } else if let Some(attempt) = resolved.placed_attempt() {
                let slot = self
                    .placed_slot
                    .filter(|slot| slot.reservation.attempt == attempt)
                    .ok_or_else(|| {
                        invalid("Placed resolution lost its original receiver reservation")
                    })?;
                if !leader.settling_placed || completion.0.is_some() {
                    return Err(invalid("Placed resolution bypassed receiver settlement"));
                }
                let terminal = PlacedTerminal {
                    commitment: slot.reservation.commitment,
                    fenced: slot.term < leader.term,
                };
                let write = PendingWrite::placed(
                    WriteBody::Resolved(resolved, search_delta),
                    block,
                    terminal,
                    &self.resolve.memory,
                )?;
                leader.appender.enqueue(Arc::clone(&write))?;
                leader.pending.push_back(write);
            } else {
                leader.enqueue(
                    WriteBody::Resolved(resolved, search_delta),
                    block,
                    completion.0.take(),
                    &self.resolve.memory,
                )?;
                if !strict && self.block_needs_cut() {
                    self.cut().await?;
                }
            }
            Ok(())
        }
        .await;
        if let Err(error) = &result
            && let Some(completion) = completion.0.take()
        {
            let _ = completion.send(Err(error.clone()));
        }
        result
    }
}

struct ArchivedPayload {
    bytes: Vec<u8>,
    _reservation: Arc<rtdb_columnar::MemoryReservation>,
}
impl AsRef<[u8]> for ArchivedPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) fn source_decode_bound(payload_len: usize) -> Result<usize> {
    payload_len
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(65_536))
        .ok_or_else(|| invalid("Source decode allocation size overflow"))
}
