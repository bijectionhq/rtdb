use super::*;

impl ReplicationDriver {
    async fn apply_transaction(
        &mut self,
        write: &StagedWrite,
        search_delta: Option<SearchDelta>,
        replica: ReplicaPosition,
        source: SourcePosition,
        chain: rtdb_types::kernel::Digest,
    ) -> Result<()> {
        let _apply = rtdb_plan::ExecutionSample::new(
            self.resolve.execution_observer.clone(),
            rtdb_observe::ExecutionTimer::ReadBackApply,
        );
        self.install_classic_transaction(write, search_delta)
            .await?;
        self.rebase_serving()?;
        self.observe_transaction(replica, write.tx_key(), source, chain)
    }

    async fn install_classic_transaction(
        &mut self,
        write: &StagedWrite,
        search_delta: Option<SearchDelta>,
    ) -> Result<()> {
        let Some(builder) = &self.serving_search else {
            return self.partition.apply(write);
        };
        let prepared = self.partition.prepare_write(write)?;
        let search = builder
            .install_delta(prepared.snapshot(), write, search_delta, &self.cancellation)
            .await?;
        self.partition.install_write(prepared, search)
    }

    /// Native serving decides over the partition's snapshot, so it follows every change to it.
    pub(super) fn rebase_serving(&mut self) -> Result<()> {
        let Some(serving) = &mut self.serving else { return Ok(()); };
        serving.rebase(self.partition.snapshot(), Arc::clone(self.fold.catalog()), Arc::clone(self.fold.meta()))
    }

    pub(super) async fn apply_or_hold(&mut self, record: PreparedReplica) -> Result<()> {
        let at = record.position();
        let transferred_debt_cut = self.is_transferred_debt_cut(at);
        if let Some(leader) = &mut self.leader
            && leader.resolution.is_some()
        {
            if matches!(&record, PreparedReplica::Inert(_)) {
                if let Some(last) = leader.held.back_mut() {
                    last.inert_through = Some(at);
                    if transferred_debt_cut {
                        last.debt_witness = Some(at);
                    }
                    return Ok(());
                }
                return self.apply_prepared(record).await;
            }
            let bytes = leader.held_bytes.checked_add(record.retained_bytes())
                .ok_or_else(|| invalid("Resolution read-back buffer size overflow"))?;
            if leader.held.len() >= self.config.pending_block_records
                || bytes > self.config.pending_block_bytes
            {
                return Err(Anomaly::fault(
                    "xtdb.indexer/leader-buffer-overflow",
                    "In-flight resolution exceeded its retained read-back limit",
                ));
            }
            leader.held_bytes = bytes;
            leader.held.push_back(DeferredReplica {
                effect: record,
                inert_through: None,
                debt_witness: None,
            });
            return Ok(());
        }
        self.apply_prepared(record).await
    }

    pub(super) async fn apply_deferred(&mut self, record: DeferredReplica) -> Result<()> {
        self.apply_prepared(record.effect).await?;
        if let Some(through) = record.inert_through {
            if let Some(witness) = record.debt_witness.filter(|witness| *witness < through) {
                self.require_transferred_debt(witness)?;
            }
            self.apply_prepared(PreparedReplica::Inert(through)).await?;
        }
        Ok(())
    }

    pub(super) async fn apply_prepared(&mut self, record: PreparedReplica) -> Result<()> {
        let at = record.position();
        if at <= self.applied_position {
            return Err(invalid("Replica apply did not advance"));
        }
        match record {
            PreparedReplica::Ordinary(record) => self.apply_admitted(record).await?,
            PreparedReplica::Kernel(record) => self.apply_kernel(record).await?,
            PreparedReplica::Inert(_) => {}
        }
        self.require_transferred_debt(at)?;
        self.pressure.set_live(self.partition.value().live().live_batch_bytes());
        self.applied_position = at;
        Ok(())
    }

    /// Times a record this node applies as a follower, however its handling ends, as the reference's `FollowerLogProcessor` does.
    fn replica_process_timer(&self, message: &ReplicaBody) -> Option<ReplicaProcessTimer> {
        use rtdb_observe::ReplicaRecordKind as Kind;
        if self.leader.is_some() {
            return None;
        }
        let kind = match message {
            ReplicaBody::ResolvedTx(_) => Kind::ResolvedTx,
            _ => return None,
        };
        let observer = Arc::clone(self.resolve.execution_observer.as_ref()?);
        Some(ReplicaProcessTimer {
            observer,
            database: self.resolve.database.clone(),
            kind,
            started: std::time::Instant::now(),
        })
    }

    async fn apply_admitted(&mut self, record: AdmittedReplica) -> Result<()> {
        rtdb_format::require_format(self.fold.meta().format_floor())?;
        if let ReplicaBody::NoOp(message) = &record.envelope.message
            && message.src_msg_id.is_none()
            && message.placed_slot_reservation.is_none()
            && message.serving_record.is_none()
        {
            return Ok(());
        }
        let mut work = VecDeque::from([record]);
        while let Some(record) = work.pop_front() {
            if let ReplicaBody::ResolvedTx(message) = &record.envelope.message {
                let at = crate::open::kernel_position(record.metadata.position, &self.logs)?;
                if message.tx_id.and_then(|id| u64::try_from(id).ok()) != Some(at.0) {
                    return Err(readback_mismatch(message.tx_id));
                }
            }
            if self.stale(&record) {
                self.complete_control(&record);
                continue;
            }
            let _timer = self.replica_process_timer(&record.envelope.message);
            match &record.envelope.message {
                ReplicaBody::ResolvedTx(message) => {
                    let chain = record.admitted_chain();
                    let placed = self.check_placed_terminal(record.envelope.term, message)?;
                    let leading = self.leader.is_some();
                    let own = own_readback_term(
                        self.leader.as_ref().map(|leader| leader.term.0),
                        record.envelope.term.0,
                    );
                    if own {
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        let head = leader.resolver_mut()?.take_head();
                        let (pending, expected) = leader
                            .pending_tx_at(record.envelope.term_sequence)
                            .ok_or_else(|| readback_mismatch(message.tx_id))?;
                        let pending = Arc::clone(pending);
                        let expected = Arc::clone(expected);
                        let applied: Result<_> = async {
                            let head = head.filter(|head| Arc::ptr_eq(head, &expected)).ok_or_else(|| readback_mismatch(message.tx_id))?;
                            #[cfg(feature = "checkpoint-bench")]
                            write_path_trace::record(&self.resolve.database, head.source_position().0, "apply_start", write_path_trace::start(&self.resolve.database));
                            if let Some(prepared) = &pending.interactive {
                                let _apply = rtdb_plan::ExecutionSample::new(self.resolve.execution_observer.clone(), rtdb_observe::ExecutionTimer::ReadBackApply);
                                let revision = prepared.revision.lock().take().ok_or_else(|| invalid("Interactive publication lost its prepared revision"))?;
                                self.partition.install_write(revision, None)?;
                                self.rebase_serving()?;
                                self.observe_transaction(record.metadata.position, head.writes().tx_key(), head.source_position(), chain)?;
                                if let Some(rejection) = &prepared.rejected { rejection.settle_prepaid(); }
                            } else {
                                let delta = confirmed_search_delta(pending.body.search_delta(), message.search_delta.as_ref());
                                self.apply_transaction(head.writes(), delta, record.metadata.position, head.source_position(), chain).await?;
                            }
                            if head.result().committed() {
                                self.observe_erasure(record.metadata.position, head.writes())?;
                                if let Some(operation) = head.db_op() {
                                    self.fold.apply_db_op(operation)?;
                                    self.effects.apply_db_op(operation).await?;
                                }
                            }
                            let result = Arc::new(head.result().clone());
                            #[cfg(feature = "checkpoint-bench")]
                            write_path_trace::record(&self.resolve.database, head.source_position().0, "applied", write_path_trace::start(&self.resolve.database));
                            self.progress.applied(Some(head.source_position()), Some(AppliedTransaction::new(Arc::clone(&result), head.placed_attempt())), head.external_token().map(<[u8]>::to_vec))?;
                            Ok(result)
                        }.await;
                        match transaction_completion(TransactionEvent::ApplyFinished(applied)) {
                            Some(Ok(result)) => {
                                if let Some(leader) = &mut self.leader {
                                    complete_record(
                                        &mut leader.pending,
                                        record.envelope.term_sequence,
                                        Ok(Applied::Transaction(result)),
                                    );
                                }
                            }
                            Some(Err(error)) => {
                                pending.finish(Err(error.clone()));
                                return Err(error);
                            }
                            None => {}
                        }
                    } else {
                        let value = self.partition.value();
                        let rtdb_tx::ReplayedTransaction {
                            writes,
                            result,
                            source_position,
                            placed_attempt,
                        } = rtdb_tx::decode_replica(
                            message,
                            value.live().latest_completed_tx(),
                            &self.resolve.memory,
                            value.snapshot().lineage_keys(),
                        )?;
                        self.apply_transaction(
                            &writes,
                            message.search_delta.clone().map(SearchDelta::Replayed),
                            record.metadata.position,
                            source_position,
                            chain,
                        )
                        .await?;
                        if result.committed() {
                            self.observe_erasure(record.metadata.position, &writes)?;
                            if let Some(operation) = &message.db_op {
                                self.fold.apply_db_op(operation)?;
                                if let Err(error) = self.effects.apply_db_op(operation).await
                                    && (leading || !error.is_caller_error())
                                {
                                    return Err(error);
                                }
                            }
                        }
                        self.progress.applied(
                            Some(source_position),
                            Some(AppliedTransaction::new(Arc::new(result), placed_attempt)),
                            message.external_source_token.clone(),
                        )?;
                    }
                    if placed {
                        let fenced = self
                            .placed_slot
                            .is_some_and(|slot| slot.term != record.envelope.term);
                        self.placed_slot = None;
                        if let Some(leader) = &mut self.leader {
                            leader.settling_placed = false;
                            if fenced {
                                // The predecessor's source may still be buffered in a
                                // same-process term change. Start beyond the ordered fence.
                                leader.source_head = None;
                                leader.source_poll = None;
                                leader.source_tail = Some(
                                    self.logs
                                        .source_replay(self.progress.current().source_position)
                                        .await?,
                                );
                            }
                        }
                    }
                    if own
                        && (placed || message.acceptance_stage.is_some())
                        && self.leader.is_some()
                        && self.flush_due()
                    {
                        self.start_flush()?;
                    }
                }
                ReplicaBody::NoOp(message) => {
                    let mut released_source = false;
                    if message.serving_record.is_some() {
                        if message.placed_slot_reservation.is_some() || self.placed_slot.is_some() {
                            return Err(invalid(
                                "A serving record occupies its own replica position",
                            ));
                        }
                        let own = self
                            .leader
                            .as_ref()
                            .is_some_and(|leader| leader.term == record.envelope.term);
                        if message.src_msg_id.is_some_and(|source| {
                            SourcePosition(source) <= self.progress.source_position()
                        }) {
                            return Err(invalid(
                                "A serving result did not advance the source prefix",
                            ));
                        }
                        // The record stages over the fold's metadata, including what a database operation or a
                        // format floor changed since the last serving record.
                        self.rebase_serving()?;
                        let serving = self.serving.as_mut().ok_or_else(serving::unavailable)?;
                        let held = serving.holds_source();
                        let at = crate::open::kernel_position(record.metadata.position, &self.logs)?;
                        let applied = serving.apply_ordered(message, own, at)?;
                        if let Some(meta) = &applied.meta { self.fold.install_meta(Arc::clone(meta)); }
                        released_source = held && !serving.holds_source();
                        let replies = Arc::clone(&serving.source_replies);
                        let physical = match &applied.staged {
                            Some(write) => {
                                self.partition.apply(write)?;
                                self.rebase_serving()?;
                                if self.track_catalog_cut && self.first_erasure.is_none() {
                                    self.first_erasure = first_write_erasure(record.metadata.position, write)?;
                                }
                                let key = write.tx_key();
                                let result = match applied.reply.as_ref().map(|(_, reply)| reply) {
                                    Some(Ok(receipt)) => match &receipt.outcome {
                                        ServingOutcome::Refused { error } => TransactionResult::Aborted {
                                            tx_key: key,
                                            error: Some(rtdb_tx::RetainedAnomaly::new(error.clone(), &self.resolve.memory)?),
                                        },
                                        _ => TransactionResult::Committed { tx_key: key },
                                    },
                                    _ => TransactionResult::Committed { tx_key: key },
                                };
                                Some(Arc::new(result))
                            }
                            None => None,
                        };
                        if let Some((source, reply)) = applied.reply {
                            if let Some(result) = &physical
                                && let Some(leader) = &mut self.leader
                            {
                                leader.resolver_mut()?.observe_applied_serving(result.tx_key())?;
                            }
                            replies.publish(source, reply);
                            self.progress.applied(
                                Some(source),
                                physical.map(|result| AppliedTransaction::new(result, None)),
                                None,
                            )?;
                        }
                        if released_source {
                            let source = self.progress.source_position();
                            let resume = !self.waiting_for_checkpoint();
                            if let Some(leader) = &mut self.leader
                                && leader.source_tail.is_none()
                                && leader.source_poll.is_none()
                                && leader.source_head.is_none()
                            {
                                leader.resolver_mut()?.advance_source(source)?;
                                if resume {
                                    leader.source_tail =
                                        Some(self.logs.source_replay(source).await?);
                                }
                            }
                        }
                    } else if let Some(wire) = message.placed_slot_reservation.as_deref() {
                        if message.src_msg_id.is_some() || self.placed_slot.is_some() {
                            return Err(invalid(
                                "Placed receiver reservations must occupy a fresh control position",
                            ));
                        }
                        let reservation = PlacedReservation::decode(wire)?;
                        if reservation.attempt.position() <= self.progress.current().source_position
                            || (!self
                                .logs
                                .is_copied_replica_position(record.metadata.position)
                                && self.resolve.owned_witness_scope.is_some_and(|scope| {
                                    !scope.same_history(reservation.attempt.scope())
                                }))
                        {
                            return Err(invalid(
                                "Placed receiver reservation has a foreign history or source position",
                            ));
                        }
                        if let Some(leader) = &self.leader
                            && leader.term == record.envelope.term
                            && leader
                                .awaiting_placed
                                .as_ref()
                                .and_then(|source| source.placement)
                                != Some(SourcePlacement::Reserved(reservation))
                        {
                            return Err(invalid(
                                "Read-back changed the writer's original placed reservation",
                            ));
                        }
                        self.progress.reserved(reservation)?;
                        self.placed_slot = Some(OrderedPlaced {
                            reservation,
                            term: record.envelope.term,
                            reserved_at: record.metadata.position,
                        });
                    } else {
                        if self.placed_slot.is_some() && message.src_msg_id.is_some() {
                            return Err(invalid(
                                "Source progress bypassed an open placed receiver slot",
                            ));
                        }
                        self.progress.applied(
                            message.src_msg_id.map(SourcePosition),
                            None,
                            None,
                        )?;
                    }
                    self.complete_control(&record);
                    if released_source && self.flush_due() {
                        self.start_flush()?;
                    }
                }
                ReplicaBody::TablesRetired(message) => {
                    let mut tables = message.table_names.iter()
                        .map(|name| rtdb_format::catalog::legacy_table_ref(name))
                        .collect::<Result<Vec<_>>>()?;
                    tables.sort_unstable();
                    tables.dedup();
                    let at = crate::open::kernel_position(record.metadata.position, &self.logs)?;
                    if !tables.is_empty() && at > self.fold.catalog().at() {
                        let batch = DropTableBatch::new(tables, Timestamp(message.as_of_micros.unwrap_or_default()))?;
                        self.apply_table_retirements(at, batch).await?;
                    }
                    self.complete_control(&record);
                }
                ReplicaBody::TriesDeleted(_) => {
                    return Err(Anomaly::fault(
                        "rtdb.replication/legacy-trie-deletion",
                        "A classic trie deletion has no committed reclamation grant",
                    ));
                }
                ReplicaBody::OversizedMessage(_) => {
                    return Err(invalid("Unresolved oversized body reached apply"));
                }
            }
        }
        Ok(())
    }
    fn stale(&self, record: &ReplicaRecord) -> bool {
        let progress = self.progress.current();
        stale_replica_body(
            &record.envelope.message,
            progress.tx_id().0,
            progress.source_position.0,
            self.leader
                .as_ref()
                .is_some_and(|leader| leader.term == record.envelope.term),
        )
    }

    fn check_placed_terminal(&self, term: Term, message: &proto::ResolvedTx) -> Result<bool> {
        if message.checked_direct_placed_admission()?.is_some() {
            return if self.placed_slot.is_none() {
                Ok(false)
            } else {
                Err(invalid(
                    "A direct placed commit cannot cross an open receiver slot",
                ))
            };
        }
        let terminal = message
            .placed_slot_terminal
            .as_deref()
            .map(PlacedTerminal::decode)
            .transpose()?;
        let attempt = message
            .placed_attempt
            .as_deref()
            .map(rtdb_format::envelope::decode_replica_outcome_attempt)
            .transpose()?;
        match (self.placed_slot, terminal, attempt) {
            (None, None, None) => Ok(false),
            (Some(slot), Some(terminal), Some(attempt))
                if slot.reservation.attempt == attempt
                    && slot.reservation.commitment == terminal.commitment
                    && message.src_msg_id == Some(attempt.position().0)
                    && message.committed.is_some()
                    && ((!terminal.fenced && slot.term == term)
                        || (terminal.fenced
                            && slot.term < term
                            && message.committed == Some(false))) =>
            {
                Ok(true)
            }
            _ => Err(invalid(
                "Placed receiver decision has no exact original reservation",
            )),
        }
    }
}

pub(crate) fn stale_replica_body(
    body: &ReplicaBody,
    transaction: i64,
    source: i64,
    own_term: bool,
) -> bool {
    match body {
        ReplicaBody::ResolvedTx(message) => {
            !own_term && message.tx_id.unwrap_or_default() <= transaction
        }
        ReplicaBody::NoOp(message) => {
            message.serving_record.is_none()
                && message
                    .src_msg_id
                    .is_some_and(|position| position <= source)
        }
        ReplicaBody::TablesRetired(_)
        | ReplicaBody::TriesDeleted(_)
        | ReplicaBody::OversizedMessage(_) => false,
    }
}

fn confirmed_search_delta(
    pending: Option<&PreparedSearchDelta>,
    durable: Option<&bytes::Bytes>,
) -> Option<SearchDelta> {
    durable.map(|encoded| match pending {
        Some(delta) if delta.encoded == *encoded => SearchDelta::Prepared(delta.clone()),
        _ => SearchDelta::Replayed(encoded.clone()),
    })
}

#[cfg(test)]
#[test]
fn arrow_build_leader_installs_only_the_readback_delta_and_reuses_prepared_buffers() {
    let memory = MemoryBudget::new(1 << 20);
    let encoded = bytes::Bytes::from_static(b"prepared");
    let events = rtdb_format::data::build_event_batch(&[], None, None).unwrap();
    let batch = rtdb_columnar::OwnedBatch::new(events, &memory).unwrap();
    let prepared = PreparedSearchDelta {
        encoded: encoded.clone(),
        batch,
    };
    assert!(confirmed_search_delta(Some(&prepared), None).is_none());
    let Some(SearchDelta::Prepared(installed)) =
        confirmed_search_delta(Some(&prepared), Some(&encoded))
    else {
        panic!("confirmed bytes should reuse the prepared batch");
    };
    assert!(Arc::ptr_eq(
        prepared.batch.reservation(),
        installed.batch.reservation()
    ));
    let other = bytes::Bytes::from_static(b"replayed");
    let Some(SearchDelta::Replayed(replayed)) =
        confirmed_search_delta(Some(&prepared), Some(&other))
    else {
        panic!("different read-back bytes must use the replay path");
    };
    assert_eq!(other.as_ptr(), replayed.as_ptr());
}

/// Records one follower record's handling time when dropped.
struct ReplicaProcessTimer {
    observer: Arc<dyn rtdb_observe::ExecutionObserver>,
    database: String,
    kind: rtdb_observe::ReplicaRecordKind,
    started: std::time::Instant,
}
impl Drop for ReplicaProcessTimer {
    fn drop(&mut self) {
        self.observer
            .record_replica_process(&self.database, self.kind, self.started.elapsed());
    }
}
