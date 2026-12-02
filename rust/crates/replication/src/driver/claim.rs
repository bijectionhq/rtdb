use super::*;

impl ReplicationDriver {
    /// A journal that fences writer terms promotes its grant holder only after an empty read, so every record of
    /// an earlier term has been admitted before the new term's sequence-zero record can open it.
    pub(super) async fn lead_after_empty_read(&mut self, record_count: usize) -> Result<()> {
        if !replica_read_is_empty(record_count) || self.cancellation.is_cancelled() {
            return Ok(());
        }
        if self.logs.placed_transfer().is_some_and(|transfer| {
            self.read_position.after_offset(self.logs.replica_epoch) < transfer.through
        }) {
            return Ok(());
        }
        if !self.logs.fences_writer_terms() {
            return self.start_claim();
        }
        let holds_grant =
            self.config.may_lead && self.leader.is_none() && self.logs.holds_writer_grant().await?;
        if !crate::recovery_promotion::may_promote(
            self.recognized_prefix,
            self.applied_prefix.is_complete_at(self.read_position.0),
            self.config.may_lead,
            self.leader.is_some(),
            holds_grant,
        ) {
            return Ok(());
        }
        let term = self.fence.claim_term()?;
        if let Err(error) = self.promote_term(term).await {
            self.promotion_failed(error).await?;
        } else {
            self.status
                .send_modify(|status| status.promotion_failure = None);
        }
        Ok(())
    }
    pub(super) fn start_claim(&mut self) -> Result<()> {
        if !self.recognized_prefix {
            return Ok(());
        }
        if self.logs.placed_transfer().is_some_and(|transfer| {
            self.read_position.after_offset(self.logs.replica_epoch) < transfer.through
        }) {
            return Ok(());
        }
        // Promotion waits for the next empty read instead of appending a claim.
        if !should_start_claim(
            self.logs.fences_writer_terms(),
            self.config.may_lead,
            self.leader.is_some(),
            self.claim.is_some() || self.claiming.is_some(),
        ) {
            return Ok(());
        }
        let term = self.fence.claim_term()?;
        let envelope = ReplicaEnvelope {
            term,
            term_sequence: Some(TermSequence(0)),
            message: ReplicaBody::NoOp(proto::NoOp {
                src_msg_id: None,
                ..Default::default()
            }),
        };
        let logs = Arc::clone(&self.logs);
        let clock = Arc::clone(&self.clock);
        let block = self.partition.value().live().block_index();
        self.claiming = Some(Claim {
            term,
            observed: None,
            future: Box::pin(async move {
                logs.enqueue_replica(&envelope, block, clock())
                    .await?
                    .durable()
                    .await
            }),
        });
        Ok(())
    }
    pub(super) async fn claim_finished(
        &mut self,
        result: Result<crate::ReplicaMetadata>,
    ) -> Result<()> {
        let claim = self
            .claiming
            .take()
            .ok_or_else(|| invalid("Claim completed without an owned append"))?;
        let Ok(metadata) = result else {
            return Ok(());
        };
        if self.fence.highest_term() > claim.term
            || matches!(self.fence.position(), crate::TermPosition::Voided)
        {
            return Ok(());
        }
        if claim.observed == Some(metadata.position) {
            self.try_promote().await?;
        } else if metadata.position > self.read_position {
            self.claim = Some(metadata.position);
        }
        Ok(())
    }
    pub(super) async fn try_promote(&mut self) -> Result<()> {
        if !self.recognized_prefix {
            return Ok(());
        }
        if let Err(error) = self.promote().await {
            self.promotion_failed(error).await?;
        } else {
            self.status
                .send_modify(|status| status.promotion_failure = None);
        }
        Ok(())
    }

    pub(super) async fn promotion_failed(&mut self, error: Anomaly) -> Result<()> {
        let held = self.demote().await?;
        for held in held {
            self.apply_admitted(held).await?;
        }
        self.status
            .send_modify(|status| status.promotion_failure = Some(error));
        Ok(())
    }
    pub(super) async fn promote(&mut self) -> Result<()> {
        self.promote_term(self.fence.highest_term()).await
    }
    async fn promote_term(&mut self, term: Term) -> Result<()> {
        let progress = self.progress.current();
        let persisted = self
            .partition
            .value()
            .table_catalog()
            .block()
            .and_then(BlockCatalog::latest_completed_tx)
            .map(|key| key.tx_id);
        self.flush_timer = FlushTimer::new(now(), persisted, self.config.flush_timeout)?;
        let cancellation = self.cancellation.child_token();
        // Reopen from the installed source position after adopting an inherited block
        // or settling a recovered timed original.
        let source_tail = if self.pending_block.is_some()
            || self.waiting_for_checkpoint()
            || self.serving_holds_checkpoint()
            || self.default_erasure.is_some()
        {
            None
        } else {
            Some(self.logs.source_replay(progress.source_position).await?)
        };
        let (appender, pump) = ReplicaAppender::new(
            Arc::clone(&self.logs),
            Arc::clone(&self.resolve.memory),
            term,
            self.config.assertion_interval,
            cancellation.clone(),
            Arc::clone(&self.clock),
        );
        // Without a claim, the term's first appended record opens it.
        let pump = pump
            .starting_at(TermSequence(initial_term_sequence(
                self.logs.fences_writer_terms(),
            )))
            .with_execution_observer(self.resolve.execution_observer.clone());
        let pump = match self.resolve.execution_observer.clone() {
            Some(observer) => pump.with_durable_commit_observer(move |basis, lag| match basis {
                CommitLagBasis::Ordered => observer.record_durable_commit_lag(lag),
                CommitLagBasis::Staged => observer.record_staged_commit_lag(lag),
            }),
            None => pump,
        };
        let cycle = if self.pending_block.is_some() {
            BlockCycle::Cut
        } else {
            BlockCycle::Filling {
                rows: self.partition.value().live().block_row_count(),
            }
        };
        let recovery_write = self.next_recovery_write().await?;
        let produce_inherited = recovery_write.is_none() && self.pending_block.is_some();
        let confirmed = recovery_write.is_none() && !produce_inherited;
        let mut resolver = TxResolver::new(
            progress.tx_key,
            progress.source_position,
            progress.external_token.as_deref().map(<[u8]>::to_vec),
            &self.resolve.memory,
        )?;
        if self.prepares_local_interactive()
            && let Err(error) = resolver
                .initialize_receipt_clock(self.partition.snapshot(), &self.resolve)
                .await
        {
            tracing::warn!(database = %self.resolve.database, %error, "Interactive receipt clock is unavailable");
        }
        let job = pump
            .with_heartbeat(self.config.idle_heartbeat && !self.logs.has_exclusive_local_writers())
            .run(recovery_write.clone());
        let checkpoint_preparer = (self.serving.is_none()
            && self.serving_search.is_none()
            && self.default_erasure.is_none()
            && self
                .blocks
                .object_store()
                .checkpoint_publication_store()
                .is_some_and(rtdb_storage::LocalStore::checkpoint_segments))
        .then(|| CheckpointPreparer::new(&self.resolve.memory));
        self.leader = Some(LeaderState {
            term,
            resolver: Some(resolver),
            resolution: None,
            production: None,
            confirmed,
            activation: writer_activation(self.logs.fences_writer_terms()),
            checkpoint_preparer,
            recovery_write,
            held: VecDeque::new(),
            held_bytes: 0,
            cycle,
            pending: VecDeque::new(),
            source_tail,
            source_poll: None,
            source_head: None,
            waiting_strict_source: None,
            awaiting_placed: None,
            settling_placed: false,
            appender,
            job: Some(tokio::spawn(job)),
            cancellation,
            deferred_commands: VecDeque::new(),
            compactor_reset: None,
            trie_removals: Vec::new(),
            source_batch_end: None,
        });
        if produce_inherited {
            self.produce_pending()?;
        }
        self.activate_installed_writer();
        self.publish_status(self.role());
        Ok(())
    }
    pub(super) async fn demote(&mut self) -> Result<VecDeque<AdmittedReplica>> {
        self.deferred_cut = false;
        if let Some(serving) = &mut self.serving {
            serving.withdraw();
        }
        if let Some(mut leader) = self.leader.take() {
            leader.cancellation.cancel();
            drop(leader.compactor_reset.take());
            fail_pending(&mut leader.pending, term_ended());
            for command in leader.deferred_commands.drain(..) {
                command.fail(term_ended());
            }
            drop(leader.resolution.take());
            if let Some(resolver) = &mut leader.resolver {
                resolver.discard_staged();
            }
            let result = if let Some(job) = leader.job.take() {
                job.await.map_err(join_error).and_then(|result| result)
            } else {
                Ok(())
            };
            if let Some(production) = leader.production.take() {
                match production {
                    Production::Writing(_, future) => {
                        if future.await.is_ok() {
                            self.record_block_upload();
                        }
                    }
                    Production::Appending(_, future, _) => {
                        let _ = future.await;
                    }
                    Production::AwaitingReadback(..) => {}
                }
            }
            if let Some(preparer) = &mut leader.checkpoint_preparer {
                preparer.close().await;
            }
            self.publish_status(Role::Following);
            result?;
            return Ok(leader.held);
        }
        Ok(VecDeque::new())
    }
    pub(super) fn activate_installed_writer(&mut self) {
        let prefix_applied = self.applied_prefix.is_complete_at(self.read_position.0);
        if let Some(leader) = &mut self.leader {
            leader.activation = leader.activation.installed(
                leader.confirmed,
                self.recognized_prefix,
                prefix_applied,
                self.read_position.0,
                self.installed.map(|prefix| prefix.replica.0),
            );
        }
    }

    pub(super) fn role(&self) -> Role {
        self.leader
            .as_ref()
            .filter(|leader| leader.confirmed && leader.activation.is_active())
            .map_or(Role::Following, |leader| Role::Leading(leader.term))
    }

    async fn next_recovery_write(&mut self) -> Result<Option<Arc<PendingWrite>>> {
        let block = self.partition.value().live().block_index();
        if let Some(checkpoint) = self.historical_confirmations.front() {
            if self
                .blocks
                .require_confirmation_files(checkpoint, &self.cancellation)
                .await
                .is_ok()
            {
                if let Ok(write) =
                    PendingWrite::clone_message(&checkpoint.body, block, &self.resolve.memory)
                {
                    return Ok(Some(write));
                }
            }
            self.historical_confirmations.clear();
        }
        let Some(checkpoint) = &self.recovered_confirmation else {
            return Ok(None);
        };
        self.blocks
            .require_confirmation_files(checkpoint, &self.cancellation)
            .await?;
        PendingWrite::clone_message(&checkpoint.body, block, &self.resolve.memory).map(Some)
    }

    pub(super) async fn confirm_recovered_block(&mut self, record: &ReplicaRecord) -> Result<bool> {
        let required = self.logs.requires_checkpoint_digest();
        let mut historical = None;
        for (index, checkpoint) in self.historical_confirmations.iter().enumerate() {
            if checkpoint.matches(record, required)? {
                historical = Some(index);
                break;
            }
        }
        let current = match &self.recovered_confirmation {
            Some(checkpoint) => checkpoint.matches(record, required)?,
            None => false,
        };
        if historical.is_none() && !current {
            return Ok(false);
        }

        let own = if let Some(leader) = &self.leader {
            if let Some(write) = &leader.recovery_write {
                let sequence = write
                    .sequence()
                    .ok_or_else(|| invalid("Recovered block upload has no assigned sequence"))?;
                if record.envelope.term != leader.term
                    || record.envelope.term_sequence != Some(sequence)
                {
                    return Err(invalid(
                        "Recovered block upload does not match this term's pending confirmation",
                    ));
                }
                true
            } else {
                false
            }
        } else {
            false
        };

        if let Some(index) = historical {
            self.historical_confirmations.remove(index);
        }
        if current {
            self.observe_default_erasure_upload(record)?;
            self.recovered_confirmation = None;
        }
        if own {
            if let Err(error) = self.continue_recovery().await {
                self.promotion_failed(error).await?;
            }
        }
        Ok(true)
    }

    async fn continue_recovery(&mut self) -> Result<()> {
        let next = self.next_recovery_write().await?;
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        if let Some(write) = next {
            leader.appender.enqueue(Arc::clone(&write))?;
            leader.recovery_write = Some(write);
            return Ok(());
        }

        leader.recovery_write = None;
        leader.confirmed = self.pending_block.is_none();
        if self.pending_block.is_some() {
            self.produce_pending()?;
        }
        Ok(())
    }
}
