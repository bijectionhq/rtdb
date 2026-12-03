use rtdb_format::envelope::chained::ChainedBody;

use super::*;

impl ReplicationDriver {
    pub(super) fn lead_after_empty_read(&mut self, record_count: usize) -> Result<()> {
        if replica_read_is_empty(record_count) && !self.cancellation.is_cancelled() {
            self.start_claim()?;
        }
        Ok(())
    }
    pub(super) fn start_claim(&mut self) -> Result<()> {
        if !self.recognized_prefix || self.applied_position != self.read_position {
            return Ok(());
        }
        if self.logs.placed_transfer().is_some_and(|transfer| {
            self.read_position.after_offset(self.logs.replica_epoch) < transfer.through
        }) {
            return Ok(());
        }
        if !should_start_claim(
            false,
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
        self.claiming = Some(Claim {
            term,
            observed: None,
            future: Box::pin(async move {
                logs.enqueue_replica(&envelope, clock())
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
        let current = self.fence.highest_term();
        if current > claim.term
            || (current == claim.term && matches!(self.fence.position(), crate::TermPosition::Voided))
        {
            return Ok(());
        }
        if let Some(observed) = claim.observed.filter(|observed| observed.position == metadata.position) {
            if observed != metadata {
                return Err(invalid("The durable receipt differs from the admitted claim"));
            }
            self.try_promote().await?;
        } else if metadata.position > self.read_position {
            self.claim = Some(AwaitedClaim { term: claim.term, committed: metadata });
        }
        Ok(())
    }
    pub(super) async fn try_promote(&mut self) -> Result<()> {
        if !self.recognized_prefix || self.applied_position != self.read_position {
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
        self.finish_term_replay().await?;
        self.status
            .send_modify(|status| status.promotion_failure = Some(error));
        Ok(())
    }
    pub(super) async fn promote(&mut self) -> Result<()> {
        self.promote_term(self.fence.highest_term()).await
    }
    async fn promote_term(&mut self, term: Term) -> Result<()> {
        let progress = self.progress.current();
        let cancellation = self.cancellation.child_token();
        // Reopen from the installed source position after settling a recovered timed original.
        let source_tail = if self.waiting_for_checkpoint()
            || self.serving_holds_source()
        {
            None
        } else {
            Some(self.logs.source_replay(progress.source_position).await?)
        };
        // The term sequences the log from its tip: the claim, and any fenced record a deposed writer appended after it.
        let tip = self.logs.latest_replica_position()?;
        if tip < self.read_position {
            return Err(invalid("The observed replica head precedes the admitted claim"));
        }
        let tip = crate::open::kernel_prefix(tip, &self.logs)?;
        let next = tip.0.checked_add(1).map(rtdb_types::kernel::Pos)
            .ok_or_else(|| invalid("The replica log has no position left"))?;
        let (appender, pump) = ReplicaAppender::new(
            Arc::clone(&self.logs),
            Arc::clone(&self.resolve.memory),
            term,
            next,
            self.config.assertion_interval,
            cancellation.clone(),
            Arc::clone(&self.clock),
        );
        let pump = pump.with_execution_observer(self.resolve.execution_observer.clone()).chained_from(self.fold.header());
        let pump = match self.resolve.execution_observer.clone() {
            Some(observer) => pump.with_durable_commit_observer(move |basis, lag| match basis {
                CommitLagBasis::Ordered => observer.record_durable_commit_lag(lag),
                CommitLagBasis::Staged => observer.record_staged_commit_lag(lag),
            }),
            None => pump,
        };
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
            .run();
        self.leader = Some(LeaderState {
            term,
            resolver: Some(resolver),
            resolution: None,
            flushing: None,
            confirmed: true,
            held: VecDeque::new(),
            held_bytes: 0,
            retirement: None,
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
            source_batch_end: None,
        });
        if rtdb_format::raises_format_floor(self.fold.meta().format_floor()) {
            let floor = ChainedBody::FormatFloor { version: rtdb_format::FORMAT_VERSION };
            self.leader.as_mut().ok_or_else(term_ended)?.enqueue_kernel(floor, None, &self.resolve.memory)?;
        }
        if self.flush_due() {
            self.start_flush()?;
        }
        self.publish_status(self.role());
        Ok(())
    }
    pub(super) async fn finish_term_replay(&mut self) -> Result<()> {
        for record in self.demote().await? {
            self.apply_deferred(record).await?;
        }
        Ok(())
    }

    pub(super) async fn demote(&mut self) -> Result<VecDeque<DeferredReplica>> {
        if let Some(serving) = &mut self.serving {
            serving.withdraw();
        }
        if let Some(mut leader) = self.leader.take() {
            leader.cancellation.cancel();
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
            // A cut's files that no Publish names are orphans, reclaimed by the collector.
            drop(leader.flushing.take());
            self.publish_status(Role::Following);
            result?;
            return Ok(leader.held);
        }
        Ok(VecDeque::new())
    }
    pub(super) fn role(&self) -> Role {
        self.leader
            .as_ref()
            .filter(|leader| leader.confirmed)
            .map_or(Role::Following, |leader| Role::Leading(leader.term))
    }
}
