//! Dispatches admitted lifecycle orders and completes their durable transitions.

use super::*;

impl LifecycleDesk {
    /// Answers `request` under `caller`: the same pool scope and access question as an act, with
    /// no receipt, since a read changes nothing.
    pub async fn read(&self, caller: &CallerScope, request: LifecycleReadRequest) -> Result<LifecycleReadAnswer> {
        let LifecycleReadRequest { name, pool, read } = request;
        if !caller.admits_pool(&pool) {
            return Err(Anomaly::from_code(crate::errors::POOL_SCOPE, format!("Caller is not authorized to read pool {pool}")));
        }
        if !self.authorizer.admits(caller.principal(), LifecycleTarget::Name(&name), LifecycleVerb::Read).await? {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller is not authorized to read this database's lifecycle"));
        }
        self.dispatcher.read(&pool, read).await
    }

    pub(super) async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        match act {
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::RetireIfEmpty } => {
                let position = self.records.retire_route_pool(&self.cell, &pool).await?;
                Ok(LifecycleOutcome::PoolRetired { pool, position })
            }
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::BeginDrain } => {
                use crate::records::JournalReply;
                match self.records.drain_route_pool(&self.cell, &pool).await? {
                    JournalReply::Draining(position) => Ok(LifecycleOutcome::PoolDraining { pool, position }),
                    JournalReply::Retired(position) => Ok(LifecycleOutcome::PoolRetired { pool, position }),
                    JournalReply::Settled => Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "The appender did not answer the drain request")),
                }
            }
            other => self.dispatcher.dispatch(pool, other).await,
        }
    }

    pub(super) async fn prepare_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool,
        route_generation: crate::records::RouteGeneration, retry: &ReceiptKey,
    ) -> Result<LifecycleOutcome> {
        let reservation = self.records.reserve_route_move(
            &self.cell, pool, &to_pool, db, route_generation, &Relocation::Lifecycle(retry.clone()),
        ).await;
        // Another caller can complete the receipt while this one is preparing the same retry.
        let key = self.records.receipt_key(pool, retry)?;
        if let Some(recorded) = self.records.receipts().read(&key).await?.and_then(|record| record.value.outcome) {
            return Ok(recorded);
        }
        let route_generation = reservation?;
        self.execute_admitted_pool_move(pool, name, db, to_pool, route_generation).await
    }

    pub(crate) async fn execute_admitted_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool, route_generation: RouteGeneration,
    ) -> Result<LifecycleOutcome> {
        let moved = self.dispatcher.dispatch(
            pool, LifecycleAct::MovePool { db, to_pool: to_pool.clone() },
        ).await?;
        if !matches!(&moved, LifecycleOutcome::Moved { to_pool: moved_to, .. } if *moved_to == to_pool) {
            return Ok(moved);
        }
        let adopted = self.dispatcher.dispatch(&to_pool, LifecycleAct::Adopt { name, db, from_pool: pool.clone() }).await?;
        let end_position = match adopted {
            LifecycleOutcome::Moved { to_pool: adopted_in, end_position, .. } if adopted_in == to_pool => end_position,
            other => return Ok(other),
        };
        Ok(LifecycleOutcome::PoolMoved { database: db, to_pool, end_position, route_generation })
    }

    pub(crate) async fn finish_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool, relocation: &Relocation,
    ) -> Result<()> {
        if self.records.publish_route_move(&self.cell, pool, db, relocation).await? {
            self.dispatcher.dispatch(pool, LifecycleAct::MarkMoved { name, db, to_pool }).await?;
            self.records.release_route_move(&self.cell, pool, db, relocation).await?;
        }
        Ok(())
    }

    /// Claims `ForkDisposition::Attaching { binding }` for `child` after verifying that the
    /// `reservation_receipt` belongs to `caller`, has not expired past `watermark`, and admits
    /// attaching `child`.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn claim_attach(
        &self,
        caller: &CallerScope,
        pool: &Pool,
        child: Db,
        name: Option<&DatabaseName>,
        reservation_receipt: &ReceiptKey,
        audience: &rtdb_value::tenant::TenantSelectors,
        watermark: i64,
    ) -> Result<()> {
        if reservation_receipt.principal != caller.principal() {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller does not own this fork reservation"));
        }
        let name = name.map(DatabaseName::as_str);
        let state = match self.records.fork_disposition(pool, child).await? {
            Some(existing) => existing.value,
            None => {
                if reservation_receipt.issued_at_millis <= watermark {
                    return Err(Anomaly::from_code(crate::errors::FORK_NEVER_ADMITTED, "Fork reservation receipt has expired"));
                }
                let receipt = self
                    .records
                    .receipts()
                    .read(&self.records.receipt_key(pool, reservation_receipt)?)
                    .await?
                    .map(|tagged| tagged.value);
                let Some(LifecycleOutcome::Forked { birth_bytes, .. }) = receipt
                    .filter(|record| record.planned == Some(child)
                        && record.outcome.as_ref().is_some_and(|outcome| outcome.admits_fork(child)))
                    .and_then(|record| record.outcome)
                else {
                    return Err(Anomaly::from_code(crate::errors::FORK_NEVER_ADMITTED, "Fork reservation has no admitted fork receipt for this child"));
                };
                let parent = self.records.named(&self.cell, child).await?
                    .and_then(|birth| birth.value.fork_source).map(|origin| origin.parent)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::FORK_NEVER_ADMITTED, "The child has no prepared source"))?;
                let source = self.records.binding(&self.cell, parent).await?
                    .ok_or_else(|| Anomaly::from_code(crate::errors::ACCESS_DENIED, "No published fork source admits the requested audience"))?;
                if !source.access.contains_audience(audience) {
                    return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "The requested audience exceeds the fork source audience"));
                }
                let binding = ForkPublication {
                    name: name.map(str::to_owned),
                    audience: audience.clone(),
                    owner: reservation_receipt.clone(),
                    birth_bytes,
                };
                let claim = ForkDisposition::Attaching { binding: binding.clone() };
                match self.records.put_fork_disposition(pool, child, None, &claim).await? {
                    CasOutcome::Applied(_) => claim,
                    CasOutcome::Conflict => self
                        .records
                        .fork_disposition(pool, child)
                        .await?
                        .map(|existing| existing.value)
                        .ok_or_else(|| {
                            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition moved under attach; retry")
                        })?,
                }
            }
        };
        match state {
            ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork")),
            ForkDisposition::Attaching { binding: prior } | ForkDisposition::Attached { binding: prior, .. }
                if prior.owner == *reservation_receipt && prior.name.as_deref() == name && prior.audience == *audience =>
            {
                Ok(())
            }
            ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork reservation is already attached under another binding")),
        }
    }

    /// Dispatches `LifecycleAct::Attach` when `ForkDisposition::Attaching` stands, then advances it to
    /// `ForkDisposition::Attached`; an exact retry replays the original publication.
    pub(super) async fn complete_attach(&self, pool: &Pool, placement: &Pool, name: Option<DatabaseName>, child: Db) -> Result<LifecycleOutcome> {
        let prior = self.records.fork_disposition(pool, child).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition vanished before attach dispatch; retry")
        })?;
        let name_ref = name.as_ref().map(DatabaseName::as_str);
        let binding = match prior.value {
            ForkDisposition::Attached { binding, pool, writer_epoch } if binding.name.as_deref() == name_ref => {
                return Ok(LifecycleOutcome::Created {
                    database: child,
                    writer_epoch,
                    pool,
                    birth_bytes: binding.birth_bytes,
                });
            }
            ForkDisposition::Attaching { binding } if binding.name.as_deref() == name_ref => binding,
            ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => {
                return Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
            }
            _ => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork disposition changed under attach"));
            }
        };
        if *placement != *pool {
            let domain = self.records.pool_domain(pool).await?;
            let class = self.records.pool_class(pool).await?;
            if domain.is_none() || class.is_none() || self.records.pool_domain(placement).await? != domain
                || self.records.pool_class(placement).await? != class
            {
                return Err(Anomaly::from_code(crate::errors::MOVE_CONFLICT, "Fork placement must stay in the preparation pool's storage domain and class"));
            }
        }
        let destination = self.records.reserve_birth_pool(&self.cell, placement, child).await?;
        if let Some(name) = name.as_ref() {
            self.records.reserve_create_name(&self.cell, &destination, name.as_str(), child).await?;
        }
        if destination != *pool && self.records.read_route(&self.cell, child).await?.is_none() {
            let moved = self.execute_admitted_pool_move(pool, None, child, destination.clone(), RouteGeneration::FIRST).await?;
            if !matches!(moved, LifecycleOutcome::PoolMoved { .. }) {
                return Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "The prepared fork was not adopted"));
            }
        }
        let outcome = self.dispatcher.dispatch(&destination, LifecycleAct::Attach { name, db: child }).await?;
        let LifecycleOutcome::Created { database, mut writer_epoch, pool: created_pool, .. } = outcome else {
            return Ok(outcome);
        };
        if database != child || created_pool != destination {
            return Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "Fork attachment answered a different placement"));
        }
        if destination != *pool {
            self.dispatcher.dispatch(pool, LifecycleAct::MarkMoved { name: None, db: child, to_pool: destination }).await?;
        }
        let birth_bytes = binding.birth_bytes.clone();
        let current = self.records.fork_disposition(pool, child).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition vanished during attach; retry")
        })?;
        match current.value {
            ForkDisposition::Attaching { binding: held } if held == binding => {
                let next = ForkDisposition::Attached { binding, pool: created_pool.clone(), writer_epoch };
                if self.records.put_fork_disposition(pool, child, Some(&current.tag), &next).await? == CasOutcome::Conflict {
                    return Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition moved while finalizing attach; retry"));
                }
            }
            ForkDisposition::Attached { binding: held, pool: recorded_pool, writer_epoch: recorded_epoch }
                if held == binding && recorded_pool == created_pool =>
            {
                writer_epoch = recorded_epoch;
            }
            _ => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork disposition changed under attach"));
            }
        }
        Ok(LifecycleOutcome::Created { database, writer_epoch, pool: created_pool, birth_bytes })
    }
}
