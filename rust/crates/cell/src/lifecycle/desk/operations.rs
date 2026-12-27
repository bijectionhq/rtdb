//! Dispatches admitted lifecycle orders and completes their durable transitions.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operations_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operations_w29_step;

use std::convert::Infallible;

use rtdb_cell_records::standing::ReceiptKey;
use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_value::error::{AfterApply, ConflictKind, Kind};

use super::*;
use super::admission::ReceiptClaim;
use super::attach_run;
use super::move_order::{
    self, CarryAct, CarryTold, Carried, Judge, RouteAct, RouteTold, RouteUnfinished, Settled, Unfinished,
};
use rtdb_cell_records::records::fork_step::{AttachStart, AttachStep, Reservation};
use rtdb_cell_records::records::{AttachName, MoveAdmission, MoveReservation, NamedMove, NamedRecord, RouteMoveAdmission};
use rtdb_effects::plan::drive;
use rtdb_store::register::Tagged;
use operations_w29_step::{Closing, Register};

/// What a failed act of a move's first half says. After these failures the source may exclude the move, and it is asked.
fn not_carried(error: Anomaly) -> CarryTold<LifecycleOutcome, Anomaly> {
    if error.is_gone() || error.code.is_one_of(&[
        STANDING_STATE, rtdb_writer::errors::WRITER_QUARANTINED, rtdb_log::errors::HEAD_MOVED, rtdb_cell_records::errors::MOVE_CONFLICT,
    ]) {
        CarryTold::Excluded(error)
    } else {
        CarryTold::Failed(error)
    }
}

/// What the source says of the fence of `db` for the pool `to`.
fn fenced(answer: &LifecycleOutcome, db: Db, to: &Pool) -> CarryTold<LifecycleOutcome, Anomaly> {
    match answer {
        LifecycleOutcome::Moved { database, to_pool, end_position }
            if operations_w29_step::confirms_move(*database == db, to_pool == to) => CarryTold::Fenced(*end_position),
        _ => CarryTold::Odd,
    }
}

/// What the route follows after a move that ended with `outcome`.
fn settled(outcome: &LifecycleOutcome) -> Settled {
    match outcome {
        LifecycleOutcome::PoolMoved { .. } => Settled::Moved,
        LifecycleOutcome::Refused { .. } => Settled::Refused,
        _ => Settled::Other,
    }
}

impl LifecycleDesk {
    /// Opens the local loss birth referenced by an already admitted restore receipt.
    pub async fn restore_loss_birth(&self, receipt: &rtdb_cell_records::records::RestoreReceipt) -> Result<Vec<u8>> {
        use rtdb_history::lineage::restore::RestoreCutProof;

        let scope = &receipt.successor;
        let declared = receipt.restored.as_ref().is_some_and(|cut| cut.proof == RestoreCutProof::DeclaredLoss);
        if !operations_step::names_local_loss(scope.cell == self.cell, declared) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "Restore receipt does not name a local loss birth"));
        }
        let read = LifecycleRead::ForkBirth { child: scope.r#ref.database_id, log_cut: None };
        match self.dispatcher.read(&scope.pool, read, &DispatchBudget::standard(&self.monotonic)).await? {
            LifecycleReadAnswer::ForkBirth(Some(bytes)) | LifecycleReadAnswer::ForkEnded { birth: Some(bytes), .. } => Ok(bytes),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "The local loss birth has no signed opening")),
        }
    }

    /// Answers `request` under `caller`: the same pool scope as an act, with
    /// no receipt, since a read carries out no order of its caller.
    pub async fn read(&self, caller: &CallerScope, request: LifecycleReadRequest) -> Result<LifecycleReadAnswer> {
        self.read_until(caller, request, &DispatchBudget::standard(&self.monotonic)).await
    }

    pub(crate) async fn read_until(
        &self, caller: &CallerScope, request: LifecycleReadRequest, budget: &DispatchBudget,
    ) -> Result<LifecycleReadAnswer> {
        let LifecycleReadRequest { pool, read } = request;
        if caller.in_pool(&pool, None) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::POOL_SCOPE, format!("Caller is not authorized to read pool {pool}")));
        }
        self.dispatcher.read(&pool, read, budget).await
    }

    /// Hands a decision about the legal holds on a lost log's remains to a node of `pool`. It carries no receipt: the record
    /// of the loss answers an exact repeat and refuses any other decision.
    pub async fn decide_loss_holds(
        &self, caller: &CallerScope, pool: &Pool, loss: LossNamed, decision: LossHoldDecision,
    ) -> Result<LossHoldsAnswer> {
        if caller.in_pool(pool, None) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::POOL_SCOPE, format!("Caller is not authorized to act on pool {pool}")));
        }
        let act = LifecycleAct::DecideLossHolds { loss, decision };
        match self.dispatch(pool, act, &DispatchBudget::standard(&self.monotonic)).await? {
            LifecycleOutcome::LossHolds(answer) => Ok(answer),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "The pool did not answer what became of the decision")),
        }
    }

    /// Refuses the birth of `db` with [`BIRTH_ENDED_UNBORN`] when the caller of `owner` reserved it with this `request` and it
    /// ended unborn. Any other order goes on and gets the answer that an id in use gives, so nobody learns of a birth that is
    /// not its own.
    ///
    /// [`BIRTH_ENDED_UNBORN`]: rtdb_cell_records::errors::BIRTH_ENDED_UNBORN
    pub(crate) async fn refuse_ended_unborn(&self, db: Db, owner: &rtdb_cell_records::records::RetryId, request: &str) -> Result<()> {
        // Disposal records the end before it deletes the birth record, so reading them in this order misses neither.
        let ended = match self.records.named(&self.cell, db).await?.map(|birth| birth.value.provisioned) {
            Some(Some(reserved)) if reserved.owned_by(owner) && reserved.request == request =>
                self.dispatcher.ended_unborn(&reserved.pool, db).await?,
            Some(_) => false,
            None => self.records.unborn_birth(&self.cell, db).await?.is_some_and(|unborn| unborn.was_ordered_by(db, owner, request)),
        };
        if ended {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::BIRTH_ENDED_UNBORN,
                format!("The birth of {db} ended before the database was born, and its id is spent; create under another id")));
        }
        Ok(())
    }

    /// Reserves the birth of `db` in `pool`: arms the timer that ends it if no attempt finishes it, then writes its birth
    /// `record`, unless one stands. An attempt that stalls between the two writes no record that the timer can no longer find.
    ///
    /// The pool is read again between the two. A pool drains before the scan that lets it retire, so either that scan finds the
    /// timer or this read finds the drain, and no birth is recorded in a retired pool.
    pub(crate) async fn reserve_birth(&self, pool: &Pool, db: Db, record: &NamedRecord) -> Result<()> {
        let reserved = async {
            self.dispatcher.arm_birth(pool, db, &DispatchBudget::standard(&self.monotonic)).await?;
            self.records.require_open_route_pool(&self.cell, pool).await?;
            self.records.create_named(&self.cell, db, record).await.map(drop)
        };
        // Polled first, so an attempt that slept past its bound writes nothing.
        tokio::select! {
            biased;
            () = self.monotonic.sleep(crate::lifecycle::BIRTH_RECORDED_WITHIN) => Err(Anomaly::from_code(
                rtdb_cell_records::errors::ACT_OUTCOME, "The reservation of the birth outlived its bound; retry",
            )),
            reserved = reserved => reserved,
        }
    }

    pub(super) async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        if budget.expired() { return Err(crate::lifecycle::dispatch_unavailable()); }
        match act {
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::RetireIfEmpty } => {
                let position = self.records.retire_route_pool(&self.cell, &pool).await?;
                Ok(LifecycleOutcome::PoolRetired { pool, position })
            }
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::BeginDrain } => {
                use rtdb_cell_records::records::JournalReply;
                match self.records.drain_route_pool(&self.cell, &pool).await? {
                    JournalReply::Draining(position) => Ok(LifecycleOutcome::PoolDraining { pool, position }),
                    JournalReply::Retired(position) => Ok(LifecycleOutcome::PoolRetired { pool, position }),
                    JournalReply::Settled => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "The appender did not answer the drain request")),
                }
            }
            other => self.dispatcher.dispatch(pool, other, budget).await,
        }
    }

    pub(crate) async fn move_named(
        &self, caller: &CallerScope, name: DatabaseName, destination: Pool, now_millis: i64, budget: &DispatchBudget,
    ) -> Result<(Pool, RouteGeneration)> {
        if caller.in_pool(&destination, None) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::POOL_SCOPE, "Caller is not authorized for the destination pool"));
        }
        let (source, receipt) = match self.records.select_named_move(
            &self.cell, name.as_str(), &destination, caller.principal(),
        ).await? {
            NamedMove::AtTarget(route) => return Ok((route.pool, route.generation)),
            NamedMove::Open(source) => (source, ReceiptKey {
                issued_at_millis: now_millis,
                principal: caller.principal().to_owned(),
                key: crate::fresh_uuid(self.entropy())?.to_string(),
            }),
            NamedMove::Selected { source, receipt } => (source, receipt),
        };
        let request = LifecycleRequest::MovePool {
            name: Some(name),
            from_pool: source.pool,
            to_pool: destination,
            db: source.database,
            route_generation: source.generation,
        };
        match self.admit_until(caller, &receipt, now_millis, request, budget).await? {
            LifecycleOutcome::PoolMoved { to_pool, route_generation, .. } => {
                Ok((to_pool, route_generation))
            }
            LifecycleOutcome::Refused { message, .. } => Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, message)),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Pool move returned without a route decision")),
        }
    }

    pub(super) async fn settle_pool_move(
        &self, name: Option<DatabaseName>, source: Pool, destination: Pool, database: Db,
        generation: RouteGeneration, receipt: &ReceiptKey, now_millis: i64, fingerprint: [u8; 32], budget: &DispatchBudget,
    ) -> Result<LifecycleOutcome> {
        self.settle_judged_move(
            Judge::Excluded, name, source, destination, database, generation, receipt, now_millis, fingerprint, budget,
        ).await
    }

    /// [`Self::settle_pool_move`], and `judge` says when a move that failed is put to its source.
    #[allow(clippy::too_many_arguments)]
    async fn settle_judged_move(
        &self, judge: Judge, name: Option<DatabaseName>, source: Pool, destination: Pool, database: Db,
        generation: RouteGeneration, receipt: &ReceiptKey, now_millis: i64, fingerprint: [u8; 32], budget: &DispatchBudget,
    ) -> Result<LifecycleOutcome> {
        let relocation = Relocation::Lifecycle(receipt.clone());
        let order = &relocation;
        let pool = &source;
        let to = &destination;
        let name_ref = &name;
        let settlement = self.with_receipt(
            pool, receipt, now_millis, fingerprint, ReceiptHome::Routed(database), ReceiptClaim::Move(database),
            |_, _| async move {
                match self.records.reserve_route_move(
                    &self.cell, pool, to, database, generation, order,
                    MoveAdmission::Order { name: name_ref.as_ref().map(DatabaseName::as_str) },
                ).await? {
                    MoveReservation::Selected(selected) => {
                        let authority = MoveAuthority::Route(selected);
                        // The recovery of the moves takes a selected one to its end, whatever fails here.
                        let carried: AfterApply<LifecycleOutcome> = async {
                            match self.carry_move(pool, name_ref.clone(), database, to, &authority, judge, budget).await {
                                Ok(outcome) => Ok(outcome),
                                Err(error) => {
                                    let key = self.records.receipt_key(pool, receipt)?;
                                    let recorded = self.records.receipts().read(&key).await?
                                        .filter(|record| record.value.request_fingerprint == fingerprint)
                                        .and_then(|record| record.value.outcome);
                                    Ok(recorded.ok_or(error)?)
                                }
                            }
                        }.await;
                        Ok(carried?)
                    }
                    MoveReservation::Lost => Ok(LifecycleOutcome::Refused {
                        code: rtdb_cell_records::errors::MOVE_CONFLICT.name.to_owned(),
                        message: format!("{database} has a different route or move"),
                    }),
                }
            },
        ).await.map_err(Anomaly::from);
        let outcome = match settlement {
            Ok(outcome) => outcome,
            Err(error) if error.code == rtdb_cell_records::errors::RECEIPT_EXPIRED => {
                match self.resume_expired_pool_move(
                    judge, pool, name_ref, to, database, generation, receipt, order, now_millis, fingerprint, budget,
                ).await {
                    Ok(Some(outcome)) => outcome,
                    Ok(None) => return Err(error),
                    Err(resume) => {
                        tracing::warn!(%database, code = %resume.code, "Could not settle the selected pool move");
                        return Err(error);
                    }
                }
            }
            Err(error) => return Err(error),
        };
        let settled = settled(&outcome);
        self.settle_route(settled, pool, name, database, to, order, budget).await.map_err(|error| match settled {
            Settled::Moved => error.with_prior_use_unknown(),
            Settled::Refused | Settled::Other => error,
        })?;
        Ok(outcome)
    }

    /// Finishes a lifecycle move that no client came back for. It acts under the order, principal and request that the
    /// receipt records, so it authorizes nothing new, and it takes the steps that a retry of that client takes. Every step
    /// either repeats without effect or is decided by one compare-and-set, so a client may retry at the same time.
    ///
    /// Nobody serves a database that its source fenced. So where this attempt fails too, the source takes the database back
    /// unless the destination adopted it, and the client hears of a refused Move.
    pub async fn resume_recorded_move(
        &self, found: &rtdb_cell_records::records::UnfinishedMove, now_millis: i64, budget: &DispatchBudget,
    ) -> Result<()> {
        let source = &found.source;
        let Relocation::Lifecycle(order) = &found.order else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "No client ordered the Move"));
        };
        let key = self.records.receipt_key(&source.pool, order)?;
        let Some(receipt) = self.records.receipts().read(&key).await?.map(|record| record.value)
            .filter(|record| record.planned == Some(source.database))
        else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "The Move has no receipt"));
        };
        let recorded = self.records.binding(&self.cell, source.database).await?.and_then(|binding| binding.birth.name)
            .map(|name| DatabaseName::parse(&name)).transpose()?;
        for name in [recorded, None] {
            let request = LifecycleRequest::MovePool {
                name: name.clone(), from_pool: source.pool.clone(), to_pool: found.to.clone(), db: source.database,
                route_generation: source.generation,
            };
            let fingerprint = request.fingerprint()?;
            if fingerprint == receipt.request_fingerprint {
                return self.settle_judged_move(
                    Judge::Always, name, source.pool.clone(), found.to.clone(), source.database, source.generation, order,
                    now_millis, fingerprint, budget,
                ).await.map(drop);
            }
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::RETRY_CONFLICT, "The Move's receipt records another request"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn resume_expired_pool_move(
        &self, judge: Judge, source: &Pool, name: &Option<DatabaseName>, destination: &Pool, database: Db,
        generation: RouteGeneration, receipt: &ReceiptKey, relocation: &Relocation,
        now_millis: i64, fingerprint: [u8; 32], budget: &DispatchBudget,
    ) -> Result<Option<LifecycleOutcome>> {
        let key = self.records.receipt_key(source, receipt)?;
        let Some(record) = self.records.receipts().read(&key).await? else { return Ok(None) };
        if record.value.request_fingerprint != fingerprint {
            return Ok(None);
        }
        let outcome = match record.value.outcome {
            Some(outcome) => outcome,
            None => {
                let MoveReservation::Selected(selected) = self.records.reserve_route_move(
                    &self.cell, source, destination, database, generation, relocation, MoveAdmission::Resume,
                ).await? else { return Ok(None) };
                let authority = MoveAuthority::Route(selected);
                let end = self.carry_move(source, name.clone(), database, destination, &authority, judge, budget).await?;
                self.complete_receipt(source, receipt, now_millis, fingerprint, end).await?
            }
        };
        Ok(Some(outcome))
    }

    /// Takes the head of a selected move from its source to its destination, in the order of [`move_order::carry`]. An error says
    /// that the move is neither made nor refused, so it can still be made.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn carry_move(
        &self, source: &Pool, name: Option<DatabaseName>, database: Db, destination: &Pool, authority: &MoveAuthority, judge: Judge,
        budget: &DispatchBudget,
    ) -> Result<LifecycleOutcome> {
        let name = &name;
        let port = |act| async move {
            Ok::<_, Infallible>(self.carry_act(act, source, name.as_ref(), database, destination, authority, budget).await)
        };
        let Ok(end) = drive(move_order::carry(judge), port).await;
        match end {
            Ok(Carried::Moved(end_position)) => Ok(LifecycleOutcome::PoolMoved {
                database, to_pool: destination.clone(), end_position,
                route_generation: operations_step::moved_generation(route_generation(authority), RouteGeneration::FIRST),
            }),
            Ok(Carried::Refused(refusal)) => Ok(refusal),
            Err(Unfinished::Failed(error)) => Err(error),
            Err(Unfinished::NoCut) =>
                Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Pool move did not return a prepared source")),
            Err(Unfinished::OtherCut) =>
                Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Pool adopt did not confirm the prepared source")),
        }
    }

    /// Carries out one act of the first half of a move and tells what the answer says. An answer that names another database or
    /// pool confirms nothing.
    #[allow(clippy::too_many_arguments)]
    async fn carry_act(
        &self, act: CarryAct, source: &Pool, name: Option<&DatabaseName>, db: Db, to: &Pool, authority: &MoveAuthority,
        budget: &DispatchBudget,
    ) -> CarryTold<LifecycleOutcome, Anomaly> {
        let (authority, to_pool) = (authority.clone(), to.clone());
        match act {
            CarryAct::Fence => match self.dispatcher.dispatch(source, LifecycleAct::MovePool { db, to_pool, authority }, budget).await {
                Ok(answer) => fenced(&answer, db, to),
                Err(error) => not_carried(error),
            },
            CarryAct::Adopt => {
                let act = LifecycleAct::Adopt { name: name.cloned(), db, from_pool: source.clone(), authority };
                match self.dispatcher.dispatch(to, act, budget).await {
                    Ok(LifecycleOutcome::Moved { database, to_pool, end_position }) if database == db && to_pool == *to =>
                        CarryTold::Adopted(end_position),
                    Ok(_) => CarryTold::Odd,
                    // The source is fenced by now, so the order had an effect whatever the destination says of its own part.
                    Err(error) => not_carried(error.with_prior_use_unknown()),
                }
            }
            CarryAct::Refuse => self.refuse_carried(source, db, to_pool, authority, budget).await,
        }
    }

    /// The refusal of an admitted move once its source excludes it for good. Only this answer lets a desk release the route.
    async fn refuse_carried(
        &self, source: &Pool, db: Db, to_pool: Pool, authority: MoveAuthority, budget: &DispatchBudget,
    ) -> CarryTold<LifecycleOutcome, Anomaly> {
        let told: CarryTold<LifecycleOutcome, Anomaly> =
            match self.dispatcher.dispatch(source, LifecycleAct::RefuseMove { db, to_pool, authority }, budget).await {
                Ok(refused @ LifecycleOutcome::Refused { .. }) => CarryTold::Refused(refused),
                Ok(_) => CarryTold::Odd,
                Err(error) => {
                    tracing::debug!(%db, code = %error.code, "The source did not refuse the Move");
                    CarryTold::Failed(error)
                }
            };
        told
    }

    /// Lets the route follow what the caller recorded of the move `order`, in the order of [`move_order::settle`]. A recorded
    /// adoption is published, marked at the source and released. A move that its source refused gives the route back.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn settle_route(
        &self, settled: Settled, source: &Pool, name: Option<DatabaseName>, database: Db, destination: &Pool, order: &Relocation,
        budget: &DispatchBudget,
    ) -> Result<()> {
        let Some(first) = move_order::settle(settled) else { return Ok(()) };
        let name = &name;
        let port = |act| async move {
            let told = self.route_act(act, source, name.as_ref(), database, destination, order, budget).await;
            Ok::<_, Infallible>(told.unwrap_or_else(RouteTold::Failed))
        };
        let Ok(end) = drive(first, port).await;
        end.map_err(|unfinished| match unfinished {
            RouteUnfinished::Failed(error) => error,
            RouteUnfinished::OtherMark =>
                Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "The source marker confirmed a different move"),
        })
    }

    /// Carries out one act of the second half of a move. An error says nothing of whether the act landed.
    #[allow(clippy::too_many_arguments)]
    async fn route_act(
        &self, act: RouteAct<RouteMoveAdmission>, source: &Pool, name: Option<&DatabaseName>, db: Db, to: &Pool, order: &Relocation,
        budget: &DispatchBudget,
    ) -> Result<RouteTold<RouteMoveAdmission, Anomaly>> {
        Ok(match act {
            // An adopted move leaves its route slot only published and marked, so without it another control finished the move.
            RouteAct::Publish => match self.records.publish_route_move(&self.cell, source, db, order).await? {
                Some(admission) => RouteTold::Published(admission),
                None => RouteTold::Over,
            },
            RouteAct::Mark(admission) => {
                let authority = MoveAuthority::Route(admission);
                let act = LifecycleAct::MarkMoved { name: name.cloned(), db, to_pool: to.clone(), authority };
                match self.dispatcher.dispatch(source, act, budget).await? {
                    LifecycleOutcome::MoveMarked { database, to_pool } if database == db && to_pool == *to => RouteTold::Marked,
                    _ => RouteTold::Odd,
                }
            }
            RouteAct::Ask => {
                if self.records.holds_move_reservation(&self.cell, db, order).await? { RouteTold::Held } else { RouteTold::Over }
            }
            RouteAct::Release => {
                self.records.release_route_move(&self.cell, source, db, order).await?;
                RouteTold::Released
            }
            RouteAct::Abort => {
                self.records.abort_admitted_move(&self.cell, db, source, order).await?;
                RouteTold::Aborted
            }
        })
    }

    /// Claims `ForkDisposition::Claimed { binding }` for `child` after verifying that the
    /// `reservation_receipt` belongs to `caller`, has not expired, and admits attaching `child`. A child that this
    /// reservation did not fork is refused as one that never was, whatever became of it. One whose fork is not prepared yet is
    /// refused as busy: its birth record stands behind its timer, so the fork is prepared or expires. The claim records
    /// `placement` before the attach changes anything. A retry that names another one follows the recorded one.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn claim_attach(
        &self,
        caller: &CallerScope,
        pool: &Pool,
        child: Db,
        expected: ForkSource,
        feed_key: &[u8],
        name: Option<&DatabaseName>,
        reservation_receipt: &ReceiptKey,
        audience: &rtdb_domain::tenant::TenantSelectors,
        declared: &rtdb_domain::tenant::ExplicitCeilings,
        placement: &Pool,
        copy: Option<crate::lifecycle::copy_export::CopyAttachPermit>,
    ) -> Result<()> {
        if caller.in_pool(pool, Some(reservation_receipt)) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "Caller does not own this fork reservation"));
        }
        let route_name = name.map(DatabaseName::as_str);
        let copy_identity = copy.as_ref().map(|permit| permit.source(child, name, reservation_receipt, audience, declared))
            .transpose()?.map(|export| (export.source, export.birth_key.clone()));
        let claimed = self.records.fork_disposition(pool, child).await?.map(|existing| existing.value);
        let (held, forked) = match self.records.receipts().read(&self.records.receipt_key(pool, reservation_receipt)?).await?
            .map(|tagged| tagged.value).filter(|record| record.planned == Some(child)).map(|record| record.outcome)
        {
            Some(None) => (Reservation::Open, None),
            Some(Some(outcome)) if outcome.admits_fork(child) => (Reservation::Forked, Some(outcome)),
            Some(Some(_)) | None => (Reservation::Silent, None),
        };
        let child_birth = self.records.named(&self.cell, child).await?.map(|birth| birth.value);
        let start = rtdb_cell_records::records::attach_start(claimed.as_ref(), reservation_receipt, held, child_birth.is_some());
        // A new receipt may also follow an existing claim. Both paths publish only the birth the caller requested.
        if matches!(start, AttachStart::Claim | AttachStart::Follow)
            && !child_birth.as_ref().is_some_and(|birth| birth.fork_source == Some(expected) && birth.feed_key == feed_key)
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_RESERVATION_MISSING, "The reservation holds no matching fork of this child"));
        }
        let state = match (start, claimed) {
            (AttachStart::GivenUp, _) => return Err(fork_given_up()),
            (AttachStart::Over, _) => return Err(fork_ended()),
            (AttachStart::Follow, Some(state)) => state,
            (start, _) => {
                // Read after the receipt, which is deleted only once the watermark has passed its key.
                let watermark = self.expired_through(pool).await?;
                if reservation_receipt.issued_at_millis <= watermark {
                    return Err(rtdb_cell_records::errors::receipt_expired());
                }
                if start == AttachStart::UnderWay {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_BIRTH_PENDING, "The fork is not prepared yet; retry"));
                }
                let (AttachStart::Claim, Some(LifecycleOutcome::Forked { birth_bytes, .. }), Some(child_birth)) = (start, forked, child_birth) else {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_RESERVATION_MISSING, "The reservation holds no prepared fork of this child"));
                };
                self.require_fork_placement(pool, placement).await?;
                let prepared = expected;
                let source = self.records.binding(&self.cell, prepared.parent).await?
                    .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "No published fork source admits the requested audience"))?;
                // A fresh audience carries only its declared extensions; inherited history keeps its source's, which
                // a declaration may restate but never widen.
                let ceilings = if copy.is_some() {
                    declared.require_within(audience)?;
                    declared.clone()
                } else {
                    let inherited = source.access.explicit_ceilings().within(audience);
                    if !inherited.covers(declared) {
                        return Err(Anomaly::from_code(rtdb_domain::tenant::INVALID_TENANT_SELECTOR,
                            "An inherited Attach keeps its source's explicit ceilings and never widens them"));
                    }
                    inherited
                };
                let export = if let Some(copy) = copy {
                    let export = copy.source(child, name, reservation_receipt, audience, declared)?;
                    if prepared != export.source || source.birth.feed_key != export.birth_key
                        || child_birth.feed_key.as_slice() != copy.child_birth_key()
                        || !self.records.read_route(&self.cell, prepared.parent).await?.is_some_and(|route| route.value.pool == export.pool)
                    {
                        return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The requested copy source cannot admit publication"));
                    }
                    Some(copy.claim(&self.records, &self.cell).await?)
                } else {
                    if !source.access.contains_audience(audience) {
                        return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The requested audience exceeds the fork source audience"));
                    }
                    None
                };
                let bound = rtdb_history::lineage::Audience::Restricted { identities: audience, ceilings: &ceilings }.digest();
                if !child_birth.preparation.is_some_and(|order| order.audience.admits(bound)) {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_AUDIENCE,
                        "The audience and its explicit ceilings are not those the fork's birth signed"));
                }
                let binding = ForkPublication {
                    name: route_name.map(str::to_owned),
                    audience: audience.clone(),
                    ceilings,
                    owner: reservation_receipt.clone(),
                    placement: placement.clone(),
                    birth_bytes,
                    export,
                };
                let claim = ForkDisposition::Claimed { binding: binding.clone() };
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
        match (state.attach_step(), state.binding()) {
            (AttachStep::Over, _) => Err(fork_ended()),
            (AttachStep::GivenUp, _) => Err(fork_given_up()),
            (AttachStep::Claim | AttachStep::GoOn | AttachStep::Published, Some(prior))
                if prior.owner == *reservation_receipt && prior.name.as_deref() == route_name && prior.audience == *audience
                    && prior.export.as_ref().map(|record| (record.source, &record.birth_key))
                       == copy_identity.as_ref().map(|(source, key)| (*source, key)) =>
            {
                Ok(())
            }
            (AttachStep::Claim | AttachStep::GoOn | AttachStep::Published, _) => Err(Anomaly::from_code(rtdb_cell_records::errors::RETRY_CONFLICT, "Fork reservation is already attached under another binding")),
        }
    }

    /// Refuses a placement that the attach could not use, before the attach claims the fork: a recorded claim is never changed.
    async fn require_fork_placement(&self, pool: &Pool, placement: &Pool) -> Result<()> {
        self.records.require_open_route_pool(&self.cell, placement).await?;
        if placement == pool { return Ok(()); }
        let domain = self.records.pool_domain(pool).await?;
        let class = self.records.pool_class(pool).await?;
        if !operations_step::storage_described(domain.is_some(), class.is_some()) || self.records.pool_domain(placement).await? != domain
            || self.records.pool_class(placement).await? != class
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "Fork placement must stay in the preparation pool's storage domain and class"));
        }
        Ok(())
    }

    /// Takes the claimed attach of `child` to its end: the name, the move to its placement, the publication, the mark at the
    /// source and `ForkDisposition::Attached`. The claim alone says what to do, so a client's retry and the recovery of an
    /// attach that no client came back for take the same steps, in the order of [`attach_run`]. Each of them repeats without
    /// effect or is decided by one compare-and-set, so both may run at the same time.
    ///
    /// The claim outlives a failure here, and the recovery goes on with it. So a failure leaves the attach open, and only
    /// [`AttachEnd::Nothing`] says that there is none.
    pub(crate) async fn complete_attach(&self, pool: &Pool, child: Db, budget: &DispatchBudget) -> AfterApply<AttachEnd> {
        let binding = match self.selected_attach(pool, child).await? {
            SelectedAttach::Open(binding) => binding,
            SelectedAttach::Published(outcome) => return Ok(AttachEnd::Published(outcome)),
            SelectedAttach::Ended => return Err(fork_ended().into()),
            SelectedAttach::Nothing(why) => return Ok(AttachEnd::Nothing(why)),
        };
        let name = binding.name.as_deref().map(DatabaseName::parse).transpose()?;
        let (binding, name) = (&binding, name.as_ref());
        let port = |act| async move {
            let told = self.attach_act(act, pool, child, binding, name, budget).await;
            Ok::<_, Infallible>(told.unwrap_or_else(attach_run::Told::Failed))
        };
        let Ok(end) = drive(attach_run::begin(), port).await;
        Ok(AttachEnd::Published(end.map_err(unattached)?))
    }

    /// Carries out one act of an attach. An error says nothing of whether the act landed.
    async fn attach_act(
        &self, act: attach_run::Act<Pool, PublishedFork, Tagged<ForkDisposition>>, pool: &Pool, child: Db,
        binding: &ForkPublication, name: Option<&DatabaseName>, budget: &DispatchBudget,
    ) -> Result<attach_run::Told<Pool, PublishedFork, Tagged<ForkDisposition>, LifecycleOutcome, Anomaly>> {
        use attach_run::{Act, Told};
        let created = |fork: PublishedFork, birth_bytes: &[u8]| LifecycleOutcome::Created {
            database: child, writer_epoch: fork.writer_epoch, pool: fork.pool, birth_bytes: birth_bytes.to_vec(),
        };
        Ok(match act {
            Act::Reserve => {
                let at = self.reserve_attach(pool, child, binding).await?;
                Told::Reserved { moves: at != *pool, at }
            }
            Act::Recheck => match self.records.fork_disposition(pool, child).await?.map(|attach| attach.value) {
                Some(ForkDisposition::Attaching { binding: open }) if open == *binding => Told::Open,
                Some(ForkDisposition::Attached { binding, pool, writer_epoch }) =>
                    Told::Attached(created(PublishedFork { pool, writer_epoch }, &binding.birth_bytes)),
                _ => Told::Over,
            },
            Act::Release => {
                self.records.release_fork_placement(&self.cell, child, binding.name.as_deref()).await?;
                Told::Released
            }
            Act::Route(at) => {
                if self.records.read_route(&self.cell, child).await?.is_some() { Told::Routed(at) } else { Told::Unrouted(at) }
            }
            Act::Carry(at) => {
                let authority = MoveAuthority::PreparedFork(binding.owner.clone());
                match self.carry_move(pool, None, child, &at, &authority, Judge::Never, budget).await {
                    Ok(LifecycleOutcome::PoolMoved { .. }) => Told::Carried(at),
                    Ok(_) => return Err(Anomaly::from_code(
                        rtdb_cell_records::errors::ACT_ANSWER, "The prepared fork was not adopted",
                    )),
                    Err(why) if why.is(&Kind::Conflict(ConflictKind::ForkDiscardSelected)) => Told::Refused(why),
                    Err(why) => Told::NotCarried { at, why },
                }
            }
            Act::Publish(at) => {
                let publish = LifecycleAct::Attach { name: name.cloned(), db: child };
                match self.dispatcher.dispatch(&at, publish, budget).await? {
                    LifecycleOutcome::Created { database, writer_epoch, pool, .. } if database == child && pool == at =>
                        Told::Published(PublishedFork { pool, writer_epoch }),
                    _ => Told::Misplaced,
                }
            }
            Act::Mark(fork) => {
                let authority = MoveAuthority::PreparedFork(binding.owner.clone());
                let mark = LifecycleAct::MarkMoved { name: None, db: child, to_pool: fork.pool.clone(), authority };
                match self.dispatcher.dispatch(pool, mark, budget).await {
                    Ok(_) => Told::Marked(fork),
                    Err(why) => Told::NotMarked { fork, why },
                }
            }
            Act::Confirm(fork) => match self.records.fork_disposition(pool, child).await?.map(|attach| attach.value) {
                Some(ForkDisposition::Attached { .. }) => Told::Marked(fork),
                _ => Told::Open,
            },
            Act::Close(fork) => match self.records.fork_disposition(pool, child).await? {
                None => Told::Gone,
                Some(current) => {
                    let (closing, writer_epoch) = closing_over(&current.value, &fork, binding);
                    match closing {
                        Closing::Record => Told::Closing(current, fork),
                        Closing::Recorded => Told::Attached(created(PublishedFork { writer_epoch, ..fork }, &binding.birth_bytes)),
                        Closing::Over => Told::Over,
                        Closing::Another => Told::Another,
                    }
                }
            },
            Act::Record(current, fork) => {
                let next = ForkDisposition::Attached {
                    binding: binding.clone(), pool: fork.pool.clone(), writer_epoch: fork.writer_epoch,
                };
                match self.records.put_fork_disposition(pool, child, Some(&current), &next).await? {
                    CasOutcome::Applied(_) => Told::Attached(created(fork, &binding.birth_bytes)),
                    CasOutcome::Conflict => Told::Moved,
                }
            }
        })
    }

    /// Reads where the attach of `child` stands, and lets a claim go on that has its name to take first.
    async fn selected_attach(&self, pool: &Pool, child: Db) -> Result<SelectedAttach> {
        loop {
            let prior = self.records.fork_disposition(pool, child).await?.ok_or_else(|| {
                Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition vanished before attach dispatch; retry")
            })?;
            return Ok(match prior.value {
                // Whatever the register says after this decides: the name was taken for this attach, or another step came first.
                ForkDisposition::Claimed { .. } => {
                    match self.records.name_attach(&self.cell, pool, child, &prior).await? {
                        AttachName::Taken | AttachName::Overtaken => continue,
                        AttachName::Withdrawn(why) => SelectedAttach::Nothing(why),
                    }
                }
                ForkDisposition::Attached { binding, pool, writer_epoch } => SelectedAttach::Published(LifecycleOutcome::Created {
                    database: child,
                    writer_epoch,
                    pool,
                    birth_bytes: binding.birth_bytes,
                }),
                ForkDisposition::Attaching { binding } => SelectedAttach::Open(binding),
                ForkDisposition::Ended { .. } => SelectedAttach::Ended,
                ForkDisposition::Expired | ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => {
                    SelectedAttach::Nothing(fork_given_up())
                }
            });
        }
    }

    /// Holds the pool and the name of an open attach. A placement that closed after the claim holds nothing of the fork, which
    /// then stays where it was prepared. That pool may drain too: it does not retire before the attach has ended.
    async fn reserve_attach(&self, pool: &Pool, child: Db, binding: &ForkPublication) -> Result<Pool> {
        let placed = if binding.placement == *pool { None } else {
            let reserved = self.records.reserve_birth_pool(&self.cell, &binding.placement, child).await;
            let closed = reserved.as_ref().is_err_and(|error| error.code == rtdb_cell_records::errors::POOL_CLOSED);
            operations_step::held_placement(reserved, closed)?
        };
        let destination = match placed {
            Some(placement) => placement,
            None => self.records.reserve_prepared_pool(&self.cell, pool, child).await?,
        };
        if let Some(name) = binding.name.as_deref() {
            self.records.reserve_create_name(&self.cell, &destination, name, child).await?;
        }
        Ok(destination)
    }
}

/// A fork as its destination answered its publication.
struct PublishedFork {
    pool: Pool,
    writer_epoch: u64,
}

/// How a claimed attach ended.
#[derive(Debug)]
pub(crate) enum AttachEnd {
    Published(LifecycleOutcome),
    /// The claim is gone and nothing of the attach remains: this call withdrew it, or the fork was given up before it went on.
    Nothing(Anomaly),
}

/// Where a call of [`LifecycleDesk::complete_attach`] finds the attach.
enum SelectedAttach {
    Open(ForkPublication),
    Published(LifecycleOutcome),
    /// The fork ended over the attach. It can have been published before that.
    Ended,
    Nothing(Anomaly),
}

/// What the last write of the attach under `binding` may do over the register `held`, and the writer epoch that a recorded end
/// names.
fn closing_over(held: &ForkDisposition, fork: &PublishedFork, binding: &ForkPublication) -> (Closing, u64) {
    let (register, same, placed, writer_epoch) = match held {
        ForkDisposition::Attaching { binding: open } => (Register::Attaching, open == binding, false, fork.writer_epoch),
        ForkDisposition::Attached { binding: ended, pool, writer_epoch } =>
            (Register::Attached, ended == binding, *pool == fork.pool, *writer_epoch),
        ForkDisposition::Ended { .. } => (Register::Ended, false, false, fork.writer_epoch),
        ForkDisposition::Claimed { .. } | ForkDisposition::Expired | ForkDisposition::Discarding { .. }
        | ForkDisposition::Discarded { .. } => (Register::Other, false, false, fork.writer_epoch),
    };
    (operations_w29_step::closing(register, same, placed), writer_epoch)
}

fn route_generation(authority: &MoveAuthority) -> Option<RouteGeneration> {
    match authority {
        MoveAuthority::Route(admission) => Some(admission.destination_generation()),
        MoveAuthority::PreparedFork(_) => None,
    }
}

fn fork_given_up() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork")
}

fn fork_ended() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED, "The fork ended before its attach")
}

/// What a caller hears of an attach that did not end with a published fork.
fn unattached(why: attach_run::Unattached<Anomaly>) -> Anomaly {
    use attach_run::Unattached;
    use rtdb_cell_records::errors::{ACT_ANSWER, RETRY_CONFLICT};
    use rtdb_store::errors::OUTCOME_UNKNOWN;
    match why {
        Unattached::Ended => fork_ended(),
        Unattached::Misplaced => Anomaly::from_code(ACT_ANSWER, "Fork attachment answered a different placement"),
        Unattached::Another => Anomaly::from_code(RETRY_CONFLICT, "Fork disposition changed under attach"),
        Unattached::Gone => Anomaly::from_code(OUTCOME_UNKNOWN, "Fork disposition vanished during attach; retry"),
        Unattached::Moved => Anomaly::from_code(OUTCOME_UNKNOWN, "Fork disposition moved while finalizing attach; retry"),
        Unattached::Odd => Anomaly::from_code(ACT_ANSWER, "An act of the attach was answered as another one"),
        Unattached::Failed(error) => error,
    }
}
