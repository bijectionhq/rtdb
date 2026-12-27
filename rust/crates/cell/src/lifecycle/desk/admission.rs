//! Authorizes lifecycle orders and settles their retry receipts.

use rtdb_cell_registers::standing::ReceiptKey;
use super::*;
use crate::lifecycle::placed_caller::Placed;
use crate::lifecycle::receipt_step::{ForkReplay, attach_abandoned, attach_recovery, fork_replay_step, preparation_matches};
use rtdb_store::register::NodeId;
use rtdb_cell_registers::records::check_receipt_admission;
use rtdb_value::coord::Version;
use rtdb_value::error::{AfterApply, ConflictKind, ForbiddenKind, Kind, OutcomeEffect};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w41_step;

use admission_step as step;
use admission_w29_step::{self as told, ReceiptSays};
use admission_w41_step::{ForkShape, fork_shape, standing_plan};

pub(super) enum ReceiptClaim {
    Ordinary(Option<Db>),
    /// An order that this node brought to Control for its caller.
    Placed(Option<Db>, NodeId),
    Move(Db),
    Drop(rtdb_cell_registers::records::DropPlan),
    Loss(rtdb_cell_registers::records::LossPlan),
}

impl ReceiptClaim {
    fn planned(&self) -> Option<Db> {
        match self {
            Self::Ordinary(planned) | Self::Placed(planned, _) => *planned,
            Self::Move(database) => Some(*database),
            Self::Loss(plan) => Some(plan.successor),
            Self::Drop(_) => None,
        }
    }
}

/// The order that a caller says it gave under its receipt key.
#[derive(Clone, Copy, Debug)]
pub enum OwnOrder<'a> {
    Request(&'a LifecycleRequest),
    /// Any Drop of this database: its receipt keeps the name and the statement of the first one.
    Drop(Db),
    /// The fork whose reservation the key holds.
    Fork { parent: Db, child: Db },
}

/// The reservation outlives its retry receipt. Keep the same request fingerprint as receipt admission, bound to the
/// complete receipt key so even another caller sending the same request and nonce cannot reopen the child.
fn fork_retry_digest(key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<[u8; 32]> {
    let identity = serde_json::to_vec(key)
        .map_err(|error| Anomaly::from_code(rtdb_cell_registers::errors::REQUEST_FINGERPRINT, error.to_string()))?;
    Ok(Sha256::new_with_prefix(b"rtdb.fork-order/v1\0").chain_update(identity).chain_update(fingerprint).finalize().into())
}

fn fork_receipt(receipt: Option<ReceiptRecord>, child: Db) -> ForkReceipt {
    match receipt {
        Some(ReceiptRecord { outcome: Some(outcome), .. }) if outcome.admits_fork(child) => ForkReceipt::Forked,
        Some(ReceiptRecord { outcome: None, fork_expires_at, .. }) => ForkReceipt::Unfinished { expires_at: fork_expires_at },
        Some(ReceiptRecord { outcome: Some(_), .. }) | None => ForkReceipt::Absent,
    }
}

/// The desk checks before admitting a receipt. The act checks again against the winner of the birth record CAS
/// before it can claim the child. A discard that precedes preparation creates a record without a preparation.
pub(in crate::lifecycle) fn another_reservation(
    record: &rtdb_cell_registers::records::NamedRecord, order: ForkDiscard, target: &ForkDiscardTarget, feed_key: &[u8],
) -> bool {
    step::another_reservation(
        record.feed_key == feed_key,
        record.fork_source == Some(ForkSource { parent: target.parent, cut: target.cut }),
        record.preparation.map(|prepared| (prepared.reservation == order.reservation, prepared.filtered == target.filtered)),
    )
}

/// What a prepared fork asked for. A discard of the fork repeats it.
struct AskedFork<'a> {
    pool: &'a Pool,
    parent: Db,
    child: Db,
    cut: TerminalCut,
    filtered: bool,
    feed_key: &'a [u8],
    reservation: [u8; 32],
}

impl<'a> AskedFork<'a> {
    fn of(request: &'a LifecycleRequest) -> Option<Self> {
        let LifecycleRequest::PrepareFork { pool, parent_db, child, cut, filter, feed_key, reservation, .. } = request
            else { return None };
        Some(Self {
            pool, parent: *parent_db, child: *child, cut: *cut, filtered: filter.is_some(), feed_key, reservation: *reservation,
        })
    }

    /// Whether `named` is what a discard of this fork writes when no preparation came before it.
    fn left_unborn(&self, named: &rtdb_cell_registers::records::NamedRecord, order: ForkDiscard, target: &ForkDiscardTarget) -> bool {
        let effective = rtdb_domain::birth::feed_key(self.feed_key, self.child.0.as_bytes());
        told::left_unborn(
            named.statement.is_some(), named.preparation.is_some(), named.birth_access.is_some(),
            named.fork_reservation_pool.as_ref() == Some(self.pool),
        ) && !another_reservation(named, order, target, effective)
    }

    fn is_target(&self, order: ForkDiscard, target: &ForkDiscardTarget) -> bool {
        told::same_fork(
            target.parent == self.parent, target.cut == self.cut, target.filtered == self.filtered,
            target.feed_key == self.feed_key, order.reservation == self.reservation,
        )
    }

    /// Whether the fence that retired the unborn fork is one that this fork's own discard admits.
    fn admits_fence(
        &self, cell: &Cell, retry: rtdb_cell_registers::records::ForkRetryKey, order: ForkDiscard, retired: &[u8],
    ) -> bool {
        use rtdb_frame_evidence::fence_evidence::{Digests, DiscardFence, DiscardOrder, ForkSource};
        let requested = DiscardOrder {
            cell: cell.as_str(), pool: self.pool.as_str(), child: *self.child.0.as_bytes(), feed_key: self.feed_key,
            retry_key: retry.wire_bytes(),
            source: ForkSource { parent: *self.parent.0.as_bytes(), cut: self.cut, filtered: self.filtered },
        };
        requested.admit(
            Digests { reservation: order.reservation, decision: order.decision }, DiscardFence::RetiredUnborn(retired),
        ).is_ok()
    }
}

/// The order, target and fence of a completed discard whose fork was never born, with the bytes of the fence.
fn unborn_discard(
    disposition: &ForkDisposition,
) -> Option<(ForkDiscard, &ForkDiscardTarget, &rtdb_cell_registers::records::ForkDiscardFence, &[u8])> {
    let ForkDisposition::Discarded { order, target, fence } = disposition else { return None };
    let rtdb_cell_registers::records::ForkDiscardFence::Unborn(retired) = fence else { return None };
    Some((*order, target, fence, retired.as_slice()))
}

/// The restore that a head shows. The head does not name the kept database, which the receipt planned.
fn with_planned_kept(mut done: LifecycleOutcome, planned: Option<Db>) -> LifecycleOutcome {
    if let LifecycleOutcome::Restored { kept: kept @ None, .. } = &mut done { *kept = planned; }
    done
}

#[cfg(test)]
#[test]
fn an_unprepared_discard_still_checks_the_source_and_effective_feed() {
    assert!(!step::another_reservation(true, true, None));
    assert!(step::another_reservation(false, true, None));
    assert!(step::another_reservation(true, false, None));
    assert!(!step::another_reservation(true, true, Some((true, true))));
    assert!(step::another_reservation(true, true, Some((true, false))));
    assert!(step::another_reservation(true, true, Some((false, true))));
    assert!(step::another_reservation(true, true, Some((false, false))));
    assert!(step::filter_lacks_time(true, false));
    assert!(!step::filter_lacks_time(false, false));
}

impl LifecycleDesk {
    pub(crate) async fn raise_stale_work_bound(
        &self, caller: &CallerScope, founder: Db, request: rtdb_cell_registers::records::FounderRaise,
        receipt: &ReceiptKey, now_millis: i64, control: &rtdb_identity::NodeIdentity,
    ) -> Result<rtdb_cell_registers::founder_declaration::FounderAuthority> {
        if caller.as_control(Some(receipt)) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Caller is not authorized to raise this founder's bound"));
        }
        self.records.raise_stale_work_bound(
            &self.cell, founder, request, receipt, now_millis, self.max_future_skew_millis, control,
        ).await
    }

    /// What the receipt of `order` tells its caller, whom the audience of the database does not admit. A receipt is written
    /// only for an order that was admitted. It is read before the watermark, which passes a key before its receipt is deleted.
    pub async fn outsider(&self, pool: &Pool, receipt_key: &ReceiptKey, order: OwnOrder<'_>) -> Result<OutsiderStep> {
        let receipt = self.records.receipts().read(&self.records.receipt_key(pool, receipt_key)?).await?.map(|record| record.value);
        let held = match (receipt, order) {
            (None, _) => false,
            (Some(receipt), OwnOrder::Request(request)) => receipt.request_fingerprint == request.fingerprint()?,
            (Some(receipt), OwnOrder::Drop(database)) => receipt.drop_plan.is_some_and(|plan| plan.database == database),
            (Some(receipt), OwnOrder::Fork { parent, child }) => matches!(receipt.outcome,
                Some(LifecycleOutcome::Forked { child: forked, parent: from, .. }) if admission_step::fork_answer(forked == child, from == parent)),
        };
        Ok(outsider_step(held, receipt_key.issued_at_millis, self.expired_through(pool).await?))
    }

    /// The issue time up to which receipts of `pool` may have been deleted.
    pub(in crate::lifecycle) async fn expired_through(&self, pool: &Pool) -> Result<i64> {
        let watermark = self.records.receipt_watermarks().read(&self.records.receipt_watermark_key(pool)?).await?;
        Ok(step::expired_through(watermark.map(|watermark| watermark.value)))
    }

    /// Opens an authenticated scope's original Drop before resolving a fresh name or deadline. A replay keeps the
    /// original's statement. The statement must name `database`, also in a replay. A repeat that says something else about the
    /// owner counters is another order, and needs a key of its own.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_scoped_drop(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64,
        pool: Pool, database: Db, writer_epoch: u64, caller_label: Vec<u8>, statement: rtdb_cell_registers::records::DropStatement,
        counters_abandoned: bool,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        if caller.in_pool(&pool, Some(receipt_key)) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Caller does not own this Drop receipt").into());
        }
        let basis = rtdb_cell_registers::records::DropBasis::ordered(statement, database)?;
        let key = self.records.receipt_key(&pool, receipt_key)?;
        let original = self.records.receipts().read(&key).await?.and_then(|record| record.value.drop_plan);
        let origin = rtdb_cell_registers::records::DropOrigin { caller_label, retry: None, scope_epoch: Some(writer_epoch), cascade_forks: false };
        let counters = rtdb_cell_registers::records::DropCounters::ordered(counters_abandoned);
        let (name, record) = match original {
            Some(plan) if plan.database == database => (plan.name, DropRecord { origin, counters, ..plan.record }),
            Some(_) => return Err(Anomaly::from_code(rtdb_cell_registers::errors::RETRY_CONFLICT, "The original Drop names another database").into()),
            None => {
                let name = self.recorded_name(database).await?;
                let LifecycleReadAnswer::ForkTime { lo_micros, .. } = self.dispatcher.read(&pool, LifecycleRead::fork_time(), budget).await?
                    else { return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The pool did not answer the keeper time for Drop").into()); };
                (name, self.drop_record(lo_micros, origin, basis, counters)?)
            }
        };
        self.admit_until(caller, receipt_key, now_millis, LifecycleRequest::Drop {
            name, pool, db: database, record, scope: DropScope::Ordinary, lost: None,
        }, budget).await
    }

    async fn recorded_name(&self, database: Db) -> Result<DatabaseName> {
        let name = self.records.binding(&self.cell, database).await?
            .and_then(|binding| binding.birth.name).unwrap_or_else(|| database.to_string());
        DatabaseName::parse(&name)
    }

    /// Suspends `identity`'s database before its owner decides, and answers the writer epoch that
    /// the Drop must name and the version of the fence that its statement must carry. A database that another caller has
    /// suspended is frozen already, and its suspension is answered. It carries the mark that keeps that caller from resuming it.
    pub(crate) async fn freeze_for_drop(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64, pool: Pool,
        identity: rtdb_cell_registers::standing::SuspensionId,
    ) -> Result<(u64, Version)> {
        let db = Db(identity.database_id);
        let budget = &DispatchBudget::standard(&self.monotonic);
        match self.admit_until(caller, receipt_key, now_millis, LifecycleRequest::Suspend { pool, db, identity }, budget).await.map_err(Anomaly::from) {
            Ok(LifecycleOutcome::Suspended { identity, cut, .. }) => Ok((identity.writer_epoch, cut.cut_version)),
            Ok(_) => Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The pool did not answer the suspension")),
            // The refusal carries the fence only once the suspension is decided. Before that nothing is frozen.
            Err(error) if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)) => {
                let told = error.held_scope().zip(error.suspension_fence());
                told.map(|(scope, (version, _))| (scope.writer_epoch, Version(version))).ok_or(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Refuses a drop whose statement names the end of a branch that another database than its parent recorded. The
    /// successor of a declared loss continues the lost branch, so the parent of the first database of its line counts. A retry
    /// can come after the birth record was forgotten. Then nothing is compared here and nothing is at risk: the disposal
    /// compares both ids itself before it uses the statement (`rtdb_reclaim::later_holds_step`).
    async fn refuse_foreign_branch_end(&self, db: Db, basis: &rtdb_cell_registers::records::DropBasis) -> Result<()> {
        let rtdb_cell_registers::records::DropBasis::Ordered(statement) = basis else { return Ok(()) };
        self.refuse_foreign_branch(db, statement).await
    }

    async fn refuse_foreign_branch(&self, db: Db, statement: &rtdb_cell_registers::records::DropStatement) -> Result<()> {
        let Some(database) = statement.required_parent() else { return Ok(()) };
        let Some(mut born) = self.records.named(&self.cell, db).await?.map(|named| named.value) else { return Ok(()) };
        // A lost database keeps its record while its successor is linked to it.
        let mut line = std::collections::BTreeSet::from([db]);
        while let Some(lost) = born.succeeds && line.insert(lost) {
            let Some(continued) = self.records.named(&self.cell, lost).await? else { break };
            born = continued.value;
        }
        if born.fork_source.is_none_or(|source| source.parent != database) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK,
                "The statement must name the database that the dropped branch was forked from"));
        }
        Ok(())
    }

    /// Refuses an order in a pool or under a receipt that is not its caller's, and a retired order.
    fn authorize(&self, caller: &CallerScope, receipt_key: &ReceiptKey, request: &LifecycleRequest) -> Result<()> {
        let pool = request.pool();
        match caller.in_pool(pool, Some(receipt_key)) {
            CallerStep::Held => {}
            CallerStep::AnotherReceipt => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Caller does not own this lifecycle receipt"));
            }
            CallerStep::AnotherPool | CallerStep::ControlOnly => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::POOL_SCOPE, format!("Caller is not authorized to act on pool {pool}")));
            }
        }
        if matches!(request, LifecycleRequest::Extension { .. }) {
            return Err(rtdb_cell_registers::extension::unsupported());
        }
        Ok(())
    }

    /// The route generation and every pool that could have admitted a preparation.
    async fn fork_placement(
        &self, parent: Db, pool: &Pool,
    ) -> Result<Option<(rtdb_cell_registers::records::RouteStamp, std::collections::BTreeSet<Pool>)>> {
        let key = self.records.route_key(&self.cell, parent)?;
        Ok(self.records.routes().read(&key).await?.and_then(|slot| slot.value.receipt_pools(pool)))
    }

    /// The receiving pool may lag the source watermark. A move must never reopen a closed key.
    /// Check before creating a receipt and confirm before dispatch, so an earlier admission racing
    /// a move either leaves a receipt in a known pool or cannot prepare the child.
    /// Receipt replay needs no serving route and never calls this method.
    async fn require_fork_placement_for_order(&self, parent: Db, pool: &Pool, key: &ReceiptKey) -> Result<()> {
        let Some((_, pools)) = self.fork_placement(parent, pool).await? else {
            return Err(Anomaly::from_code(rtdb_log::errors::MOVING, "Resolve the parent route before preparing a fork"));
        };
        for source in pools {
            if source != *pool && key.issued_at_millis <= self.expired_through(&source).await? {
                return Err(rtdb_cell_registers::errors::receipt_expired());
            }
        }
        Ok(())
    }

    /// Before any preparation, only a completed discard under this principal's
    /// retry key can attest to the reservation. Its disposition alone is shared
    /// by everyone authorized to discard, and even an exact target is insufficient.
    async fn owns_unborn_discard(
        &self, key: &ReceiptKey, request: &LifecycleRequest, named: &rtdb_cell_registers::records::NamedRecord,
        disposition: &ForkDisposition,
    ) -> Result<bool> {
        let Some(asked) = AskedFork::of(request) else { return Ok(false) };
        let Some((order, target, fence, retired)) = unborn_discard(disposition) else { return Ok(false) };
        let Some(retry) = rtdb_cell_registers::records::ForkRetryKey::of_reservation(key) else { return Ok(false) };
        if retry.receipt_key(&key.principal) != *key || !asked.left_unborn(named, order, target)
            || !asked.is_target(order, target) || !asked.admits_fence(&self.cell, retry, order, retired)
        {
            return Ok(false);
        }
        let discard = LifecycleRequest::DiscardFork {
            child: DatabaseName::parse(&asked.child.to_string())?, pool: asked.pool.clone(), db: asked.child, order,
            target: target.clone(),
        };
        let receipt = self.records.receipt_key(asked.pool, &retry.discard_receipt_key(&key.principal))?;
        self.discard_answered(key, &asked, &receipt, &discard, fence).await
    }

    /// Whether the receipt under the fork's own retry key tells that `discard` ended with `fence`.
    async fn discard_answered(
        &self, key: &ReceiptKey, asked: &AskedFork<'_>, receipt: &rtdb_register_schema::register::RegisterKey, discard: &LifecycleRequest,
        fence: &rtdb_cell_registers::records::ForkDiscardFence,
    ) -> Result<bool> {
        let Some(held) = self.records.receipts().read(receipt).await? else { return Ok(false) };
        Ok(held.value.issued_at_millis == key.issued_at_millis && held.value.request_fingerprint == discard.fingerprint()?
            && matches!(&held.value.outcome, Some(LifecycleOutcome::ForkDiscarded { child: db, pool: home, fence: retired })
                if admission_step::discard_answer(*db == asked.child, home == asked.pool, retired == fence)))
    }

    /// Resolve a reservation without beginning a receipt, preparing a child or claiming an Attach.
    /// A disposition is evidence about this caller only while its exact preparation or receipt survives.
    /// Once both have been collected, the ordinary replay can still tell of an end.
    pub async fn resolve_fork_expiry(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64, request: &LifecycleRequest,
    ) -> Result<ForkResolution> {
        self.authorize(caller, receipt_key, request)?;
        let LifecycleRequest::PrepareFork { pool, parent_db, child, feed_key, .. } = request else {
            return Err(rtdb_cell_registers::extension::unsupported());
        };
        let named = self.records.named(&self.cell, *child).await?;
        if let Some(state) = self.records.fork_disposition(pool, *child).await?.filter(|state| state.value.never_attached()) {
            let fingerprint = request.fingerprint()?;
            let digest = fork_retry_digest(receipt_key, fingerprint)?;
            let receipt = self.records.receipts().read(&self.records.receipt_key(pool, receipt_key)?).await?;
            let prepared = receipt.as_ref().is_some_and(|held| admission_step::prepared_child(
                held.value.planned == Some(*child),
                held.value.outcome.as_ref().is_some_and(|outcome| outcome.admits_fork(*child)),
            ));
            let unborn = named.as_ref().is_some_and(|record| record.value.preparation.is_none());
            let own = match named {
                Some(record) if unborn => !prepared && self.owns_unborn_discard(receipt_key, request, &record.value, &state.value).await?,
                Some(record) => record.value.fork_reservation_pool.as_ref() == Some(pool)
                    && preparation_matches(record.value.preparation.map(|order| order.retry_digest == digest)),
                None => prepared,
            };
            // The ending of a published attach is collected. Do not let a late timer
            // contradict its route, loss or retained audience. Disposal writes the end
            // before removing the route. An unborn retirement admits no database end.
            if own && receipt.is_none_or(|held| held.value.request_fingerprint == fingerprint)
                && self.records.read_route(&self.cell, *child).await?.is_none()
                && self.records.loss_record(&self.cell, *child).await?.is_none()
                && self.records.ended(&self.cell, *child).await?.is_none_or(|end| !unborn && end.dropped_while_hidden(*child, *parent_db, pool, feed_key))
            {
                return Ok(ForkResolution::NeverAttached);
            }
        }

        // Bracket the replay with the same settled parent route. Read each watermark before its receipt
        // and before the lineage traces. An attempt racing receipt creation must confirm the watermark
        // before dispatch, and an attempt already admitted left its receipt before the watermark advanced.
        let placement = self.fork_placement(*parent_db, pool).await?;
        let mut expired = placement.is_some();
        if let Some((_, pools)) = &placement {
            for source in pools {
                let watermark = self.expired_through(source).await?;
                if receipt_key.issued_at_millis > watermark {
                    expired = false;
                    break;
                }
                let receipt = self.records.receipts().read(&self.records.receipt_key(source, receipt_key)?).await?;
                if !no_fork_step(fork_receipt(receipt.map(|row| row.value), *child), receipt_key.issued_at_millis, watermark, now_millis) {
                    expired = false;
                    break;
                }
            }
        }
        let answer = self.replay_fork(caller, receipt_key, now_millis, request).await?;
        if expired && matches!(answer, LifecycleReadAnswer::ForkBirth(None))
            && self.records.read_route(&self.cell, *child).await?.is_none()
            && self.records.loss_record(&self.cell, *child).await?.is_none()
            && self.records.ended(&self.cell, *child).await?.is_none()
            && self.fork_placement(*parent_db, pool).await? == placement
        {
            return Ok(ForkResolution::NeverAdmitted);
        }
        Ok(ForkResolution::Replay(answer))
    }

    /// Only the exact preparation can reopen a live birth. A terminal answer concerns the child id and is still subject
    /// to the caller's authority over its origin. Read the receipt after looking for the child: a preparation records its
    /// receipt first, so an absence can only settle when no unfinished order still admits Attach.
    pub async fn replay_fork(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64, request: &LifecycleRequest,
    ) -> Result<LifecycleReadAnswer> {
        self.authorize(caller, receipt_key, request)?;
        let LifecycleRequest::PrepareFork { pool, parent_db, child, cut, evidence, .. } = request else {
            return Err(rtdb_cell_registers::extension::unsupported());
        };
        let child = *child;
        let log_cut = Some((*parent_db, *cut, evidence.clone()));
        let read = LifecycleReadRequest { pool: pool.clone(), read: LifecycleRead::ForkBirth { child, log_cut } };
        let answer = self.read(caller, read).await?;
        let LifecycleReadAnswer::ForkBirth(birth) = &answer else { return Ok(answer) };
        let fingerprint = request.fingerprint()?;
        let receipt = self.records.receipts().read(&self.records.receipt_key(pool, receipt_key)?).await?.map(|record| record.value);
        let same = receipt.as_ref().map(|held| held.request_fingerprint == fingerprint);
        let settled = match fork_replay_step(birth.is_some(), same) {
            ForkReplay::Conflict => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request",
            )),
            ForkReplay::CheckPreparation => self.check_fork_preparation(child, receipt_key, fingerprint).await?,
            ForkReplay::CheckReservation => no_fork_step(
                fork_receipt(receipt, child), receipt_key.issued_at_millis, self.expired_through(pool).await?, now_millis,
            ),
        };
        Ok(if settled { answer } else { LifecycleReadAnswer::ForkUnsettled })
    }

    async fn check_fork_preparation(&self, child: Db, receipt_key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<bool> {
        // Disposal can remove the record after the birth was read.
        let Some(record) = self.records.named(&self.cell, child).await? else { return Ok(false) };
        let digest = fork_retry_digest(receipt_key, fingerprint)?;
        if !preparation_matches(record.value.preparation.map(|order| order.retry_digest == digest)) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The child belongs to another birth order"));
        }
        Ok(true)
    }

    /// What became of the restore that `request` ordered under `receipt_key`: its receipt, else what the head shows. `None`
    /// when the order did nothing under this key. It can then still be on its way, and only a repeat of it decides. An order
    /// that began, or whose receipt can lie in another pool, is refused as unavailable, and one whose receipt may be gone as
    /// expired ([`unseen_order_step`]). Writes no receipt and starts no restore.
    pub async fn replay_restore(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, request: &LifecycleRequest,
    ) -> Result<Option<LifecycleOutcome>> {
        self.authorize(caller, receipt_key, request)?;
        let retry_digest = request.restore_digest(receipt_key)?;
        let db = request.base_rebuilds().ok_or_else(rtdb_cell_registers::extension::unsupported)?;
        let pool = request.pool();
        let receipt = self.records.receipts().read(&self.records.receipt_key(pool, receipt_key)?).await?.map(|record| record.value);
        let begun = receipt.is_some();
        let held = receipt.map(|receipt| -> Result<_> {
            Ok((receipt.request_fingerprint == request.fingerprint()?, receipt.outcome, receipt.planned))
        }).transpose()?;
        let planned = match told::receipt_says(held) {
            ReceiptSays::Conflicts => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request",
            )),
            ReceiptSays::Done(outcome) => return Ok(Some(outcome)),
            ReceiptSays::Begun(planned) => planned,
            ReceiptSays::Absent => None,
        };
        if let Some(done) = self.shown_restore(pool, db, retry_digest).await? { return Ok(Some(with_planned_kept(*done, planned))); }
        let only_here = self.keeps_every_receipt(request.receipt_home()).await;
        match unseen_order_step(begun, only_here, receipt_key.issued_at_millis, self.expired_through(pool).await?) {
            UnseenOrder::NeverAdmitted => Ok(None),
            UnseenOrder::Expired => Err(rtdb_cell_registers::errors::receipt_expired()),
            UnseenOrder::Unsettled => Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME,
                "Whether this restore was done is not known; repeat the order")),
        }
    }

    /// What the head of `db` shows of the restore ordered under `retry_digest`.
    async fn shown_restore(&self, pool: &Pool, db: Db, retry_digest: [u8; 32]) -> Result<Option<Box<LifecycleOutcome>>> {
        let budget = DispatchBudget::standard(&self.monotonic);
        match self.dispatcher.read(pool, LifecycleRead::ReplayRestore { db, retry_digest }, &budget).await? {
            LifecycleReadAnswer::Restore(seen) => Ok(seen),
            _ => Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The pool did not answer what became of the restore")),
        }
    }

    /// Admits `request` under `caller` and `receipt_key`, returning its idempotent
    /// [`LifecycleOutcome`].
    pub async fn admit(
        &self,
        caller: &CallerScope,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        request: LifecycleRequest,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.admit_until(caller, receipt_key, now_millis, request, &DispatchBudget::standard(&self.monotonic)).await
    }

    /// Admits an order that `node` brought to Control, and whose caller Control has judged.
    pub(crate) async fn admit_placed(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64, request: LifecycleRequest, node: NodeId,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        self.admit_publication(caller, receipt_key, now_millis, request, Some(Placed { node, copy: None }), budget).await
    }

    pub(crate) async fn admit_until(
        &self, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64,
        request: LifecycleRequest, budget: &DispatchBudget,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.admit_publication(caller, receipt_key, now_millis, request, None, budget).await
    }

    pub(crate) async fn admit_publication(
        &self,
        caller: &CallerScope,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        request: LifecycleRequest,
        placed: Option<Placed>,
        budget: &DispatchBudget,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.authorize(caller, receipt_key, &request)?;
        let (brought_by, copy) = placed.map_or((None, None), |placed| (Some(placed.node), placed.copy));
        let pool = request.pool().clone();
        let mut fingerprint = request.fingerprint()?;
        let export = match (&request, copy) {
            (_, None) => None,
            (LifecycleRequest::Attach { child, name, reservation_receipt, audience, ceilings, .. }, Some(copy)) => {
                let source = copy.source(*child, name.as_ref(), reservation_receipt, audience, ceilings)?;
                fingerprint = Sha256::new_with_prefix(b"rtdb.lifecycle/export-publication/v1\0")
                    .chain_update(fingerprint).chain_update(source.source.parent.0.as_bytes())
                    .chain_update(&source.birth_key).finalize().into();
                Some(copy)
            }
            (_, Some(_)) => return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Copy authorization requires its exact attachment").into()),
        };
        if let LifecycleRequest::MovePool { name, from_pool, to_pool, db, route_generation } = request {
            if caller.in_pool(&to_pool, Some(receipt_key)) != CallerStep::Held {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::POOL_SCOPE, "Caller is not authorized for the destination pool").into());
            }
            return Ok(self.settle_pool_move(name, from_pool, to_pool, db, route_generation, receipt_key, now_millis, fingerprint, budget).await?);
        }

        // An immutable lineage is never re-created from an earlier cut: refused before any receipt or act. The act requires the birth record.
        if let Some(rebuilt) = request.base_rebuilds() {
            self.records.refuse_immutable_rebuild(&self.cell, rebuilt).await?;
        }

        let planned = request.plan_receipt(self.entropy())?;
        let home = request.receipt_home();
        let pool_ref = &pool;
        if let LifecycleRequest::PrepareFork {
            reservation, parent_db, child, cut, evidence, filter, feed_key, history_window, custody_edep, statement, audience, purpose, ..
        } = &request {
            match fork_shape(parent_db == child, filter.is_some(), *purpose == rtdb_history::lineage::ForkPurpose::Continue) {
                ForkShape::Itself =>
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A fork requires a distinct child database").into()),
                ForkShape::PartOfTheParent =>
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A fork that continues its parent takes no filter").into()),
                ForkShape::Admissible => {}
            }
            if let Some(filter) = filter {
                rtdb_history::fork_scope::admit_fork_filter(filter)?;
                if cut.time_micros.is_none() {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time").into());
                }
            }
            let window = self.policy.asked(*history_window)?;
            let retry_digest = fork_retry_digest(receipt_key, fingerprint)?;
            if self.records.receipts().read(&self.records.receipt_key(pool_ref, receipt_key)?).await?.is_none() {
                self.require_fork_placement_for_order(*parent_db, pool_ref, receipt_key).await?;
            }
            return self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, ReceiptClaim::Ordinary(planned),
                |_, _| async move {
                    self.require_fork_placement_for_order(*parent_db, pool_ref, receipt_key).await?;
                    let expires_at = self.prepare_fork_expiry(pool_ref, receipt_key, fingerprint, budget).await?;
                    self.dispatch(pool_ref, LifecycleAct::PrepareFork {
                        retry_digest,
                        reservation: *reservation,
                        custody_edep: *custody_edep,
                        parent: *parent_db,
                        child: *child,
                        cut: *cut,
                        evidence: evidence.clone(),
                        filter: filter.clone(),
                        feed_key: feed_key.clone(),
                        window,
                        expires_at,
                        statement: *statement,
                        audience: *audience,
                        purpose: *purpose,
                    }, budget).await
                },
            ).await;
        }
        if let LifecycleRequest::Restore { db, target, statement, sender, keep_as, history_window, custody_edep, .. } = &request {
            let retry_digest = request.restore_digest(receipt_key)?;
            let window = self.policy.asked(*history_window)?;
            let refused = match self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, ReceiptClaim::Ordinary(planned),
                |_, selected| async move {
                    let keep_as = match (keep_as, selected) {
                        (None, None) => None,
                        (Some(name), Some(child)) => Some((name.clone(), child)),
                        _ => return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, "The Restore receipt has a different kept database plan")),
                    };
                    self.dispatch(pool_ref, LifecycleAct::Restore {
                        custody_edep: *custody_edep,
                        db: *db,
                        target: *target,
                        statement: statement.clone(),
                        sender: sender.clone(),
                        keep_as,
                        window,
                        retry_digest,
                    }, budget).await
                },
            ).await {
                Ok(outcome) => return Ok(outcome),
                Err(refused) => refused,
            };
            return Err(self.refused_restore(pool_ref, *db, retry_digest, planned, refused, budget).await);
        }

        if let LifecycleRequest::Drop { name, db, record, scope, lost, .. } = &request {
            record.require_writer()?;
            self.refuse_foreign_branch_end(*db, &record.basis).await?;
            let mut selected = record.clone();
            selected.origin.retry = Some(rtdb_cell_registers::records::RetryId::new(
                caller.principal(), receipt_key.key.as_bytes(),
            ));
            let plan = rtdb_cell_registers::records::DropPlan { database: *db, name: name.clone(), record: selected };
            return self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, ReceiptClaim::Drop(plan),
                |_, _| async move {
                    let key = self.records.receipt_key(pool_ref, receipt_key)?;
                    let plan = self.records.receipts().read(&key).await?
                        .filter(|record| record.value.request_fingerprint == fingerprint)
                        .and_then(|record| record.value.drop_plan)
                        .filter(|plan| plan.database == *db && &plan.name == name)
                        .ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The original Drop plan is unavailable"))?;
                    self.dispatch(pool_ref, LifecycleAct::Drop {
                        name: plan.name, db: plan.database, record: plan.record, scope: *scope, lost: lost.clone(),
                    }, budget).await
                },
            ).await;
        }

        // Check HistoryPolicy at admission before writing a receipt or dispatching an act (T6).
        let act = match &request {
            LifecycleRequest::Create { name, history_window, planned, custody, lineage_policy, statement, custody_edep, audience, ceilings, .. } => {
                ceilings.require_within(audience)?;
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Create {
                    custody_edep: *custody_edep,
                    name: name.clone(),
                    db: *planned,
                    window,
                    custody: *custody, lineage_policy: *lineage_policy,
                    access: TenantAccess::restricted(audience.clone(), ceilings.clone()),
                    statement: *statement,
                    claim: IdClaim::First,
                }
            }
            LifecycleRequest::Fork { parent_db, cut_position, filter, child, history_window, planned, custody_edep, .. } => {
                if let Some(filter) = filter {
                    rtdb_history::fork_scope::admit_fork_filter(filter)?;
                }
                let window = self.policy.asked(*history_window)?;
                LifecycleAct::Fork {
                    custody_edep: *custody_edep,
                    child: child.clone(),
                    db: *planned,
                    parent: *parent_db,
                    cut_position: cut_position.0,
                    filter: filter.clone(),
                    window,
                }
            }
            LifecycleRequest::PrepareFork { .. } | LifecycleRequest::Restore { .. }
            | LifecycleRequest::Drop { .. } | LifecycleRequest::MovePool { .. } => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The desk settles this request before the common dispatch").into());
            }
            LifecycleRequest::Attach { child, name, .. } => LifecycleAct::Attach { name: name.clone(), db: *child },
            LifecycleRequest::DiscardFork { db, order, target, .. } => {
                if target.parent == *db {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A fork requires a distinct child database").into());
                }
                if step::filter_lacks_time(target.filtered, target.cut.time_micros.is_some()) {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time").into());
                }
                let expected_feed_key = rtdb_log::feed_key::at_birth(&target.feed_key, db.0);
                if let Some(named) = self.records.named(&self.cell, *db).await?
                    && another_reservation(&named.value, *order, target, &expected_feed_key)
                {
                    return Err(Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation").into());
                }
                LifecycleAct::DiscardFork { child: *db, order: *order, target: target.clone() }
            }
            LifecycleRequest::EditHistoryWindow { name, db, window, .. } => {
                self.policy.check(*window)?;
                LifecycleAct::EditHistoryWindow { name: name.clone(), db: *db, window: *window }
            }
            LifecycleRequest::Suspend { db, identity, .. } => {
                LifecycleAct::Suspend { db: *db, identity: identity.clone() }
            }
            LifecycleRequest::Resume { db, suspension, expected_cut, retry_key, .. } => {
                LifecycleAct::Resume {
                    db: *db, suspension: suspension.clone(), expected_cut: *expected_cut,
                    order: rtdb_cell_registers::standing::ResumeOrder {
                        key: receipt_key.clone(), fingerprint, retry_key: retry_key.clone(),
                    },
                }
            }
            LifecycleRequest::ClearQuarantine { name, db, seal, .. } => {
                LifecycleAct::ClearQuarantine { name: name.clone(), db: *db, seal: seal.clone() }
            }
            LifecycleRequest::SealTerminal { db, evidence, .. } => {
                if evidence.database != *db {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE, "Terminal-seal evidence names another database").into());
                }
                evidence.validate_split()?;
                if evidence.retain_for > self.policy.max_window().as_secs() {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION, format!(
                            "This history policy allows a terminal retention hold of at most {} seconds",
                            self.policy.max_window().as_secs()
                        )).with_remedy(rtdb_value::error::Remedy::RetentionTooLong { greatest_seconds: self.policy.max_window().as_secs() }).into());
                }
                LifecycleAct::SealTerminal { db: *db, evidence: evidence.clone() }
            }
            LifecycleRequest::Extension { .. } => return Err(rtdb_cell_registers::extension::unsupported().into()),
        };

        let claimed_before = match &request {
            LifecycleRequest::Attach { child, name, reservation_receipt, .. } =>
                self.free_attach_receipt(pool_ref, receipt_key, fingerprint, *child, name.as_ref(), reservation_receipt).await?,
            _ => false,
        };
        let request_ref = &request;
        let claim = match brought_by {
            Some(node) => ReceiptClaim::Placed(planned, node),
            None => ReceiptClaim::Ordinary(planned),
        };
        let refused = match self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, claim, move |created_fresh, _| async move {
            // The reservation of a placed create was asked before its receipt.
            if let LifecycleRequest::Create { founder: FounderProvision::Declare { id_chosen: true, .. }, planned, .. } = request_ref {
                let owner = rtdb_cell_registers::records::RetryId::new(caller.principal(), receipt_key.key.as_bytes());
                self.refuse_ended_unborn(*planned, &owner, &rtdb_value::ordered_hex::hex_bytes(&fingerprint)).await?;
            }
            if matches!(request_ref, LifecycleRequest::Create { .. } | LifecycleRequest::Fork { .. }) {
                self.records.require_open_route_pool(&self.cell, pool_ref).await?;
            }
            // A birth that an earlier key of the same caller began. Its own head or birth root is no other database's.
            let mut continued = false;
            // The caller chose the id, so whichever of its keys came first, a birth under the id is its own.
            let mut held = false;
            if let LifecycleRequest::Create { founder, planned, name, custody, lineage_policy, statement, audience, ceilings, .. } = request_ref {
                let owner = rtdb_cell_registers::records::RetryId::new(caller.principal(), receipt_key.key.as_bytes());
                let provision = match founder {
                    FounderProvision::Declare { stale_work_bound_micros, id_chosen } => {
                        let provision = rtdb_cell_registers::records::Provisioned {
                            owner: owner.clone(),
                            request: rtdb_value::ordered_hex::hex_bytes(&fingerprint),
                            pool: pool_ref.clone(),
                            stale_work_bound_micros: *stale_work_bound_micros,
                            held_until_micros: id_chosen.then(|| rtdb_cell_registers::records::Provisioned::held_from(now_millis)),
                        };
                        let birth = rtdb_cell_registers::records::NamedRecord {
                            custody: *custody, lineage_policy: *lineage_policy,
                            birth_access: Some(TenantAccess::restricted(audience.clone(), ceilings.clone())),
                            provisioned: Some(provision.clone()),
                            ..rtdb_cell_registers::records::NamedRecord::new(name.as_str(), *statement)
                        };
                        if self.records.named(&self.cell, *planned).await?.is_none() {
                            self.reserve_birth(pool_ref, *planned, &birth).await?;
                        }
                        // An earlier key of the same caller may have reserved the id for this very request.
                        match self.records.named(&self.cell, *planned).await?.and_then(|birth| birth.value.provisioned) {
                            Some(reserved) if reserved.same_birth(&provision) => {
                                continued = reserved.owner != owner;
                                reserved
                            }
                            _ => provision,
                        }
                    }
                    FounderProvision::Reserved(provision) if admission_step::founder_reserved(provision.owned_by(&owner), &provision.pool == pool_ref) => {
                        continued = provision.owner != owner;
                        provision.clone()
                    }
                    FounderProvision::Reserved(_) => return Err(Anomaly::from_code(
                        rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The founder reservation belongs to a different birth",
                    )),
                };
                let birth = self.records.named(&self.cell, *planned).await?;
                if birth.as_ref().and_then(|birth| birth.value.provisioned.as_ref()) != Some(&provision) {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The database id belongs to a different birth"));
                }
                held = provision.held_until_micros.is_some();
                // The birth finished under an earlier key and the database has moved since. This pool has nothing to finish.
                if continued && let Some(route) = self.records.read_route(&self.cell, *planned).await? && route.value.pool != *pool_ref {
                    return Err(Anomaly::moved(route.value.pool.as_str(), route.value.generation.0));
                }
            }

            let (first, owns_retry) = admission_step::birth_attempt(held, created_fresh, continued);
            let own = owns_retry.then(|| act.clone().retried());
            let act = if first { act } else { act.retried() };
            if let LifecycleRequest::Attach { child, source, feed_key, name, placement, reservation_receipt, audience, ceilings, .. } = request_ref {
                self.claim_attach(caller, pool_ref, *child, *source, feed_key, name.as_ref(), reservation_receipt, audience, ceilings, placement, export).await?;
                return match self.complete_attach(pool_ref, *child, budget).await? {
                    AttachEnd::Published(outcome) => Ok(outcome),
                    AttachEnd::Nothing(why) => Err(why),
                };
            }
            let claimed = self.dispatch(pool_ref, act, budget).await;
            match (own, claimed) {
                // A later key of the same caller bore the database before this first claim. The reservation says whose it is.
                (Some(own), Err(taken)) if taken.is(&Kind::Forbidden(ForbiddenKind::IdTaken)) => self.dispatch(pool_ref, own, budget).await,
                (_, claimed) => claimed,
            }
        }).await {
            Ok(outcome) => return Ok(outcome),
            Err(refused) => refused,
        };
        Err(match &request {
            LifecycleRequest::Attach { child, .. } if self.gave_up_attach(pool_ref, *child, &refused).await => {
                OrderRefused::given_up(refused.into())
            }
            _ if claimed_before => refused.open(),
            _ => refused,
        })
    }

    /// What `refused` says of every attempt of the restore `retry_digest`. A first attempt can have borne `kept`, the fork of
    /// the head that it did not undo, so it is without effect only if nothing was born. A repeat is without effect once the
    /// database keeps the word that the restore was given up, because no attempt shows a restored head after it.
    async fn refused_restore(
        &self, pool: &Pool, db: Db, retry_digest: [u8; 32], kept: Option<Db>, refused: OrderRefused, budget: &DispatchBudget,
    ) -> OrderRefused {
        if refused.is_without_effect() {
            return if self.never_born(pool, kept, budget).await { refused } else { refused.open() };
        }
        let given_up = refused.is(&Kind::Conflict(ConflictKind::RestoreGivenUp));
        if step::refusal_stands(refused.effect() == OutcomeEffect::NotApplied, given_up) { return refused; }
        match self.dispatcher.read(pool, LifecycleRead::ReplayRestore { db, retry_digest }, budget).await {
            // Another node's answer keeps the kind of its error and not the name.
            Err(error) if error.is(&Kind::Conflict(ConflictKind::RestoreGivenUp)) => OrderRefused::given_up(refused.into()),
            _ => refused,
        }
    }

    /// Whether the fork `kept` was not born, as far as its record and its head can be read. The record of the fork stands before
    /// its head, so only the head says that it was born.
    async fn never_born(&self, pool: &Pool, kept: Option<Db>, budget: &DispatchBudget) -> bool {
        let Some(child) = kept else { return true };
        match self.records.named(&self.cell, child).await {
            Ok(None) => true,
            Ok(Some(_)) => matches!(
                self.dispatcher.read(pool, LifecycleRead::Head { db: child }, budget).await, Ok(LifecycleReadAnswer::Head(None)),
            ),
            Err(_) => false,
        }
    }

    /// Whether `refused` answers an attach of `child` that no attempt ever published or will: its expiry or a discard took the
    /// fork, and that stays. A disposition that cannot be read leaves it open.
    async fn gave_up_attach(&self, pool: &Pool, child: Db, refused: &Anomaly) -> bool {
        let selected = refused.is(&Kind::Conflict(ConflictKind::ForkDiscardSelected));
        let disposition = if selected {
            self.records.fork_disposition(pool, child).await.map(|found| found.map(|state| state.value.never_attached()))
        } else {
            Ok(None)
        };
        attach_abandoned(selected, disposition)
    }

    /// An attach has one receipt key for each fork reservation, and its fingerprint holds the name. If the name was taken, the
    /// claim ended and the receipt has no outcome, so it would refuse the same fork under every other name. The receipt of
    /// another request goes when it says nothing any more: no claim stands, or the one that stands is this request's own.
    /// The claim alone decides what the fork publishes, so a request that still runs under the deleted receipt either makes
    /// that claim first, and this one is refused, or finds this one's. True if this request's own claim stands already without
    /// its receipt: then the attach goes on, whatever this attempt says.
    async fn free_attach_receipt(
        &self, pool: &Pool, receipt_key: &ReceiptKey, fingerprint: [u8; 32], child: Db, name: Option<&DatabaseName>, owner: &ReceiptKey,
    ) -> Result<bool> {
        let held = self.records.receipts().read(&self.records.receipt_key(pool, receipt_key)?).await?.map(|held| held.value);
        let receipt = held.as_ref().map(|held| (held.outcome.is_some(), held.request_fingerprint == fingerprint));
        let claim = self.records.fork_disposition(pool, child).await?.map(|attach| {
            attach.value.binding().map(|binding| (binding.owner == *owner, binding.name.as_deref() == name.map(DatabaseName::as_str)))
        });
        let freed = attach_recovery(receipt, claim);
        if let Some(held) = held && freed.delete {
            self.records.delete_unfinished_receipt(pool, receipt_key, held.request_fingerprint).await?;
        }
        Ok(freed.goes_on)
    }

    /// The caller presented a pool-lifecycle grant at the control process.
    pub(crate) async fn retire_pool(
        &self, pool: Pool, mode: PoolRetirement, receipt_key: &ReceiptKey, now_millis: i64, budget: &DispatchBudget,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let mut hash = Sha256::new();
        hash.update(match mode {
            PoolRetirement::RetireIfEmpty => b"rtdb/retire-pool/v1\0".as_slice(),
            PoolRetirement::BeginDrain => b"rtdb/begin-pool-drain/v1\0".as_slice(),
        });
        hash.update(pool.as_str().as_bytes());
        let fingerprint = hash.finalize().into();
        let pool_ref = &pool;
        self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, ReceiptHome::Pool, ReceiptClaim::Ordinary(None), move |_, _| async move {
            self.dispatch(pool_ref, LifecycleAct::RetirePool { pool: pool_ref.clone(), mode }, budget).await
        }).await
    }

    /// Whether no other pool can hold a receipt of an order at `home`. A route that cannot be read leaves that open.
    async fn keeps_every_receipt(&self, home: ReceiptHome) -> bool {
        keeps_every_receipt(match home {
            ReceiptHome::Pool => ReceiptRoute::Pool,
            ReceiptHome::Birth(database) => self.receipt_route(database, true).await,
            ReceiptHome::Routed(database) => self.receipt_route(database, false).await,
        })
    }

    /// The route by which `database` is served. `bears`: the order bears the database.
    async fn receipt_route(&self, database: Db, bears: bool) -> ReceiptRoute {
        match self.records.read_route(&self.cell, database).await {
            Ok(Some(route)) if route.value.generation == RouteGeneration::FIRST => ReceiptRoute::First,
            Ok(Some(_)) => ReceiptRoute::Moved,
            Ok(None) => ReceiptRoute::Unrouted { bears },
            Err(_) => ReceiptRoute::Unread,
        }
    }

    /// Runs `work` under the receipt of `receipt_key`. The refusal says whether anything was ever recorded under the key
    /// ([`nothing_recorded`]). Whatever is refused before the receipt was compared leaves that open, and so does a failure to
    /// record what `work` did ([`AfterApply`]).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn with_receipt<F, Fut>(
        &self,
        pool: &Pool,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        fingerprint: [u8; 32],
        home: ReceiptHome,
        claim: ReceiptClaim,
        work: F,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused>
    where
        F: FnOnce(bool, Option<Db>) -> Fut,
        Fut: std::future::Future<Output = Result<LifecycleOutcome>> + Send,
    {
        // Check receipt key against the single per-pool `expired_through` watermark and skew (T37).
        let watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        check_receipt_admission(receipt_key, now_millis, self.max_future_skew_millis, watermark)?;

        let initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned: claim.planned(),
            fork_expires_at: None,
            drop_plan: match &claim {
                ReceiptClaim::Drop(record) => Some(record.clone()),
                ReceiptClaim::Ordinary(_) | ReceiptClaim::Placed(..) | ReceiptClaim::Move(_) | ReceiptClaim::Loss(_) => None,
            },
            loss_plan: match &claim {
                ReceiptClaim::Loss(plan) => Some(plan.clone()),
                ReceiptClaim::Ordinary(_) | ReceiptClaim::Placed(..) | ReceiptClaim::Move(_) | ReceiptClaim::Drop(_) => None,
            },
            brought_by: match &claim {
                ReceiptClaim::Placed(_, node) => Some(node.clone()),
                ReceiptClaim::Ordinary(_) | ReceiptClaim::Move(_) | ReceiptClaim::Loss(_) | ReceiptClaim::Drop(_) => None,
            },
            ordered_again: false,
            outcome: None,
            issued_at_millis: receipt_key.issued_at_millis,
        };

        let (created_fresh, existing) = match self.records.begin_receipt(pool, receipt_key, &initial).await? {
            Ok(_) => (true, None),
            Err(existing) => (false, Some(existing.value)),
        };

        // Re-read the pool watermark after receipt creation/lookup so an admission that observed a
        // stale watermark cannot recreate a deleted receipt and dispatch after the watermark passed
        // the key.
        let confirmed_watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        let existing_view = existing.as_ref().map(|record| ExistingReceipt {
            fingerprint_matches: record.request_fingerprint == fingerprint,
            outcome: record.outcome.clone(),
        });
        match admit_receipt_step(
            receipt_key.issued_at_millis,
            now_millis,
            self.max_future_skew_millis,
            confirmed_watermark,
            existing_view.as_ref(),
        ) {
            ReceiptAdmissionStep::Expired => {
                if admission_step::remove_unfinished(created_fresh, matches!(claim, ReceiptClaim::Move(_))) {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(rtdb_cell_registers::errors::receipt_expired().into());
            }
            ReceiptAdmissionStep::FutureSkew => {
                if admission_step::remove_unfinished(created_fresh, matches!(claim, ReceiptClaim::Move(_))) {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(rtdb_cell_registers::errors::receipt_skew().into());
            }
            ReceiptAdmissionStep::Conflict => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request").into());
            }
            ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),
            ReceiptAdmissionStep::Dispatch => {}
        }
        let key = self.records.receipt_key(pool, receipt_key)?;
        // Two attempts under one key can run at once. The first one must not say that nothing was done while this one does it.
        if !created_fresh {
            match self.records.order_again(pool, receipt_key, fingerprint).await? {
                UpdateOutcome::Applied(_) | UpdateOutcome::Unchanged(_) => {}
                UpdateOutcome::Contended =>
                    return Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The receipt of the order kept changing; retry").into()),
            }
        }
        // A concurrent retry may win completion, in which case return the recorded outcome.
        let selected = standing_plan(existing.as_ref().map(|record| record.planned), initial.planned);
        let error = match work(created_fresh, selected).await {
            Ok(outcome) => return Ok(self.complete_receipt(pool, receipt_key, now_millis, fingerprint, outcome).await?),
            Err(error) => error,
        };
        let (unfinished, alone) = match self.records.receipts().read(&key).await {
            Ok(Some(record)) if record.value.request_fingerprint == fingerprint => match record.value.outcome {
                // Another attempt under the key finished the order.
                Some(outcome) => return Ok(outcome),
                None => (true, !record.value.ordered_again),
            },
            // A receipt that is gone, belongs to another request or could not be read does not say that nothing took effect.
            Ok(_) | Err(_) => (false, false),
        };
        let on_its_way = [rtdb_log::errors::MOVING, rtdb_log::errors::RESUMING].contains(&error.code);
        let error = if step::prior_use_unknown(created_fresh, on_its_way, error.moved_to().is_some()) {
            error.with_prior_use_unknown()
        } else {
            error
        };
        // An act marks its error as soon as one of its writes can stand, so a kind that says "not applied" speaks of an act that
        // sent none ([`crate::lifecycle::own_write`]).
        let for_certain = error.effect() == OutcomeEffect::NotApplied;
        let only_here = self.keeps_every_receipt(home).await;
        Err(if nothing_recorded(created_fresh, for_certain, unfinished, alone, only_here) {
            OrderRefused::unrecorded(error)
        } else {
            error.into()
        })
    }

    async fn prepare_fork_expiry(&self, pool: &Pool, receipt: &ReceiptKey, fingerprint: [u8; 32], budget: &DispatchBudget) -> Result<i64> {
        let key = self.records.receipt_key(pool, receipt)?;
        let unsettled = || Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The prepared fork receipt is unsettled");
        let known = self.records.receipts().read(&key).await?.filter(|record| record.value.request_fingerprint == fingerprint)
            .ok_or_else(unsettled)?;
        if let Some(expires_at) = known.value.fork_expires_at { return Ok(expires_at); }
        let LifecycleReadAnswer::ForkTime { lo_micros, .. } = self.dispatcher.read(pool, LifecycleRead::fork_time(), budget).await?
            else { return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The pool did not answer the fork keeper time")); };
        let expires_at = step::reservation_end(lo_micros.div_euclid(1_000));
        match self.records.reserve_fork_until(pool, receipt, fingerprint, expires_at).await? {
            UpdateOutcome::Applied(record) | UpdateOutcome::Unchanged(Some(record))
                if record.value.request_fingerprint == fingerprint => record.value.fork_expires_at.ok_or_else(unsettled),
            _ => Err(unsettled()),
        }
    }

    /// Records what an order did, and answers what the receipt says then. The order is done by now, so no failure here may
    /// tell its caller that it was not.
    pub(super) async fn complete_receipt(
        &self, pool: &Pool, receipt_key: &ReceiptKey, now_millis: i64, fingerprint: [u8; 32],
        outcome: LifecycleOutcome,
    ) -> AfterApply<LifecycleOutcome> {
        let finish = self
            .records
            .finish_receipt(pool, receipt_key, fingerprint, outcome.clone())
            .await?;
        let (applied, recorded) = match finish {
            UpdateOutcome::Applied(tagged) => (true, Some(tagged.value)),
            UpdateOutcome::Unchanged(existing) => (false, existing.map(|t| t.value)),
            UpdateOutcome::Contended => {
                let latest = self
                    .records
                    .receipts()
                    .read(&self.records.receipt_key(pool, receipt_key)?)
                    .await?
                    .map(|t| t.value);
                (false, latest)
            }
        };
        let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {
            fingerprint_matches: record.request_fingerprint == fingerprint,
            outcome: record.outcome.clone(),
        });
        match finish_receipt_step(outcome, applied, recorded_view.as_ref()) {
            FinishReceiptStep::Recorded(recorded) | FinishReceiptStep::ReplayWinner(recorded) => {
                Ok(recorded)
            }
            FinishReceiptStep::Conflict => Err(Anomaly::from_code(rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request").into()),
            FinishReceiptStep::Unavailable => {
                let latest_watermark = self
                    .records
                    .receipt_watermarks()
                    .read(&self.records.receipt_watermark_key(pool)?)
                    .await?
                    .map_or(i64::MIN, |t| t.value);
                check_receipt_admission(receipt_key, now_millis, self.max_future_skew_millis, latest_watermark)?;
                Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Lifecycle receipt could not be finalized or read back").into())
            }
        }
    }
}
