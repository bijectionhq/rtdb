//! Authorizes lifecycle orders and settles their retry receipts.

use super::*;
use rtdb_value::{names::CellName, tenant::TenantSelectors};

impl LifecycleDesk {
    pub(crate) fn local_audience(&self, creator: &str, additional: Option<TenantSelectors>) -> Result<TenantSelectors> {
        TenantSelectors::for_local(CellName::try_from(self.cell.to_string())?, creator, additional)
    }

    /// Admits `request` under `caller` and `receipt_key`, returning its idempotent
    /// [`LifecycleOutcome`].
    pub async fn admit(
        &self,
        caller: &CallerScope,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        mut request: LifecycleRequest,
    ) -> Result<LifecycleOutcome> {
        let pool = request.pool().clone();
        if !caller.admits_pool(&pool) {
            return Err(Anomaly::from_code(crate::errors::POOL_SCOPE, format!("Caller is not authorized to act on pool {pool}")));
        }
        let opened = match &request {
            LifecycleRequest::Extension { order, .. } => Some(
                self.extension.ok_or_else(super::super::extension::unsupported)?.open(order)?,
            ),
            _ => None,
        };
        let verb = opened.as_ref().map(|order| order.verb()).or_else(|| request.base_verb())
            .ok_or_else(super::super::extension::unsupported)?;
        if !self.authorizer.admits(caller.principal(), request.target(), verb).await? {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller is not authorized for this lifecycle verb"));
        }

        // A ledger is never re-created from an earlier cut: refused before any receipt or act.
        let rebuilt = match (&mut request, opened.as_deref()) {
            (LifecycleRequest::Extension { db, .. }, Some(opened)) => opened.rebuilds(*db),
            (request, _) => request.base_rebuilds(),
        };
        if let Some(rebuilt) = rebuilt {
            self.records.require_rebuildable(&self.cell, rebuilt).await?;
        }

        if let LifecycleRequest::Extension { order, .. } = &mut request {
            *order = opened.as_deref().ok_or_else(super::super::extension::unsupported)?.canonical()?;
        }
        let fingerprint = request.fingerprint()?;

        // Check HistoryPolicy at admission before writing a receipt or dispatching an act (T6).
        let act = match &request {
            LifecycleRequest::Create { name, history_window, planned, class, census, custody_edep, audience, .. } => {
                let window = self.policy.resolve(*history_window)?;
                if receipt_key.principal != caller.principal() {
                    return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "A create receipt must belong to its creator"));
                }
                LifecycleAct::Create {
                    custody_edep: *custody_edep,
                    name: name.clone(),
                    db: *planned,
                    window,
                    class: *class,
                    census: census.clone(),
                    access: TenantAccess::restricted(audience.clone()),
                    claim: IdClaim::First,
                }
            }
            LifecycleRequest::Fork { parent_db, cut_position, filter, child, history_window, planned, custody_edep, .. } => {
                if let Some(filter) = filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                }
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Fork {
                    custody_edep: *custody_edep,
                    child: child.clone(),
                    db: *planned,
                    parent: *parent_db,
                    cut_position: *cut_position,
                    filter: filter.clone(),
                    window,
                }
            }
            LifecycleRequest::PrepareFork {
                parent_db, child, cut, evidence, filter, feed_key, history_window, expires_at, custody_edep, ..
            } => {
                if parent_db == child {
                    return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
                }
                if let Some(filter) = filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                    if cut.time_micros.is_none() {
                        return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
                    }
                }
                let window = self.policy.resolve(*history_window)?;
                if self.records.fork_disposition(&pool, *child).await?.is_some_and(|state| {
                    matches!(state.value, ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. })
                }) {
                    return Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
                }
                LifecycleAct::PrepareFork {
                    custody_edep: *custody_edep,
                    parent: *parent_db,
                    child: *child,
                    cut: *cut,
                    evidence: evidence.clone(),
                    filter: filter.clone(),
                    feed_key: feed_key.clone(),
                    window,
                    expires_at: *expires_at,
                }
            }
            LifecycleRequest::Attach { child, name, .. } => LifecycleAct::Attach { name: name.clone(), db: *child },
            LifecycleRequest::DiscardFork { db, order, target, .. } => {
                if target.parent == *db {
                    return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
                }
                if let Some(filter) = &target.filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                    if target.cut.time_micros.is_none() {
                        return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
                    }
                }
                let expected_feed_key = rtdb_log::feed_key::at_birth(&target.feed_key, db.0);
                let expected_source = ForkSource { parent: target.parent, cut: target.cut };
                if let Some(named) = self.records.named(&self.cell, *db).await?.map(|tagged| tagged.value)
                    && (named.feed_key != expected_feed_key || named.fork_source != Some(expected_source))
                {
                    return Err(Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation"));
                }
                LifecycleAct::DiscardFork { child: *db, order: *order, target: target.clone() }
            }
            LifecycleRequest::EditHistoryWindow { name, db, window, .. } => {
                self.policy.check(*window)?;
                LifecycleAct::EditHistoryWindow { name: name.clone(), db: *db, window: *window }
            }
            LifecycleRequest::Drop { name, db, record, scope, .. } => {
                LifecycleAct::Drop { name: name.clone(), db: *db, record: record.clone(), scope: *scope }
            }
            LifecycleRequest::Restore { name, db, target_position, keep_as, history_window, custody_edep, .. } => {
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Restore {
                    custody_edep: *custody_edep,
                    name: name.clone(),
                    db: *db,
                    target_position: *target_position,
                    keep_as: keep_as.clone(),
                    window,
                    retry_digest: fingerprint,
                }
            }
            LifecycleRequest::Suspend { name, db, identity, .. } => {
                LifecycleAct::Suspend { name: name.clone(), db: *db, identity: identity.clone() }
            }
            LifecycleRequest::Resume { name, db, expected_head, .. } => {
                LifecycleAct::Resume { name: name.clone(), db: *db, expected_head: *expected_head }
            }
            LifecycleRequest::MovePool { to_pool, db, .. } => {
                LifecycleAct::MovePool { db: *db, to_pool: to_pool.clone() }
            }
            LifecycleRequest::ClearQuarantine { name, db, seal, .. } => {
                LifecycleAct::ClearQuarantine { name: name.clone(), db: *db, seal: seal.clone() }
            }
            LifecycleRequest::SealTerminal { name, db, evidence, .. } => {
                if evidence.database != *db {
                    return Err(Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE, "Terminal-seal evidence names another database"));
                }
                evidence.validate_split()?;
                if evidence.retain_for > self.policy.max_window.as_secs() {
                    return Err(Anomaly::from_code(crate::errors::TERMINAL_RETENTION, format!(
                            "This history policy allows a terminal retention hold of at most {} seconds",
                            self.policy.max_window.as_secs()
                        )));
                }
                LifecycleAct::SealTerminal { name: name.clone(), db: *db, evidence: evidence.clone() }
            }
            LifecycleRequest::DeclareLost { name, db, successor, history_window, evidence, custody_edep, .. } => {
                check_loss_evidence(evidence)?;
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::DeclareLost {
                    custody_edep: *custody_edep,
                    name: name.clone(),
                    db: *db,
                    successor: successor.clone(),
                    window,
                    evidence: evidence.clone(),
                }
            }
            LifecycleRequest::EditCensusRegister { name, db, declaration, .. } => {
                LifecycleAct::EditCensusRegister { name: name.clone(), db: *db, declaration: declaration.clone() }
            }
            LifecycleRequest::Extension { name, db, order, .. } => {
                opened.as_deref().ok_or_else(super::super::extension::unsupported)?.validate()?;
                LifecycleAct::Extension { name: name.clone(), db: *db, order: order.clone() }
            }
        };

        let planned = request.planned();
        let pool_ref = &pool;
        let request_ref = &request;
        let outcome = self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, planned, move |created_fresh, watermark| async move {
            if matches!(request_ref, LifecycleRequest::Create { .. } | LifecycleRequest::Fork { .. }) {
                self.records.require_open_route_pool(&self.cell, pool_ref).await?;
            }

            let act = if created_fresh { act } else { act.retried() };
            if let LifecycleRequest::Attach { child, name, placement, reservation_receipt, audience, .. } = request_ref {
                self.claim_attach(caller, pool_ref, *child, name.as_ref(), reservation_receipt, audience, watermark).await?;
                return self.complete_attach(pool_ref, placement, name.clone(), *child).await;
            }
            if let LifecycleRequest::MovePool { name, db, to_pool, route_generation, .. } = request_ref {
                self.prepare_pool_move(pool_ref, name.clone(), *db, to_pool.clone(), *route_generation, receipt_key).await
            } else {
                self.dispatch(pool_ref, act).await
            }
        }).await?;

        // The keeper result is durable before publication. A receipt replay also finishes publication
        // and the source marker, including when control stopped between these steps.
        if let (LifecycleRequest::MovePool { name, db, to_pool, .. }, LifecycleOutcome::PoolMoved { .. }) = (request, &outcome)
        {
            self.finish_pool_move(&pool, name, db, to_pool, &Relocation::Lifecycle(receipt_key.clone())).await?;
        }
        Ok(outcome)
    }

    /// The caller presented a pool-lifecycle grant at the control process.
    pub(crate) async fn retire_pool(
        &self, pool: Pool, mode: PoolRetirement, receipt_key: &ReceiptKey, now_millis: i64,
    ) -> Result<LifecycleOutcome> {
        let mut hash = Sha256::new();
        hash.update(match mode {
            PoolRetirement::RetireIfEmpty => b"rtdb/retire-pool/v1\0".as_slice(),
            PoolRetirement::BeginDrain => b"rtdb/begin-pool-drain/v1\0".as_slice(),
        });
        hash.update(pool.as_str().as_bytes());
        let fingerprint = hash.finalize().into();
        let pool_ref = &pool;
        self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, None, move |_, _| async move {
            self.dispatch(pool_ref, LifecycleAct::RetirePool { pool: pool_ref.clone(), mode }).await
        }).await
    }

    async fn with_receipt<F, Fut>(
        &self,
        pool: &Pool,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        fingerprint: [u8; 32],
        planned: Option<Db>,
        work: F,
    ) -> Result<LifecycleOutcome>
    where
        F: FnOnce(bool, i64) -> Fut,
        Fut: std::future::Future<Output = Result<LifecycleOutcome>> + Send,
    {
        // Check receipt key against the single per-pool `expired_through` watermark and skew (T37).
        let watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        receipt_key.check_admission(now_millis, self.max_future_skew_millis, watermark)?;

        let initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned,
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
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::from_code(crate::errors::RECEIPT_EXPIRED, "Retry key issued_at is at or below the pool's expired_through watermark"));
            }
            ReceiptAdmissionStep::FutureSkew => {
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::from_code(crate::errors::RECEIPT_SKEW, "Retry key issued_at exceeds allowed clock skew"));
            }
            ReceiptAdmissionStep::Conflict => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request"));
            }
            ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),
            ReceiptAdmissionStep::Dispatch => {}
        }
        // A concurrent retry may win completion, in which case return the recorded outcome.
        let outcome = work(created_fresh, confirmed_watermark).await?;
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
            FinishReceiptStep::Conflict => Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request")),
            FinishReceiptStep::Unavailable => {
                let latest_watermark = self
                    .records
                    .receipt_watermarks()
                    .read(&self.records.receipt_watermark_key(pool)?)
                    .await?
                    .map_or(i64::MIN, |t| t.value);
                receipt_key.check_admission(now_millis, self.max_future_skew_millis, latest_watermark)?;
                Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Lifecycle receipt could not be finalized or read back"))
            }
        }
    }
}
