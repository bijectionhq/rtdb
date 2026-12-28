//! Authorizes lifecycle orders and settles their retry receipts.

use rtdb_value::error::public;
use rtdb_cell_registers::standing::ReceiptKey;
use super::*;
use crate::lifecycle::receipt_step::{ForkReplay, attach_abandoned, attach_recovery, fork_replay_step, preparation_matches};
use rtdb_store::register::NodeId;
use rtdb_cell_registers::records::check_receipt_admission;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{AfterApply, OutcomeEffect};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w50_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w49_step;

use admission_step as step;
use admission_w29_step::{self as told, ReceiptSays};
use admission_w41_step::standing_plan;

struct Publication<'a> {
    caller: &'a CallerScope,
    receipt_key: &'a ReceiptKey,
    now_millis: i64,
    brought_by: Option<NodeId>,
    budget: &'a DispatchBudget,
    pool_ref: &'a Pool,
    fingerprint: [u8; 32],
    home: ReceiptHome,
    planned: Option<Db>,
}

pub(super) enum ReceiptClaim {
    Ordinary(Option<Db>),
    /// An order that this node brought to Control for its caller.
    Placed(Option<Db>, NodeId),
    Move(Db),
    Suspend(SuspensionId),
    Drop(rtdb_cell_registers::records::DropPlan),
    Loss(rtdb_cell_registers::records::LossPlan),
}

impl ReceiptClaim {
    fn planned(&self) -> Option<Db> {
        match self {
            Self::Ordinary(planned) | Self::Placed(planned, _) => *planned,
            Self::Move(database) => Some(*database),
            Self::Loss(plan) => Some(plan.successor),
            Self::Drop(_) | Self::Suspend(_) => None,
        }
    }
}

/// The order that a caller says it gave under its receipt key.
#[derive(Clone, Copy, Debug)]
pub enum OwnOrder<'a> {
    Request(&'a LifecycleRequest),
    SuspendDatabase(Db),
    /// Any Drop of this database: its receipt keeps the name and the statement of the first one.
    Drop(Db),
    /// The fork whose reservation the key holds.
    Fork { parent: Db, child: Db },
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
            (Some(receipt), OwnOrder::SuspendDatabase(database)) => step::plan_database_step(
                receipt.suspension_plan.map(|plan| plan.database_id.as_u128()), database.0.as_u128(),
            ),
            (Some(receipt), OwnOrder::Drop(database)) => step::plan_database_step(
                receipt.drop_plan.map(|plan| plan.database.0.as_u128()), database.0.as_u128(),
            ),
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
        let origin = rtdb_cell_registers::records::DropOrigin { caller_label, retry: None, scope_epoch: Some(writer_epoch) };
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

    /// The account orders a stop by database. Only the first admission selects the physical writer.
    /// Even concurrent attempts that observed different writers dispatch the winning receipt's identity.
    pub async fn suspend_database(
        &self, caller: &CallerScope, pool: &Pool, db: Db, retry_key: Vec<u8>, began_by: SuspensionParty, now_millis: i64,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let key = ReceiptKey::issued(caller.principal(), &retry_key)?;
        if caller.in_pool(pool, Some(&key)) != CallerStep::Held {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::POOL_SCOPE, "The account cannot suspend in this pool").into());
        }
        let fingerprint = Sha256::new().chain_update(b"rtdb/admin-suspend/v1\0")
            .chain_update(db.0.as_bytes()).chain_update(&retry_key).finalize().into();
        let budget = &DispatchBudget::standard(&self.monotonic);
        let receipt = self.records.receipts().read(&self.records.receipt_key(pool, &key)?).await?;
        let identity = match receipt {
            Some(record) => record.value.suspension_plan
                .filter(|plan| admission_w49_step::reuse_plan(plan.database_id == db.0, plan.retry_key == retry_key))
                .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::RETRY_CONFLICT, "The receipt belongs to another order"))?,
            None => self.fresh_suspension(pool, db, retry_key, began_by, budget).await?,
        };
        self.with_receipt(pool, &key, now_millis, fingerprint, ReceiptHome::Routed(db), ReceiptClaim::Suspend(identity),
            |_, selected| async move {
                let identity = selected.filter(|identity| identity.database_id == db.0)
                    .ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The suspension plan is unavailable"))?;
                self.dispatch(pool, LifecycleAct::Suspend { db, identity }, budget).await
            },
        ).await
    }

    async fn fresh_suspension(
        &self, pool: &Pool, db: Db, retry_key: Vec<u8>, began_by: SuspensionParty, budget: &DispatchBudget,
    ) -> Result<SuspensionId> {
        let read = self.dispatcher.read(pool, LifecycleRead::Basis { db }, budget).await?;
        let writer_epoch = match read {
            LifecycleReadAnswer::Head(Some(head)) => head.writer_epoch,
            LifecycleReadAnswer::Head(None) => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::UNKNOWN_DATABASE, "The database has no head",
            )),
            _ => return Err(Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "The pool did not answer the head")),
        };
        Ok(SuspensionId { database_id: db.0, writer_epoch, retry_key, began_by })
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
            Err(error) if error.has_detail(public::SUSPENDED) => {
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
        match told::receipt_says(held) {
            ReceiptSays::Conflicts => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request",
            )),
            ReceiptSays::Done(outcome) => return Ok(Some(outcome)),
            ReceiptSays::Begun(_) | ReceiptSays::Absent => (),
        };
        if let Some(done) = self.shown_restore(pool, db, retry_digest).await? { return Ok(Some(*done)); }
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
        self.admit_publication(caller, receipt_key, now_millis, request, Some(node), budget).await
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
        brought_by: Option<NodeId>,
        budget: &DispatchBudget,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.authorize(caller, receipt_key, &request)?;
        let pool = request.pool().clone();
        let fingerprint = request.fingerprint()?;
        if let LifecycleRequest::MovePool { name, from_pool, to_pool, db, route_generation } = request {
            if caller.in_pool(&to_pool, Some(receipt_key)) != CallerStep::Held {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::POOL_SCOPE, "Caller is not authorized for the destination pool").into());
            }
            return Ok(self.settle_pool_move(name, from_pool, to_pool, db, route_generation, receipt_key, now_millis, fingerprint, budget).await?);
        }

        let planned = request.plan_receipt()?;
        let home = request.receipt_home();
        let pool_ref = &pool;
        if let LifecycleRequest::Restore { db, target, statement, sender, custody_edep, .. } = &request {
            let retry_digest = request.restore_digest(receipt_key)?;
            let refused = match self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, ReceiptClaim::Ordinary(planned),
                |_, _| async move {
                    self.dispatch(pool_ref, LifecycleAct::Restore {
                        custody_edep: *custody_edep,
                        db: *db,
                        target: *target,
                        statement: statement.clone(),
                        sender: sender.clone(),
                        retry_digest,
                    }, budget).await
                },
            ).await {
                Ok(outcome) => return Ok(outcome),
                Err(refused) => refused,
            };
            return Err(self.refused_restore(pool_ref, *db, retry_digest, refused, budget).await);
        }
        let publication = Publication { caller, receipt_key, now_millis, brought_by, budget, pool_ref, fingerprint, home, planned };
        self.admit_after_restore(request, publication).await
    }

    async fn admit_after_restore(
        &self, request: LifecycleRequest, publication: Publication<'_>,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let Publication { caller, receipt_key, now_millis, budget, pool_ref, fingerprint, .. } = publication;
        if let LifecycleRequest::Drop { name, db, record, scope, lost, .. } = &request {
            record.require_writer()?;
            self.refuse_foreign_branch_end(*db, &record.basis).await?;
            let mut selected = record.clone();
            selected.origin.retry = Some(rtdb_cell_registers::records::RetryId::new(
                caller.principal(), receipt_key.key.as_bytes(),
            ));
            let plan = rtdb_cell_registers::records::DropPlan { database: *db, name: name.clone(), record: selected };
            return self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, publication.home, ReceiptClaim::Drop(plan),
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

        let act = self.publication_act(&request, receipt_key, fingerprint)?;
        self.publish_under_receipt(request, publication, act).await
    }

    // Check HistoryPolicy before writing a receipt or dispatching an act.
    fn publication_act(&self, request: &LifecycleRequest, receipt_key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<LifecycleAct> {
        Ok(match request {
            LifecycleRequest::Create { name, history_window, planned, custody, statement, custody_edep, audience, ceilings, .. } => {
                ceilings.require_within(audience)?;
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Create {
                    custody_edep: *custody_edep,
                    name: name.clone(),
                    db: *planned,
                    window,
                    custody: *custody,
                    access: TenantAccess::restricted(audience.clone(), ceilings.clone()),
                    statement: *statement,
                    claim: IdClaim::First,
                }
            }
            LifecycleRequest::Fork { parent_db, cut_position, child, history_window, planned, custody_edep, .. } => {
                let window = self.policy.asked(*history_window)?;
                LifecycleAct::Fork {
                    custody_edep: *custody_edep,
                    child: child.clone(),
                    db: *planned,
                    parent: *parent_db,
                    cut_position: cut_position.0,
                    window,
                }
            }
            LifecycleRequest::Extension { .. } => return Err(rtdb_cell_registers::extension::unsupported()),
            _ => self.standing_act(request, receipt_key, fingerprint)?,
        })
    }

    fn standing_act(&self, request: &LifecycleRequest, receipt_key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<LifecycleAct> {
        Ok(match request {
            LifecycleRequest::Create { .. } | LifecycleRequest::Fork { .. } | LifecycleRequest::Extension { .. }
            | LifecycleRequest::Restore { .. }
            | LifecycleRequest::Drop { .. } | LifecycleRequest::MovePool { .. } => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "The desk settles this request before the common dispatch"));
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
                self.check_terminal_hold(evidence.database == *db, evidence.retain_for)?;
                LifecycleAct::SealTerminal { db: *db, evidence: evidence.clone() }
            }
        })
    }

    fn check_terminal_hold(&self, same_database: bool, retain_for: u64) -> Result<()> {
        use admission_w50_step::Hold;
        let limit = self.policy.max_window().as_secs();
        match admission_w50_step::terminal_hold(same_database, retain_for, limit) {
            Hold::Foreign => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::TERMINAL_EVIDENCE, "Terminal-seal evidence names another database",
            )),
            Hold::TooLong => Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION, format!(
                "This history policy allows a terminal retention hold of at most {limit} seconds",
            )).with_remedy(rtdb_value::error::Remedy::RetentionTooLong { greatest_seconds: limit })),
            Hold::Allowed => Ok(()),
        }
    }

    async fn publish_under_receipt(
        &self, request: LifecycleRequest, publication: Publication<'_>, act: LifecycleAct,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let Publication { caller, receipt_key, now_millis, brought_by, budget, pool_ref, fingerprint, home, planned } = publication;
        let request_ref = &request;
        let claim = match brought_by {
            Some(node) => ReceiptClaim::Placed(planned, node),
            None => ReceiptClaim::Ordinary(planned),
        };
        self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, claim, move |created_fresh, _| async move {
            self.require_publication_pool(request_ref, caller, receipt_key, fingerprint, pool_ref).await?;
            let (held, continued) = self.provision_publication(request_ref, caller, receipt_key, now_millis, fingerprint, pool_ref).await?;
            let (first, owns_retry) = admission_step::birth_attempt(held, created_fresh, continued);
            let own = owns_retry.then(|| act.clone().retried());
            let act = if first { act } else { act.retried() };
            let claimed = self.dispatch(pool_ref, act, budget).await;
            match (own, claimed) {
                // A later key of the same caller bore the database before this first claim. The reservation says whose it is.
                (Some(own), Err(taken)) if taken.has_detail(public::ID_TAKEN) => self.dispatch(pool_ref, own, budget).await,
                (_, claimed) => claimed,
            }
        }).await
    }

    async fn require_publication_pool(
        &self, request_ref: &LifecycleRequest, caller: &CallerScope, receipt_key: &ReceiptKey, fingerprint: [u8; 32], pool_ref: &Pool,
    ) -> Result<()> {
        // The reservation of a placed create was asked before its receipt.
        if let LifecycleRequest::Create { founder: FounderProvision::Declare { id_chosen: true, .. }, planned, .. } = request_ref {
            let owner = rtdb_cell_registers::records::RetryId::new(caller.principal(), receipt_key.key.as_bytes());
            self.refuse_ended_unborn(*planned, &owner, &rtdb_value::ordered_hex::hex_bytes(&fingerprint)).await?;
        }
        if matches!(request_ref, LifecycleRequest::Create { .. } | LifecycleRequest::Fork { .. }) {
            self.records.require_open_route_pool(&self.cell, pool_ref).await?;
        }
        Ok(())
    }

    async fn provision_publication(
        &self, request_ref: &LifecycleRequest, caller: &CallerScope, receipt_key: &ReceiptKey, now_millis: i64,
        fingerprint: [u8; 32], pool_ref: &Pool,
    ) -> Result<(bool, bool)> {
        let LifecycleRequest::Create { founder, planned, name, custody, statement, audience, ceilings, .. } = request_ref else {
            return Ok((false, false));
        };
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
                    custody: *custody,
                    birth_access: Some(TenantAccess::restricted(audience.clone(), ceilings.clone())),
                    provisioned: Some(provision.clone()),
                    ..rtdb_cell_registers::records::NamedRecord::new(name.as_str(), *statement)
                };
                self.reserve_missing_birth(pool_ref, *planned, &birth).await?;
                self.selected_provision(*planned, provision).await?
            }
            FounderProvision::Reserved(provision) if admission_step::founder_reserved(provision.owned_by(&owner), &provision.pool == pool_ref) => {
                provision.clone()
            }
            FounderProvision::Reserved(_) => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The founder reservation belongs to a different birth",
            )),
        };
        self.check_publication_birth(*planned, pool_ref, provision, owner).await
    }

    async fn reserve_missing_birth(&self, pool_ref: &Pool, planned: Db, birth: &rtdb_cell_registers::records::NamedRecord) -> Result<()> {
        if self.records.named(&self.cell, planned).await?.is_none() {
            self.reserve_birth(pool_ref, planned, birth).await?;
        }
        Ok(())
    }

    // An earlier key of this caller may have reserved the id for the same birth.
    async fn selected_provision(
        &self, planned: Db, provision: rtdb_cell_registers::records::Provisioned,
    ) -> Result<rtdb_cell_registers::records::Provisioned> {
        Ok(match self.records.named(&self.cell, planned).await?.and_then(|birth| birth.value.provisioned) {
            Some(reserved) if reserved.same_birth(&provision) => reserved,
            _ => provision,
        })
    }

    async fn check_publication_birth(
        &self, planned: Db, pool_ref: &Pool, provision: rtdb_cell_registers::records::Provisioned,
        owner: rtdb_cell_registers::records::RetryId,
    ) -> Result<(bool, bool)> {
        let continued = provision.owner != owner;
        let birth = self.records.named(&self.cell, planned).await?;
        if birth.as_ref().and_then(|birth| birth.value.provisioned.as_ref()) != Some(&provision) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The database id belongs to a different birth"));
        }
        let held = provision.held_until_micros.is_some();
        // The birth finished under an earlier key and the database has moved since. This pool has nothing to finish.
        if continued && let Some(route) = self.records.read_route(&self.cell, planned).await? && route.value.pool != *pool_ref {
            return Err(Anomaly::moved(route.value.pool.as_str(), route.value.generation.0));
        }
        Ok((held, continued))
    }

    /// Reconcile a refusal with any final decision recorded under the same retry key.
    async fn refused_restore(
        &self, pool: &Pool, db: Db, retry_digest: [u8; 32], refused: OrderRefused, budget: &DispatchBudget,
    ) -> OrderRefused {
        if refused.is_without_effect() { return refused; }
        let given_up = refused.has_detail(public::RESTORE_GIVEN_UP);
        if step::refusal_stands(refused.effect() == OutcomeEffect::NotApplied, given_up) { return refused; }
        match self.dispatcher.read(pool, LifecycleRead::ReplayRestore { db, retry_digest }, budget).await {
            // Another node's answer keeps the kind of its error and not the name.
            Err(error) if error.has_detail(public::RESTORE_GIVEN_UP) => OrderRefused::given_up(refused.into()),
            _ => refused,
        }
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
        F: FnOnce(bool, Option<SuspensionId>) -> Fut,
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

        let initial = Self::initial_receipt(&claim, receipt_key, fingerprint);
        let (created_fresh, existing) = match self.records.begin_receipt(pool, receipt_key, &initial).await? {
            Ok(_) => (true, None),
            Err(existing) => (false, Some(existing.value)),
        };

        let step = self.confirm_receipt(pool, receipt_key, now_millis, fingerprint, existing.as_ref()).await?;
        if let Some(outcome) = self.receipt_answer(pool, receipt_key, fingerprint, created_fresh, &claim, step).await? {
            return Ok(outcome);
        }
        let key = self.records.receipt_key(pool, receipt_key)?;
        if !created_fresh {
            self.mark_repeated_order(pool, receipt_key, fingerprint).await?;
        }
        // A concurrent retry may win completion, in which case return the recorded outcome.
        let selected = standing_plan(existing.map(|record| record.suspension_plan), initial.suspension_plan);
        let error = match work(created_fresh, selected).await {
            Ok(outcome) => return Ok(self.complete_receipt(pool, receipt_key, now_millis, fingerprint, outcome).await?),
            Err(error) => error,
        };
        self.refused_order(key, fingerprint, created_fresh, home, error).await
    }

    fn initial_receipt(claim: &ReceiptClaim, receipt_key: &ReceiptKey, fingerprint: [u8; 32]) -> ReceiptRecord {
        let mut initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned: claim.planned(),
            suspension_plan: None,
            drop_plan: None,
            loss_plan: None,
            brought_by: None,
            ordered_again: false,
            outcome: None,
            issued_at_millis: receipt_key.issued_at_millis,
        };
        match claim {
            ReceiptClaim::Suspend(identity) => initial.suspension_plan = Some(identity.clone()),
            ReceiptClaim::Drop(record) => initial.drop_plan = Some(record.clone()),
            ReceiptClaim::Loss(plan) => initial.loss_plan = Some(plan.clone()),
            ReceiptClaim::Placed(_, node) => initial.brought_by = Some(node.clone()),
            ReceiptClaim::Ordinary(_) | ReceiptClaim::Move(_) => {}
        }
        initial
    }

    async fn confirm_receipt(
        &self, pool: &Pool, receipt_key: &ReceiptKey, now_millis: i64, fingerprint: [u8; 32], existing: Option<&ReceiptRecord>,
    ) -> Result<ReceiptAdmissionStep<LifecycleOutcome>> {
        // Re-read the pool watermark after receipt creation/lookup so an admission that observed a
        // stale watermark cannot recreate a deleted receipt and dispatch after the watermark passed
        // the key.
        let confirmed_watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        let existing_view = existing.map(|record| ExistingReceipt {
            fingerprint_matches: record.request_fingerprint == fingerprint,
            outcome: record.outcome.clone(),
        });
        Ok(admit_receipt_step(
            receipt_key.issued_at_millis,
            now_millis,
            self.max_future_skew_millis,
            confirmed_watermark,
            existing_view.as_ref(),
        ))
    }

    async fn receipt_answer(
        &self, pool: &Pool, receipt_key: &ReceiptKey, fingerprint: [u8; 32], created_fresh: bool, claim: &ReceiptClaim,
        step: ReceiptAdmissionStep<LifecycleOutcome>,
    ) -> Result<Option<LifecycleOutcome>> {
        match step {
            ReceiptAdmissionStep::Expired => {
                self.remove_refused_receipt(pool, receipt_key, fingerprint, created_fresh, claim).await;
                Err(rtdb_cell_registers::errors::receipt_expired())
            }
            ReceiptAdmissionStep::FutureSkew => {
                self.remove_refused_receipt(pool, receipt_key, fingerprint, created_fresh, claim).await;
                Err(rtdb_cell_registers::errors::receipt_skew())
            }
            ReceiptAdmissionStep::Conflict => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request",
            )),
            ReceiptAdmissionStep::Replay(outcome) => Ok(Some(outcome)),
            ReceiptAdmissionStep::Dispatch => Ok(None),
        }
    }

    async fn remove_refused_receipt(
        &self, pool: &Pool, receipt_key: &ReceiptKey, fingerprint: [u8; 32], created_fresh: bool, claim: &ReceiptClaim,
    ) {
        if admission_step::remove_unfinished(created_fresh, matches!(claim, ReceiptClaim::Move(_))) {
            let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
        }
    }

    // A concurrent attempt must not report that nothing was done while this one acts.
    async fn mark_repeated_order(&self, pool: &Pool, receipt_key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<()> {
        match self.records.order_again(pool, receipt_key, fingerprint).await? {
            UpdateOutcome::Applied(_) | UpdateOutcome::Unchanged(_) => Ok(()),
            UpdateOutcome::Contended =>
                Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "The receipt of the order kept changing; retry")),
        }
    }

    async fn refused_order(
        &self, key: rtdb_register_schema::register::RegisterKey, fingerprint: [u8; 32], created_fresh: bool, home: ReceiptHome, error: Anomaly,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let repeated = match self.records.receipts().read(&key).await {
            Ok(Some(record)) if record.value.request_fingerprint == fingerprint => match record.value.outcome {
                // Another attempt under the key finished the order.
                Some(outcome) => return Ok(outcome),
                None => Some(record.value.ordered_again),
            },
            // A receipt that is gone, belongs to another request or could not be read does not say that nothing took effect.
            Ok(_) | Err(_) => None,
        };
        let (unfinished, alone) = admission_w50_step::refusal_witness(repeated);
        Err(self.order_refusal(error, created_fresh, unfinished, alone, home).await)
    }

    async fn order_refusal(&self, error: Anomaly, created_fresh: bool, unfinished: bool, alone: bool, home: ReceiptHome) -> OrderRefused {
        let on_its_way = error.code.is_one_of(&[
            rtdb_log::errors::MOVING, rtdb_log::errors::RESUMING, rtdb_log::errors::REFUSED_BUSY, rtdb_log::errors::LOG_BUSY,
        ]);
        let error = if step::prior_use_unknown(created_fresh, on_its_way, error.moved_to().is_some()) {
            error.with_prior_use_unknown()
        } else {
            error
        };
        // An act marks its error as soon as one of its writes can stand, so a kind that says "not applied" speaks of an act that
        // sent none ([`crate::lifecycle::own_write`]).
        let for_certain = error.effect() == OutcomeEffect::NotApplied;
        let only_here = self.keeps_every_receipt(home).await;
        if nothing_recorded(created_fresh, for_certain, unfinished, alone, only_here) {
            OrderRefused::unrecorded(error)
        } else {
            error.into()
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
