//! Every lifecycle verb [`LifecycleActs`] executes on the holding node (Pass C §3.2, §3.3).
//!
//! Each verb reads the committed head, steps `Standing` purely, plans one [`SealPlan`] and runs it
//! under the database's single [`Tenancy`](crate::residency::Tenancy) turn in the fixed order
//! cover report → seal → record writes → exact report → hygiene. A verb whose seal already stands
//! (a retry after a crash between the seal and its exact report) runs only the post-seal steps and
//! answers the outcome the head records, so the exact report lands before the request's receipt.

use std::time::Duration;

use rtdb_standing::errors::STANDING_STATE;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_store::register::{Db, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::error::{Anomaly, Result};

use rtdb_database::attached::TenantAccess;
use rtdb_database::serving::AttachmentAccess;
use rtdb_format::census::CensusRegister;

use super::{
    BirthPlan, Born, DropEvidence, LifecycleActs, LossOrder, NameWrite, PostSealRecord, PreparedFork, SealOp, SealOutcome, SealPlan,
    VerifiedDiscardBirth,
};
use crate::decide::{LossEvidence, Outcome};
use crate::due::{Disposition, DueSet, EndDisposition};
use rtdb_history::fork_filter::admit_fork_filter;
use crate::lifecycle::desk::{DropScope, GenesisDatabase, IdClaim, LifecycleAct};
use crate::name::DatabaseName;
use crate::records::{
    ControlFamily, DatabaseClass, DiscardedBirth, DropRecord, ForkDiscard, ForkDiscardFence, ForkDiscardTarget,
    ForkDisposition, ForkSource, LifecycleOutcome, MoveAuthority, MoveGuard, MovePhase, NamedRecord,
    RestoreReceipt, RouteClaim, ScopeRef, ServingScope, TerminalSealEvidenceRecord,
};
use crate::lifecycle::pool_heads::RetireOutcome;
use crate::lifecycle::seats::SeatKind;
use crate::residency::{Tenancy, TenancyState};
use rtdb_standing::{Service, Standing, StandingEvent, TerminalDecision, quarantined};

fn quarantined_during(verb: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Writer equivocated during {verb}; database quarantined"))
}

fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

fn terminal_unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, format!("{db}: no terminal seal is recorded; retry"))
}

fn terminal_outcome(db: Db, end_version: u64, decision: &TerminalDecision) -> Result<(u64, LifecycleOutcome)> {
    match decision {
        TerminalDecision::Sealed { successor, end_position, .. } => Ok((*end_position, LifecycleOutcome::TerminalSealed {
            database: db,
            successor: *successor,
            end_position: *end_position,
            end_version,
        })),
        TerminalDecision::Split { children, end_position, .. } => Ok((*end_position, LifecycleOutcome::TerminalSplit {
            database: db,
            children: children.iter().map(|(id, digest)| (Db(*id), *digest)).collect(),
            end_position: *end_position,
            end_version,
        })),
        TerminalDecision::Dropped { .. } | TerminalDecision::Lost { .. } => Err(ended(db)),
    }
}

fn require_terminal_standing(db: Db, standing: &Standing, decision: &TerminalDecision) -> Result<()> {
    standing.step(StandingEvent::End(decision.clone())).map_err(|refusal| refusal.into_anomaly())?;
    if matches!(standing, Standing::Live { service: Service::Suspending { .. } | Service::Suspended { .. }, .. }) {
        return Err(Anomaly::from_code(rtdb_writer::errors::SUSPENDED, format!("{db} is suspended; a terminal seal requires an unsuspended database")));
    }
    Ok(())
}

fn discard_fence_bytes(fence: &ForkDiscardFence) -> Result<Vec<u8>> {
    match fence {
        ForkDiscardFence::Unborn(bytes) => Ok(bytes.clone()),
        born @ ForkDiscardFence::Born { .. } => serde_json::to_vec(born)
            .map_err(|error| Anomaly::from_code(crate::errors::FORK_DISCARD_RECEIPT, error.to_string())),
    }
}

fn birth_conflict(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::CLAIMED_ID_BOUND, format!("{db} is already bound to another name"))
}

/// What a create births: its history window, class and census register.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Created {
    pub custody_edep: Option<u64>,
    pub window: Duration,
    pub class: DatabaseClass,
    pub census: CensusRegister,
    pub access: TenantAccess,
    pub claim: IdClaim,
}

fn loss_outcome(database: Db, successor: Db, end_position: u64, born: super::Born) -> LifecycleOutcome {
    let cut = born.loss_cut.as_ref().map(|record| crate::records::LossCut {
        version: record.surviving.position, time_micros: record.surviving.time_micros,
    });
    LifecycleOutcome::Lost { database, successor, end_position, birth_bytes: born.birth_bytes, cut, undone: None, cause: None }
}

impl LifecycleActs {
    /// Runs one admitted [`LifecycleAct`] dispatched by the control process's `LifecycleDesk`.
    pub async fn act(&self, act: LifecycleAct) -> Result<LifecycleOutcome> {
        match act {
            LifecycleAct::RetirePool { .. } => {
                Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Only the control lifecycle desk retires a pool"))
            }
            LifecycleAct::Create { name, db, window, class, census, access, claim, custody_edep } => {
                self.create(db, &name, Created { window, class, census, access, claim, custody_edep }).await
            }
            LifecycleAct::Fork { child, db, parent, cut_position, filter, window, custody_edep } => {
                self.fork(parent, db, &child, cut_position, filter, window, custody_edep).await
            }
            LifecycleAct::PrepareFork { parent, child, cut, evidence, filter, feed_key, window, expires_at, custody_edep } => {
                self.prepare_fork(child, PreparedFork { parent, cut, evidence, filter, feed_key, window, expires_at, custody_edep }).await
            }
            LifecycleAct::Attach { name, db } => self.attach(db, name.as_ref()).await,
            LifecycleAct::DiscardFork { child, order, target } => self.discard_fork(child, order, target).await,
            LifecycleAct::Drop { name, db, record, scope } => self.drop_database(db, &name, record, scope).await,
            LifecycleAct::Restore { db, target_position, keep_as, window, retry_digest, custody_edep, .. } => {
                self.restore(db, Version(target_position), keep_as, window, retry_digest, custody_edep).await
            }
            LifecycleAct::Suspend { db, identity, .. } => {
                let parked = self.heads.derive(db, Disposition::Parked).await?;
                self.suspend(db, identity, parked).await
            }
            LifecycleAct::Resume { db, suspended_epoch, expected_cut, order } => {
                let serving = self.heads.derive(db, Disposition::Serving).await?;
                self.resume(db, suspended_epoch, expected_cut, order, serving).await
            }
            LifecycleAct::MovePool { db, to_pool, authority } => self.move_out(db, to_pool, &authority).await,
            LifecycleAct::Adopt { name, db, from_pool, authority } => self.adopt(db, name.as_ref(), from_pool, &authority).await,
            LifecycleAct::MarkMoved { name, db, to_pool, authority } => self.mark_moved(db, name.as_ref(), to_pool, &authority).await,
            LifecycleAct::EditHistoryWindow { db, window, .. } => self.edit_history_window(db, window).await,
            LifecycleAct::EditCensusRegister { db, declaration, .. } => self.edit_census_register(db, declaration).await,
            LifecycleAct::Extension { .. } => Err(super::super::extension::unsupported()),
            LifecycleAct::ClearQuarantine { db, seal, .. } => self.clear_quarantine(db, &seal).await,
            LifecycleAct::SealTerminal { db, evidence, .. } => self.seal_terminal(db, evidence).await,
            LifecycleAct::DeclareLost { name, db, successor, window, evidence, custody_edep } => {
                self.declare_lost(db, &name, successor, window, evidence, custody_edep).await
            }
        }
    }

    /// The disposition `db` stands in on this node: `Serving` while a seat is held, else `Parked`.
    fn standing_disposition(&self, db: Db) -> Disposition {
        match self.residency.get(db).map(|tenancy| tenancy.state()) {
            Some(TenancyState::Held(_)) => Disposition::Serving,
            _ => Disposition::Parked,
        }
    }

    /// Births `db` under its turn, records its create-only birth binding and claims the pool name and route.
    /// It then reports the exact `Cold` birth and runs hygiene. There is no cover: nothing stood before a birth. A
    /// declared loss's successor takes the lost database's name only once the loss is sealed.
    async fn execute_birth(
        &self,
        db: Db,
        plan: BirthPlan,
        named: NamedRecord,
        claim: IdClaim,
    ) -> Result<Born> {
        let born = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.birth_under_turn(db, &tenancy, plan, named, claim).await
        };
        self.residency.prune_if_released(db);
        born
    }

    async fn birth_under_turn(
        &self,
        db: Db,
        tenancy: &Tenancy,
        plan: BirthPlan,
        named: NamedRecord,
        claim: IdClaim,
    ) -> Result<Born> {
        let takes_name = !matches!(plan, BirthPlan::LossSuccessor { .. });
        let name = named.name.as_deref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::NAME_TRANSITION, "A named birth requires a name")
        })?;
        if claim == IdClaim::Genesis {
            self.claim_genesis_birth(db, name, &named).await?;
        }
        // A first claim is born only where nothing ever used the id, unless the name already binds it: the
        // create was decided, and only its answer was lost.
        if claim == IdClaim::First
            && self.records.name(&self.pool, name).await?.and_then(|observed| observed.value.serving()) != Some(db)
        {
            self.heads.require_unclaimed(db).await?;
        }
        let born = self.heads.birth(db, plan).await?;
        if claim != IdClaim::Genesis
            && let CasOutcome::Conflict = self.records.create_named(&self.cell, db, &named).await?
        {
            let bound = self.records.binding(&self.cell, db).await?;
            if bound.as_ref().is_none_or(|bound| {
                bound.birth.name != named.name || bound.birth.class != named.class || bound.birth.fork_source != named.fork_source
                    || bound.birth.birth_access != named.birth_access
            }) {
                return Err(birth_conflict(db));
            }
        }
        if takes_name {
            self.records.bind_name(&self.cell, &self.pool, name, db, RouteClaim::Claim).await?;
        }
        let exact = self.heads.derive(db, Disposition::Parked).await?;
        self.due_reporter.report(db.0, crate::due::ReportPosition::sealed(born.version, Lsn(born.lsn)), &exact).await?;
        self.heads.run_hygiene(db).await?;
        Ok(born)
    }

    async fn claim_genesis_birth(&self, db: Db, name: &str, named: &NamedRecord) -> Result<()> {
        let name = DatabaseName::parse(name)?;
        let access = named.birth_access.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::CONFIGURATION, "A genesis birth requires creator access")
        })?;
        let declaration = GenesisDatabase::require_pending(&self.records, &self.cell, &self.pool, &name, db, access).await?;
        let claim = self.heads.require_unclaimed(db).await;
        if claim.is_ok() {
            let _ = self.records.create_named(&self.cell, db, named).await?;
        }
        // The birth binding precedes storage writes so a replica can distinguish an interrupted
        // genesis from a pre-existing, unrelated use of this id.
        match self.records.named(&self.cell, db).await?.map(|record| record.value) {
            Some(bound) if GenesisDatabase::matches_birth(&name, access, &bound) => Ok(()),
            Some(_) => Err(declaration.conflict()),
            None => {
                claim?;
                Err(Anomaly::from_code(crate::errors::ACT_OUTCOME, format!("Genesis birth binding for {db} is unavailable")))
            }
        }
    }

    /// Runs the post-seal steps of a seal that already stands (a retried plan): record writes,
    /// the exact report at the standing version, and hygiene.
    async fn finish_standing_seal(
        &self,
        db: Db,
        version: u64,
        lsn: u64,
        exact: &DueSet,
        records: Vec<PostSealRecord>,
    ) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        tenancy.swap_state(TenancyState::Released);
        self.residency.prune_if_released(db);
        self.write_post_seal_records(db, records).await?;
        self.due_reporter.report(db.0, crate::due::ReportPosition::sealed(version, Lsn(lsn)), exact).await?;
        self.heads.run_hygiene(db).await
    }

    /// Create: births `db` `Cold(Empty)` under its window and census register, and binds `name` to it with its class, fixed for the database's life.
    pub async fn create(&self, db: Db, name: &DatabaseName, created: Created) -> Result<LifecycleOutcome> {
        let Created { window, class, census, access, claim, custody_edep } = created;
        let founder = self.records.open_founder_birth(&self.cell, db, &self.pool).await?;
        let named = NamedRecord { class, birth_access: Some(access), ..NamedRecord::new(name.as_str()) };
        let born = self.execute_birth(db, BirthPlan::Created { founder, window, census, custody_edep }, named, claim).await?;
        Ok(LifecycleOutcome::Created {
            database: db,
            writer_epoch: born.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes: born.birth_bytes,
        })
    }

    /// Fork: births `child` `Cold{ForkRoot}` from `parent` at `cut_position`, filtered to admitted
    /// key ranges, and binds `name` with the fork source.
    pub async fn fork(
        &self,
        parent: Db,
        child: Db,
        name: &DatabaseName,
        cut_position: u64,
        filter: Option<ForkFilter>,
        window: Duration,
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        if let Some(filter) = &filter {
            admit_fork_filter(filter)?;
        }
        self.records.require_rebuildable(&self.cell, parent).await?;
        let named = NamedRecord {
            birth_access: Some(self.inherited_tenant_access(parent).await?),
            fork_source: Some(ForkSource {
                parent,
                cut: rtdb_value::coord::TerminalCut { position: cut_position, time_micros: None },
            }),
            ..NamedRecord::new(name.as_str())
        };
        let plan = BirthPlan::Forked { parent, cut_position, filter, window, custody_edep };
        let born = self.execute_birth(child, plan, named, IdClaim::Again).await?;
        Ok(LifecycleOutcome::Forked {
            child,
            parent,
            writer_epoch: born.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes: born.birth_bytes,
        })
    }

    async fn inherited_tenant_access(&self, source: Db) -> Result<TenantAccess> {
        let binding = self.records.binding(&self.cell, source).await?;
        Ok(match binding.map(|binding| binding.access) {
            Some(AttachmentAccess::Open) => TenantAccess::Open,
            Some(AttachmentAccess::Restricted { identities, .. }) => TenantAccess::restricted(identities),
            Some(AttachmentAccess::Closed) | None => TenantAccess::Hidden,
        })
    }

    /// Two-phase fork preparation (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut evidence and
    /// cut time, stages and adopts the child's root under its turn, then seats its writer to commit the
    /// signed birth proof. Attach publishes the route and any pool name.
    pub async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<LifecycleOutcome> {
        if fork.parent == child {
            return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
        }
        if let Some(filter) = &fork.filter {
            admit_fork_filter(filter)?;
            if fork.cut.time_micros.is_none() {
                return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
            }
        }
        self.records.require_rebuildable(&self.cell, fork.parent).await?;
        let prepared = {
            let tenancy = self.residency.tenancy(child);
            let _turn = tenancy.lock_turn().await;
            self.prepare_fork_under_turn(child, &tenancy, fork).await
        };
        self.residency.prune_if_released(child);
        prepared
    }

    async fn prepare_fork_under_turn(&self, child: Db, tenancy: &Tenancy, fork: PreparedFork) -> Result<LifecycleOutcome> {
        if self.records.fork_disposition(&self.pool, child).await?.is_some_and(|state| {
            matches!(state.value, ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. })
        }) {
            return Err(Anomaly::gone("Discard owns the reserved fork"));
        }
        let parent = fork.parent;
        let cut = fork.cut;
        let expected_feed_key = rtdb_log::feed_key::at_birth(&fork.feed_key, child.0);
        let born = self.heads.prepare_fork(child, fork).await?;
        let named = NamedRecord {
            feed_key: expected_feed_key.clone(),
            fork_source: Some(ForkSource { parent, cut }),
            fork_reservation_pool: Some(self.pool.clone()),
            ..NamedRecord::at_birth(None)
        };
        match self.records.create_named(&self.cell, child, &named).await? {
            CasOutcome::Applied(_) => {}
            CasOutcome::Conflict => {
                let bound = self.records.named(&self.cell, child).await?.map(|tagged| tagged.value);
                if bound.as_ref().is_none_or(|bound| {
                    bound.fork_source != named.fork_source || bound.feed_key != expected_feed_key
                        || bound.fork_reservation_pool != named.fork_reservation_pool
                }) {
                    return Err(birth_conflict(child));
                }
            }
        }
        let (writer_epoch, birth_bytes) = if born.birth_bytes.is_empty() {
            let _permit = self.residency.admit_wake(child)?;
            if !matches!(self.wake_locked(child, tenancy, true, SeatKind::Serving, None).await?, Outcome::Writing { .. }) {
                return Err(Anomaly::from_code(crate::errors::ACT_OUTCOME, "The prepared fork is waiting for its birth writer"));
            }
            let birth_bytes = self.heads.fork_birth(child).await?.ok_or_else(|| {
                Anomaly::from_code(crate::errors::ACT_OUTCOME, "The prepared fork has no signed birth record")
            })?;
            let head = self.heads.head_view(child).await?.ok_or_else(|| {
                Anomaly::from_code(crate::errors::ACT_OUTCOME, "The prepared fork has no committed head")
            })?;
            (head.writer_epoch, birth_bytes)
        } else {
            let exact = self.heads.derive(child, self.standing_disposition(child)).await?;
            self.due_reporter.report(child.0, crate::due::ReportPosition::sealed(born.version, Lsn(born.lsn)), &exact).await?;
            self.heads.run_hygiene(child).await?;
            (born.writer_epoch, born.birth_bytes)
        };
        Ok(LifecycleOutcome::Forked {
            child,
            parent,
            writer_epoch,
            pool: self.pool.clone(),
            birth_bytes,
        })
    }

    /// Publishes the prepared fork with a database route and, if supplied, a name binding.
    pub async fn attach(&self, db: Db, name: Option<&DatabaseName>) -> Result<LifecycleOutcome> {
        let attached = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.attach_under_turn(db, name).await
        };
        self.residency.prune_if_released(db);
        attached
    }

    async fn attach_under_turn(&self, db: Db, name: Option<&DatabaseName>) -> Result<LifecycleOutcome> {
        if let Some(reservation) = self.records.named(&self.cell, db).await?.and_then(|record| record.value.fork_reservation_pool) {
            if self.records.fork_disposition(&reservation, db).await?.is_some_and(|state| {
                matches!(state.value, ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. })
            }) {
                return Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
            }
        }
        let Some(before) = self.heads.head_for_attach(db).await? else {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, format!("{db} does not exist")));
        };
        if before.standing.is_ended() {
            return Err(ended(db));
        }
        if let Some(name) = name {
            self.records.bind_name(&self.cell, &self.pool, name.as_str(), db, RouteClaim::Claim).await?;
        } else {
            self.records.publish_unnamed_route(&self.cell, &self.pool, db).await?;
        }
        let after = self.heads.head_for_attach(db).await?;
        if after.as_ref().is_none_or(|head| head.standing.is_ended()) {
            if let Some(name) = name {
                self.records.drop_name(&self.pool, name.as_str(), db).await?;
            }
            return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("{db}: the fork ended before publication; retry")));
        }
        let birth_bytes = self.heads.fork_birth(db).await?.unwrap_or_default();
        self.heads.run_hygiene(db).await?;
        Ok(LifecycleOutcome::Created {
            database: db,
            writer_epoch: before.writer_epoch,
            pool: self.pool.clone(),
            birth_bytes,
        })
    }

    /// Discards a reserved fork that was never attached: verifies `(parent, cut, filter, feed_key)`
    /// against the child's reservation, rejects if `Attach` already owns it, retires an unborn child
    /// (or verifies the birth and ends a born child by drop) under its turn, and records the discard
    /// fence before answering.
    pub async fn discard_fork(
        &self,
        child: Db,
        order: ForkDiscard,
        target: ForkDiscardTarget,
    ) -> Result<LifecycleOutcome> {
        if target.parent == child {
            return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
        }
        if let Some(filter) = &target.filter {
            admit_fork_filter(filter)?;
            if target.cut.time_micros.is_none() {
                return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
            }
        }
        let discarded = {
            let tenancy = self.residency.tenancy(child);
            let _turn = tenancy.lock_turn().await;
            self.discard_under_turn(child, order, &target).await
        };
        self.residency.prune_if_released(child);
        discarded
    }

    async fn discard_under_turn(
        &self,
        child: Db,
        order: ForkDiscard,
        target: &ForkDiscardTarget,
    ) -> Result<LifecycleOutcome> {
        let conflict = || {
            Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, format!("{child}: the disposal names another fork reservation"))
        };
        let expected_feed_key = rtdb_log::feed_key::at_birth(&target.feed_key, child.0);
        let expected_source = ForkSource { parent: target.parent, cut: target.cut };
        let named = NamedRecord {
            feed_key: expected_feed_key.clone(),
            fork_source: Some(expected_source),
            fork_reservation_pool: Some(self.pool.clone()),
            ..NamedRecord::at_birth(None)
        };
        match self.records.create_named(&self.cell, child, &named).await? {
            CasOutcome::Applied(_) => {}
            CasOutcome::Conflict => {
                let recorded = self.records.named(&self.cell, child).await?.map(|tagged| tagged.value);
                if recorded.as_ref().is_none_or(|record| {
                    record.feed_key != expected_feed_key || record.fork_source != Some(expected_source)
                        || record.fork_reservation_pool != named.fork_reservation_pool
                }) {
                    return Err(conflict());
                }
            }
        }

        let observed = self.records.fork_disposition(&self.pool, child).await?;
        let (prior_tag, known_fence) = match observed.as_ref().map(|tagged| &tagged.value) {
            Some(ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. }) => {
                return Err(Anomaly::from_code(crate::errors::FORK_ATTACH_SELECTED, "Attach owns the reserved fork"));
            }
            Some(ForkDisposition::Discarded { order: recorded, fence }) if *recorded == order => {
                self.heads.run_hygiene(child).await?;
                return Ok(LifecycleOutcome::ForkDiscarded {
                    child,
                    pool: self.pool.clone(),
                    fence_bytes: discard_fence_bytes(fence)?,
                });
            }
            Some(ForkDisposition::Discarding { order: recorded, fence }) if *recorded == order => {
                (observed.as_ref().map(|t| t.tag.clone()), fence.clone())
            }
            Some(ForkDisposition::Discarded { .. } | ForkDisposition::Discarding { .. }) => {
                return Err(conflict());
            }
            None => {
                let claim = ForkDisposition::Discarding { order, fence: None };
                match self.records.put_fork_disposition(&self.pool, child, None, &claim).await? {
                    CasOutcome::Applied(tag) => (Some(tag), None),
                    CasOutcome::Conflict => {
                        return Err(Anomaly::from_code(crate::errors::FORK_DISPOSITION_MOVED, format!("{child}'s fork disposition moved under the discard; retry")));
                    }
                }
            }
        };

        let fence = match known_fence {
            Some(fence) => fence,
            None => match self.heads.retire_unborn(child, order, &expected_feed_key).await? {
                RetireOutcome::Unborn(bytes) => ForkDiscardFence::Unborn(bytes),
                RetireOutcome::Occupied => {
                    let prior_birth = self.heads.verify_discard_birth(child, target).await?;
                    let (version, lsn, current) = self.heads.read_standing(child).await?;
                    let dropped_set = self.heads.derive(child, Disposition::Ended(EndDisposition::Dropped)).await?;
                    let (end_version, end_position) = match current {
                        Standing::Ended(TerminalDecision::Dropped { end_position }) => {
                            let original = self.heads.selected_drop(child, version).await?;
                            if original != (DropEvidence::ForkDiscard { order, target: Box::new(target.clone()) }) {
                                return Err(conflict());
                            }
                            (version, end_position)
                        }
                        Standing::Ended(_) => return Err(conflict()),
                        Standing::Live { .. } => {
                            let decision = TerminalDecision::Dropped { end_position: lsn };
                            current.step(StandingEvent::End(decision.clone())).map_err(|r| r.into_anomaly())?;
                            let standing = self.heads.derive(child, self.standing_disposition(child)).await?;
                            let plan = SealPlan::for_drop(
                                &standing,
                                dropped_set,
                                SealOp::Drop {
                                    expected_version: version,
                                    evidence: DropEvidence::ForkDiscard { order, target: Box::new(target.clone()) },
                                },
                                version + 1,
                            );
                            let tenancy = self.residency.tenancy(child);
                            match self.execute_seal_plan_locked(child, &tenancy, plan, Vec::new()).await? {
                                SealOutcome::Sealed { version: v, lsn: pos, .. } => (v, pos),
                                SealOutcome::Equivocated(_) => return Err(quarantined_during("fork discard")),
                            }
                        }
                    };
                    let birth = match prior_birth {
                        VerifiedDiscardBirth::Sealed(bytes) => DiscardedBirth::Sealed(bytes),
                        VerifiedDiscardBirth::Unsealed { root_lsn } if Lsn(end_position) == root_lsn => {
                            DiscardedBirth::EndedBeforeSeal
                        }
                        VerifiedDiscardBirth::Unsealed { .. } => return Err(conflict()),
                    };
                    ForkDiscardFence::Born {
                        head_version: end_version,
                        position: end_position,
                        unreadable_by_micros: 0,
                        birth,
                    }
                }
            },
        };

        let finished = ForkDisposition::Discarded { order, fence: fence.clone() };
        match self.records.put_fork_disposition(&self.pool, child, prior_tag.as_ref(), &finished).await? {
            CasOutcome::Applied(_) => {}
            CasOutcome::Conflict => {
                let latest = self.records.fork_disposition(&self.pool, child).await?.map(|t| t.value);
                if latest != Some(finished) {
                    return Err(Anomaly::from_code(crate::errors::FORK_DISPOSITION_MOVED, format!("{child}'s fork disposition moved under the discard; retry")));
                }
            }
        }
        self.heads.run_hygiene(child).await?;
        Ok(LifecycleOutcome::ForkDiscarded {
            child,
            pool: self.pool.clone(),
            fence_bytes: discard_fence_bytes(&fence)?,
        })
    }

    /// Drop: seals `End{Dropped}`, bracketed by the standing ⊔ dropped cover and the dropped exact
    /// report, and records the drop evidence and `Dropped` name after the seal. A quarantined
    /// database is dropped only in [`DropScope::EvenQuarantined`].
    pub async fn drop_database(&self, db: Db, name: &DatabaseName, record: DropRecord, scope: DropScope) -> Result<LifecycleOutcome> {
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        let dropped = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        if let Standing::Ended(TerminalDecision::Dropped { end_position }) = current {
            let outcome = self.drop_outcome(db, name, version, end_position).await?;
            let evidence = self.heads.selected_drop(db, version).await?;
            self.finish_standing_seal(db, version, end_position, &dropped, super::drop_projections(db, evidence)).await?;
            return Ok(outcome);
        }
        if current.is_quarantined() && scope == DropScope::Ordinary {
            return Err(quarantined(db));
        }
        self.retain_completed_resume(db, &current).await?;
        current.step(StandingEvent::End(TerminalDecision::Dropped { end_position: lsn }))
            .map_err(|refusal| refusal.into_anomaly())?;
        let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
        let plan = SealPlan::for_drop(
            &standing,
            dropped.clone(),
            SealOp::Drop {
                expected_version: version,
                evidence: DropEvidence::Named { name: name.clone(), record, scope },
            },
            version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?,
        );
        match self.execute_seal_plan(db, plan, Vec::new()).await? {
            SealOutcome::Sealed { version, lsn, .. } => self.drop_outcome(db, name, version, lsn).await,
            SealOutcome::Equivocated(_) => Err(quarantined_during("drop")),
        }
    }

    async fn drop_outcome(&self, db: Db, name: &DatabaseName, version: u64, end_position: u64) -> Result<LifecycleOutcome> {
        let DropEvidence::Named { name: original, record, .. } = self.heads.selected_drop(db, version).await? else {
            return Err(ended(db));
        };
        if &original != name { return Err(ended(db)); }
        Ok(LifecycleOutcome::Dropped { database: db, end_position, record })
    }

    /// Verifies the terminal seal and stages its evidence at the exact head version its End compares.
    pub async fn seal_terminal(&self, db: Db, mut evidence: TerminalSealEvidenceRecord) -> Result<LifecycleOutcome> {
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        let evidence_digest = evidence.digest();
        if let Standing::Ended(decision) = &current {
            return self.finish_terminal_winner(db, version, decision, evidence_digest).await;
        }
        evidence.validate_split()?;
        let decision = if evidence.is_split() {
            TerminalDecision::Split {
                children: evidence.split_children.iter().map(|(child, digest)| (child.0, *digest)).collect(),
                end_position: lsn,
                evidence_digest,
            }
        } else {
            TerminalDecision::Sealed {
                successor: evidence.successor,
                capture_digest: evidence.capture_digest,
                end_position: lsn,
                evidence_digest,
            }
        };
        self.retain_completed_resume(db, &current).await?;
        require_terminal_standing(db, &current, &decision)?;
        if lsn != evidence.cut_position {
            return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db} is at {lsn}, not expected cut {}", evidence.cut_position)));
        }
        let predecessor = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.heads.prepare_terminal_seal(db, version, &evidence).await?
        };
        if predecessor != version {
            let (parked_version, _, parked_standing) = self.heads.read_standing(db).await?;
            if parked_version != predecessor {
                return self.settle_terminal_seal(db, evidence_digest).await;
            }
            require_terminal_standing(db, &parked_standing, &decision)?;
        }
        if evidence.retain_for > 0 && evidence.retain_until_micros.is_none() {
            let (_, upper) = self.heads.fork_time().await?;
            let duration = i64::try_from(Duration::from_secs(evidence.retain_for).as_micros()).map_err(|_| {
                Anomaly::from_code(crate::errors::TERMINAL_RETENTION, "Terminal retention hold overflows timestamp range")
            })?;
            let until = upper.checked_add(duration).ok_or_else(|| {
                Anomaly::from_code(crate::errors::TERMINAL_RETENTION, "Terminal retention hold overflows timestamp range")
            })?;
            evidence.retain_until_micros = Some(until);
        }
        let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;
        if let CasOutcome::Conflict = self.records.terminal_evidence().create(&key, &evidence).await? {
            let recorded = self.records.terminal_evidence().read(&key).await?.map(|tagged| tagged.value);
            match recorded {
                Some(recorded) if recorded.digest() == evidence_digest => {}
                Some(_) => return self.settle_terminal_evidence_conflict(db, predecessor, evidence_digest).await,
                None => return self.settle_terminal_seal(db, evidence_digest).await,
            }
        }
        let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        let plan = SealPlan::bracketed(
            &standing,
            after,
            SealOp::End { expected_version: predecessor, decision: decision.clone() },
            predecessor + 1,
        );
        match self.execute_seal_plan(db, plan, Vec::new()).await {
            Ok(SealOutcome::Sealed { version, .. }) => terminal_outcome(db, version, &decision).map(|(_, outcome)| outcome),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("terminal seal")),
            Err(error) if error.is_gone() || [rtdb_log::errors::HEAD_MOVED, rtdb_log::errors::LOG_UNKNOWN, STANDING_STATE].contains(&error.code) => {
                self.settle_terminal_seal(db, evidence_digest).await
            }
            Err(error) => Err(error),
        }
    }

    async fn settle_terminal_seal(&self, db: Db, evidence_digest: [u8; 32]) -> Result<LifecycleOutcome> {
        let (version, _, standing) = self.heads.read_standing(db).await?;
        match standing {
            Standing::Ended(decision) => self.finish_terminal_winner(db, version, &decision, evidence_digest).await,
            Standing::Live { .. } => Err(terminal_unsettled(db)),
        }
    }

    async fn settle_terminal_evidence_conflict(
        &self, db: Db, predecessor: u64, evidence_digest: [u8; 32],
    ) -> Result<LifecycleOutcome> {
        let (version, _, standing) = self.heads.read_standing(db).await?;
        match standing {
            Standing::Live { .. } if version == predecessor => Err(Anomaly::from_code(
                rtdb_log::errors::LOG_BUSY, format!("{db}: another terminal seal is prepared at head {predecessor}; retry"),
            ).with_context("predecessor", predecessor.into())),
            Standing::Live { .. } => Err(terminal_unsettled(db)),
            Standing::Ended(decision) => self.finish_terminal_winner(db, version, &decision, evidence_digest).await,
        }
    }

    async fn finish_terminal_winner(&self, db: Db, version: u64, decision: &TerminalDecision, requested_digest: [u8; 32]) -> Result<LifecycleOutcome> {
        if let TerminalDecision::Sealed { evidence_digest, .. } | TerminalDecision::Split { evidence_digest, .. } = decision
            && *evidence_digest != requested_digest
        {
            return Err(ended(db));
        }
        let (end_position, outcome) = terminal_outcome(db, version, decision)?;
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        self.finish_standing_seal(db, version, end_position, &after, Vec::new()).await?;
        Ok(outcome)
    }

    /// Declared loss: waits the non-zero quiet window, births the successor from the lost
    /// database's newest durable root, then seals `End{Lost{successor}}`; `name` passes from the
    /// lost database to the successor after the seal.
    pub async fn declare_lost(
        &self,
        db: Db,
        name: &DatabaseName,
        successor: (DatabaseName, Db),
        window: Duration,
        evidence: LossEvidence,
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        let (successor_name, successor) = successor;
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        let after = self.heads.derive(db, Disposition::Ended(EndDisposition::Moved)).await?;
        let records = |loss_cut| vec![PostSealRecord::Name(NameWrite::Succeed { name: name.clone(), lost: db, successor, loss_cut })];
        if let Standing::Ended(TerminalDecision::Lost { successor: sealed, end_position }) = &current {
            if *sealed != successor.0 {
                return Err(ended(db));
            }
            let original = self.heads.selected_loss(db, version).await?;
            if &original.name != name || original.successor_name != successor_name || original.successor != successor
                || original.window != window || original.custody_edep != custody_edep || original.evidence != evidence
            {
                return Err(ended(db));
            }
            self.finish_standing_seal(db, version, *end_position, &after, records(original.born.loss_cut.clone())).await?;
            return Ok(loss_outcome(db, successor, *end_position, original.born));
        }
        let decision = TerminalDecision::Lost { successor: successor.0, end_position: lsn };
        self.retain_completed_resume(db, &current).await?;
        current.step(StandingEvent::End(decision)).map_err(|refusal| refusal.into_anomaly())?;
        self.records.require_rebuildable(&self.cell, db).await?;
        self.heads.await_quiet(db).await?;
        let ordering = self.records.named(&self.cell, db).await?.ok_or_else(|| birth_conflict(db))?.value.ordering;
        let named = NamedRecord {
            succeeds: Some(db),
            ordering,
            birth_access: Some(self.inherited_tenant_access(db).await?),
            ..NamedRecord::new(successor_name.as_str())
        };
        let born = self.execute_birth(successor, BirthPlan::LossSuccessor { lost: db, window, custody_edep }, named, IdClaim::Again).await?;
        // A declared loss introduces no predecessor dues. Its previous report remains
        // in force until End, so planning the seal needs no read from the lost segment.
        let plan = SealPlan::unbracketed(
            SealOp::DeclareLost {
                expected_version: version, end_position: lsn,
                order: Box::new(LossOrder {
                    name: name.clone(), successor_name, successor, window, custody_edep, evidence, born: born.clone(),
                }),
            },
            after,
            version + 1,
        );
        match self.execute_seal_plan(db, plan, records(born.loss_cut.clone())).await {
            Ok(SealOutcome::Sealed { lsn, .. }) => Ok(loss_outcome(db, successor, lsn, born)),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("declared loss")),
            Err(error) if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::LossRefuted)) =>
            {
                let _ = self.end_unbound(successor).await;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Restore: when `keep_as` is named, first forks the current state to it; then restores `db`
    /// to `target_position`, bracketed by both reports (restore leaves `Cold` with no writer seated),
    /// and carries the recorded [`RestoreReceipt`] (with cut proof and marker seal) in the outcome.
    pub async fn restore(
        &self,
        db: Db,
        target_position: Version,
        keep_as: Option<(DatabaseName, Db)>,
        window: Duration,
        retry_digest: [u8; 32],
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        if keep_as.as_ref().is_some_and(|(_, child)| *child == db) {
            return Err(Anomaly::from_code(crate::errors::FORK, "A preserved pre-restore fork requires a distinct child database"));
        }
        let restored = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.restore_locked(&tenancy, db, target_position, keep_as, window, retry_digest, custody_edep).await
        };
        self.residency.prune_if_released(db);
        restored
    }

    async fn restore_locked(
        &self,
        tenancy: &Tenancy,
        db: Db,
        target_position: Version,
        keep_as: Option<(DatabaseName, Db)>,
        window: Duration,
        retry_digest: [u8; 32],
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        if let Some((recorded_kept, receipt)) = self.heads.recorded_restore(db, retry_digest).await? {
            let marker_position = receipt.restored.as_ref().map(crate::records::RestoredCut::marker_lsn)
                .transpose()?.or(receipt.marker_home_lsn).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::RESTORE_SCOPE, "The recorded Restore has no original marker position")
                })?.0;
            let writer_epoch = receipt.successor.r#ref.writer_epoch;
            return Ok(LifecycleOutcome::Restored {
                database: db,
                writer_epoch,
                kept: recorded_kept.or_else(|| keep_as.map(|(_, k)| k)),
                marker_position,
                receipt: Some(Box::new(receipt)),
            });
        }
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        if let Standing::Ended(_) = current {
            return Err(ended(db));
        }
        current.require_not_resuming()?;
        self.records.require_rebuildable(&self.cell, db).await?;
        if let Standing::Live { service: Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, .. } = &current {
            return Err(Anomaly::suspended(
                *identity.database_id.as_bytes(), identity.writer_epoch, Some((cut.head_position, cut.time_micros)),
            ).with_context("pool", self.pool.as_str().into()).with_context("cell", self.cell.as_str().into()));
        }
        let (frontier, writer_epoch) = self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(version)).await?;
        if target_position > frontier {
            return Err(Anomaly::from_code(crate::errors::RESTORE_TARGET, format!("{db} cannot restore to version {target_position}, past its head at {frontier}")));
        }
        let kept = match keep_as {
            Some((name, kept)) => {
                self.fork(db, kept, &name, frontier.0, None, window, None).await?;
                Some(kept)
            }
            None => None,
        };
        if target_position == frontier && custody_edep.is_none() {
            let epoch = writer_epoch.0;
            let scope = ServingScope {
                r#ref: ScopeRef { database_id: db, writer_epoch: epoch },
                pool: self.pool.clone(),
                cell: self.cell.clone(),
            };
            let receipt = RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None, marker_home_lsn: None, };
            return Ok(LifecycleOutcome::Restored {
                database: db,
                writer_epoch: epoch,
                kept,
                marker_position: lsn,
                receipt: Some(Box::new(receipt)),
            });
        }
        let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
        let after = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan {
            cover: Some(standing.join(&after)),
            seal: SealOp::Restore { expected_version: version, target_position, next_standing: current, retry_digest, kept, custody_edep },
            exact: after,
            successor_version: version + 1,
        };
        match self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { writer_epoch, lsn: marker_position, .. } => {
                let recorded = self.heads.recorded_restore(db, retry_digest).await?;
                let (kept, receipt, marker_position, writer_epoch) = match recorded {
                    Some((recorded_kept, receipt)) => {
                        let pos = receipt.restored.as_ref().map(crate::records::RestoredCut::marker_lsn)
                            .transpose()?.or(receipt.marker_home_lsn).map_or(marker_position, |at| at.0);
                        let epoch = receipt.successor.r#ref.writer_epoch;
                        (recorded_kept.or(kept), Some(Box::new(receipt)), pos, epoch)
                    }
                    None => (kept, None, marker_position, writer_epoch),
                };
                Ok(LifecycleOutcome::Restored { database: db, writer_epoch, kept, marker_position, receipt })
            }
            SealOutcome::Equivocated(_) => Err(quarantined_during("restore")),
        }
    }

    /// Parks the source at a complete checkpoint before the destination pulls its head.
    pub async fn move_out(&self, db: Db, to_pool: Pool, authority: &MoveAuthority) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        MoveGuard {
            records: &self.records, cell: &self.cell, database: db, from: &self.pool, to: &to_pool,
            authority, phase: MovePhase::Adopt,
        }.check().await?;
        match self.heads.apply_seal(db, SealOp::PrepareMove { to_pool: to_pool.clone(), authority: authority.clone() }).await? {
            SealOutcome::Sealed { lsn, .. } => Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: lsn }),
            SealOutcome::Equivocated(_) => Err(quarantined_during("pool move")),
        }
    }

    /// The destination stages its deadlines, pulls the parked head and binds its name before route publication.
    pub async fn adopt(
        &self, db: Db, name: Option<&DatabaseName>, from_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let source_version = self.heads.prepared_move_version(db, &from_pool, authority).await?;
        let guard = MoveGuard {
            records: &self.records, cell: &self.cell, database: db, from: &from_pool, to: &self.pool,
            authority, phase: MovePhase::Adopt,
        };
        guard.check().await?;
        let version = source_version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Corrupted))?;
        let after = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan::bracketed(
            &DueSet::empty(),
            after,
            SealOp::Adopt { expected_version: source_version, from_pool: from_pool.clone(), authority: authority.clone() },
            version,
        );
        let records = name.map(|name| PostSealRecord::Name(NameWrite::Adopt {
            name: name.clone(), db, from: from_pool, authority: authority.clone(),
        }))
            .into_iter().collect();
        match self.execute_seal_plan(db, plan, records).await? {
            SealOutcome::Sealed { lsn, .. } => {
                Ok(LifecycleOutcome::Moved { database: db, to_pool: self.pool.clone(), end_position: lsn })
            }
            SealOutcome::Equivocated(_) => Err(quarantined_during("pool adopt")),
        }
    }

    /// Pool move, source side, last step: once the route names `to_pool`, `name`'s
    /// `Bound{db} → Moved{db, to_pool}` here. Only the placement confirmed by the head is marked.
    pub async fn mark_moved(
        &self, db: Db, name: Option<&DatabaseName>, to_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let guard = MoveGuard {
            records: &self.records, cell: &self.cell, database: db, from: &self.pool, to: &to_pool,
            authority, phase: MovePhase::MarkSource,
        };
        guard.check().await?;
        if let Some(name) = name {
            self.records.mark_name_moved(name.as_str(), &guard).await?;
        }
        self.heads.retire_moved_dues(&guard).await?;
        Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
    }

    /// Idle park of a held database: the plan writes both cover and exact (its cover equals its
    /// exact set) after the serving region ended, and releases the tenancy once the seal lands.
    pub async fn park(&self, db: Db) -> Result<SealOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.park_locked(db, &tenancy).await
    }

    /// [`Self::park`] for a caller that already holds `tenancy`'s turn.
    pub(super) async fn park_locked(&self, db: Db, tenancy: &Tenancy) -> Result<SealOutcome> {
        let (version, _, current) = self.heads.read_standing(db).await?;
        if let Standing::Ended(_) = current {
            return Err(ended(db));
        }
        current.require_not_resuming()?;
        let parked = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan::for_park(parked, SealOp::Park { expected_version: version, standing: current }, version + 1);
        self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await
    }

    /// Accepts the history bounded by the held batch `seal` of a quarantined database and clears
    /// its quarantine (Pass C §3.4, T40). Under the turn: the quarantine evidence `Standing`
    /// references must record `seal` as its held batch; the keepers' recovery must reseal that
    /// batch through its last position, which `Standing` then records as verified; the held
    /// batch's exact successor is installed by a direct roll continuing it; only then does the
    /// plan clear the quarantine, and a wake seats the writer onward from the successor. A
    /// database no longer quarantined answers cleared, so a retry replays the clearance.
    pub async fn clear_quarantine(&self, db: Db, seal: &[u8]) -> Result<LifecycleOutcome> {
        let cleared = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.clear_quarantine_locked(db, &tenancy, seal).await
        };
        self.residency.prune_if_released(db);
        cleared
    }

    async fn clear_quarantine_locked(&self, db: Db, tenancy: &Tenancy, seal: &[u8]) -> Result<LifecycleOutcome> {
        let (version, _, current) = self.heads.read_standing(db).await?;
        let quarantine = match &current {
            Standing::Live { quarantine: Some(quarantine), .. } => *quarantine,
            Standing::Live { quarantine: None, .. } => return Ok(LifecycleOutcome::QuarantineCleared { database: db }),
            Standing::Ended(_) => return Err(ended(db)),
        };
        let key = ControlFamily::QuarantineEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
        let evidence = self.records.quarantine_evidence().read(&key).await?.map(|tagged| tagged.value).ok_or_else(|| {
            Anomaly::from_code(crate::errors::QUARANTINE_EVIDENCE, format!("{db} is quarantined but its quarantine evidence is missing"))
        })?;
        if evidence.digest() != quarantine.evidence_digest {
            return Err(Anomaly::from_code(crate::errors::QUARANTINE_EVIDENCE, format!("{db}'s quarantine evidence is not the one its standing references")));
        }
        if evidence.held.as_deref() != Some(seal) {
            return Err(quarantined(db));
        }
        let verified_through = self.heads.verify_quarantine_bound(db, &evidence, seal).await?;
        let verified = if quarantine.verified_through == Some(verified_through) {
            current
        } else {
            let verified = current
                .step(StandingEvent::VerifyQuarantine { verified_through })
                .map_err(|refusal| refusal.into_anomaly())?;
            let op = SealOp::CommitStanding { expected_version: version, next_standing: verified.clone() };
            if let SealOutcome::Equivocated(_) = self.heads.apply_seal(db, op).await? {
                return Err(quarantined_during("quarantine verification"));
            }
            verified
        };
        self.heads.install_quarantine_successor(db, &evidence, seal, verified_through).await?;
        let (version, _, _) = self.heads.read_standing(db).await?;
        let next_standing = verified.step(StandingEvent::ClearQuarantine).map_err(|refusal| refusal.into_anomaly())?;
        let exact = self.heads.derive(db, self.standing_disposition(db)).await?;
        let plan = SealPlan::unbracketed(SealOp::CommitStanding { expected_version: version, next_standing }, exact, version + 1);
        if let SealOutcome::Equivocated(_) = self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            return Err(quarantined_during("quarantine clearance"));
        }
        self.wake_locked(db, tenancy, false, SeatKind::Serving, None).await?;
        Ok(LifecycleOutcome::QuarantineCleared { database: db })
    }

    /// Ends an unbound database or an expired unattached fork reservation (Pass C §3.3).
    ///
    /// Never ends a database whose pool name binds it or a fork reservation whose disposition has
    /// selected `Attaching` / `Attached`. Returns `Ok(true)` when this call ended or fenced the
    /// database, and `Ok(false)` when nothing remained to end (already bound, attached, or ended).
    pub async fn end_unbound(&self, db: Db) -> Result<bool> {
        let ended = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.end_unbound_locked(db, &tenancy).await
        };
        self.residency.prune_if_released(db);
        ended
    }

    async fn end_unbound_locked(&self, db: Db, tenancy: &Tenancy) -> Result<bool> {
        if let Some(named) = self.records.named(&self.cell, db).await?.map(|observed| observed.value) {
            if let Some(name) = named.name.as_deref()
                && self.records.name(&self.pool, name).await?.and_then(|observed| observed.value.serving()) == Some(db)
            {
                return Ok(false);
            }
            if let Some(reservation) = named.fork_reservation_pool {
                if let Some(state) = self.records.fork_disposition(&reservation, db).await? {
                    match state.value {
                        ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => return Ok(false),
                        ForkDisposition::Discarded { .. } => return Ok(false),
                        ForkDisposition::Discarding { .. } => {}
                    }
                }
            }
        }
        let Some(view) = self.heads.head_view(db).await? else {
            return Ok(false);
        };
        if let Standing::Ended(decision) = view.standing {
            if matches!(decision, TerminalDecision::Dropped { .. }) {
                let evidence = self.heads.selected_drop(db, view.version).await?;
                if matches!(evidence, DropEvidence::Unbound { .. }) {
                    let dropped = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
                    self.write_post_seal_records(db, super::drop_projections(db, evidence)).await?;
                    self.due_reporter.report(db.0, crate::due::ReportPosition::sealed(view.version, Lsn(view.position)), &dropped).await?;
                    self.heads.run_hygiene(db).await?;
                }
            }
            return Ok(false);
        }
        view.standing.require_not_resuming()?;
        self.retain_completed_resume(db, &view.standing).await?;
        let (lo, _) = self.heads.fork_time().await?;
        let drop_record = DropRecord::stamp(lo, self.legal_erasure_bound, crate::records::DropOrigin::default());
        let standing_set = self.heads.derive(db, self.standing_disposition(db)).await?;
        let dropped_set = self.heads.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
        let plan = SealPlan::for_drop(
            &standing_set,
            dropped_set,
            SealOp::Drop { expected_version: view.version, evidence: DropEvidence::Unbound { record: drop_record } },
            view.version + 1,
        );
        match self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { .. } => Ok(true),
            SealOutcome::Equivocated(_) => Err(quarantined_during("unbound cleanup")),
        }
    }
}
