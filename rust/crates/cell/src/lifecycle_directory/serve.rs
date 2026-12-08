use std::{borrow::Cow, time::Duration};

use rtdb_store::PutOutcome;
use crate::records::{DatabaseClass, DropRecord, ForkDiscard, ForkDiscardFence, ForkDisposition, ForkSource, Resume, Suspension};
use rtdb_store::directory::registers::terminal::TerminalRecord;
use {
    rtdb_history::lineage::ForkFilter,
    rtdb_value::error::{Anomaly, AnomalyCategory, Kind, RouteRefusal, Result},
    rtdb_log::sealed_frame::SealedBirth,
    rtdb_source_state::Cursor,
    rtdb_format::census::CensusRegister,
};
use sha2::{Digest, Sha256};

use super::{
    BirthReservation, Caller, Cell, CellLifecycle, Db, DeadlineCommand, DeadlineEdit, DropOrigin,
    ForkPlacement, LifecycleRefusal, Pool, ReservedBirth, RetryId, RetryRecord, ScopeRef,
    SuspensionState, TerminalCut, TerminalDecision,
};
use crate::control::RETRY_KEY_REUSED;
use crate::decide::{CLAIMED_ID_TAKEN, PLANNED_ENDED, check_window};
use crate::head_evidence::NameGone;
use crate::lifecycle::Planned;
use crate::lifecycle_retries::{Attempt, Begun, ForkReceipt};
use crate::lifecycle::source_declaration::SourceDeclaration;
use crate::wire::{Act, Acted, RestoreReceipt, ServingScope, SuspensionAnswer, SuspensionRefusal, TerminalAnswer};

const ADMIN_PRINCIPAL: &str = "\0rtdb.admin.v1";

#[derive(Clone, Copy)]
pub enum Order {
    Decide,
    Replay,
}

pub enum Birth<'a> {
    Deployment(Option<Db>),
    Reserved { db: Db, feed_key: &'a [u8], grants: &'a [String], census: CensusRegister, class: DatabaseClass },
}

pub struct ParentCut {
    pub cut: TerminalCut,
    pub evidence: Vec<u8>,
}

struct ForkOrder<'a> {
    parent: Db,
    proof: ParentCut,
    filter: Option<ForkFilter>,
    feed_key: &'a [u8],
}

pub struct SourceBinding {
    pub declaration: SourceDeclaration,
    pub cursor: Option<Cursor>,
}

pub struct Scope {
    pub database: Result<Db>,
    pub writer_epoch: u64,
}

impl Scope {
    fn reference(&self) -> Result<ScopeRef> {
        let database_id = self.database.clone()?;
        if self.writer_epoch == 0 {
            return Err(Anomaly::incorrect("rtdb.multi/serving-scope", "A scoped request names its database and writer epoch"));
        }
        Ok(ScopeRef { database_id, writer_epoch: self.writer_epoch })
    }
}

pub enum Command<'a> {
    Create {
        name: &'a str, birth: Result<Birth<'a>>, source: Result<Option<SourceDeclaration>>, window_micros: Option<u64>,
    },
    DeleteDeployment { name: &'a str },
    Drop { scope: Scope, caller_label: &'a [u8] },
    Fork { child: Result<Db>, parent: Result<Db>, cut: Result<ParentCut>, filter: Result<Option<ForkFilter>>, order: ServingResult<Order>, feed_key: &'a [u8] },
    DiscardFork { child: Result<Db>, parent: Result<Db>, cut: Result<ParentCut>, filter: Result<Option<ForkFilter>>, feed_key: &'a [u8] },
    Attach { child: Result<Db>, name: &'a str, grants: &'a [String] },
    Restore { scope: Scope, cut: Result<TerminalCut>, keep_as: Option<&'a str>, request_bytes: Vec<u8> },
    BindSource { db: Result<Db>, source: Result<SourceBinding> },
    UnbindSource { db: Result<Db> },
    SealTerminal { db: Result<Db>, decision: Result<TerminalDecision>, order: ServingResult<Order> },
    Suspend { scope: Scope },
    ReadSuspension { scope: Scope },
    Resume { scope: Scope, expected_head: Result<TerminalCut> },
}

impl Command<'_> {
    fn subject(&self) -> Option<Db> {
        let db = match self {
            Self::Drop { scope, .. } | Self::Restore { scope, .. } | Self::Suspend { scope }
            | Self::ReadSuspension { scope } | Self::Resume { scope, .. } => &scope.database,
            Self::Fork { parent, .. } | Self::DiscardFork { parent, .. } => parent,
            Self::BindSource { db, .. } | Self::UnbindSource { db } | Self::SealTerminal { db, .. } => db,
            Self::Create { .. } | Self::Attach { .. } | Self::DeleteDeployment { .. } => return None,
        };
        db.as_ref().ok().copied().filter(|db| !db.0.is_nil())
    }

    /// The database whose state the command would re-create from an earlier cut: a fork's parent or a restore's subject.
    fn rebuilds(&self) -> Option<Db> {
        match self {
            Self::Fork { .. } | Self::Restore { .. } => self.subject(),
            _ => None,
        }
    }
}

pub struct Request<'a> {
    pub retry_key: &'a [u8],
    pub fingerprint: &'a str,
    pub command: Command<'a>,
}

pub enum Outcome {
    Created { scope: ServingScope, birth: Box<SealedBirth> },
    Dropped { db: Db, record: DropRecord },
    Forked { scope: ServingScope, birth: Box<SealedBirth> },
    ForkDiscarded { child: Db, pool: Pool, cell: Cell, feed_key: Vec<u8>, order: ForkDiscard, fence: ForkDiscardFence },
    Restored { db: Db, kept: Option<Db>, receipt: Box<RestoreReceipt> },
    SourceBound { db: Db, bound_at: u64 },
    SourceUnbound { db: Db },
    Terminal { db: Db, answer: TerminalAnswer },
    Suspended { pool: Pool, cell: Cell, suspension: Suspension },
    Running(ServingScope),
    Resumed { pool: Pool, cell: Cell, resume: Resume, successor_epoch: u64 },
}

pub type ServingResult<T> = std::result::Result<T, LifecycleRefusal>;

/// Cell-owned serializable form of [`Outcome`] persisted directly in retry receipts
/// (replacing hex-encoded wire replies and `ReceiptFormat`).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StoredOutcome {
    Created { scope: ServingScope, birth: Vec<u8> },
    Dropped { db: Db, record: DropRecord },
    Forked { scope: ServingScope, birth: Vec<u8> },
    ForkDiscarded { child: Db, pool: Pool, cell: Cell, feed_key: Vec<u8>, order: ForkDiscard, fence: ForkDiscardFence },
    Restored { db: Db, kept: Option<Db>, receipt: Box<RestoreReceipt> },
    SourceBound { db: Db, bound_at: u64 },
    SourceUnbound { db: Db },
    Terminal { db: Db, answer: TerminalAnswer },
    Suspended { pool: Pool, cell: Cell, suspension: Suspension },
    Running(ServingScope),
    Resumed { pool: Pool, cell: Cell, resume: Resume, successor_epoch: u64 },
}

/// Cell-owned settled lifecycle result persisted in a retry receipt.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RecordedOutcome {
    Ok(StoredOutcome),
    Err(LifecycleRefusal),
}

impl RecordedOutcome {
    pub fn from_result(result: &ServingResult<Outcome>) -> Result<Self> {
        Ok(match result {
            Ok(outcome) => Self::Ok(match outcome {
                Outcome::Created { scope, birth } => StoredOutcome::Created { scope: scope.clone(), birth: birth.encode()? },
                Outcome::Dropped { db, record } => StoredOutcome::Dropped { db: *db, record: record.clone() },
                Outcome::Forked { scope, birth } => StoredOutcome::Forked { scope: scope.clone(), birth: birth.encode()? },
                Outcome::ForkDiscarded { child, pool, cell, feed_key, order, fence } => StoredOutcome::ForkDiscarded {
                    child: *child, pool: pool.clone(), cell: cell.clone(),
                    feed_key: feed_key.clone(), order: *order, fence: fence.clone(),
                },
                Outcome::Restored { db, kept, receipt } => StoredOutcome::Restored {
                    db: *db, kept: *kept, receipt: receipt.clone(),
                },
                Outcome::SourceBound { db, bound_at } => StoredOutcome::SourceBound { db: *db, bound_at: *bound_at },
                Outcome::SourceUnbound { db } => StoredOutcome::SourceUnbound { db: *db },
                Outcome::Terminal { db, answer } => StoredOutcome::Terminal { db: *db, answer: answer.clone() },
                Outcome::Suspended { pool, cell, suspension } => StoredOutcome::Suspended {
                    pool: pool.clone(), cell: cell.clone(), suspension: suspension.clone(),
                },
                Outcome::Running(scope) => StoredOutcome::Running(scope.clone()),
                Outcome::Resumed { pool, cell, resume, successor_epoch } => StoredOutcome::Resumed {
                    pool: pool.clone(), cell: cell.clone(), resume: resume.clone(), successor_epoch: *successor_epoch,
                },
            }),
            Err(refusal) => Self::Err(refusal.clone()),
        })
    }

    pub fn into_result(self) -> Result<ServingResult<Outcome>> {
        Ok(match self {
            Self::Ok(stored) => Ok(match stored {
                StoredOutcome::Created { scope, birth } => Outcome::Created { scope, birth: Box::new(SealedBirth::decode(&birth)?) },
                StoredOutcome::Dropped { db, record } => Outcome::Dropped { db, record },
                StoredOutcome::Forked { scope, birth } => Outcome::Forked { scope, birth: Box::new(SealedBirth::decode(&birth)?) },
                StoredOutcome::ForkDiscarded { child, pool, cell, feed_key, order, fence } => Outcome::ForkDiscarded {
                    child, pool, cell, feed_key, order, fence,
                },
                StoredOutcome::Restored { db, kept, receipt } => Outcome::Restored { db, kept, receipt },
                StoredOutcome::SourceBound { db, bound_at } => Outcome::SourceBound { db, bound_at },
                StoredOutcome::SourceUnbound { db } => Outcome::SourceUnbound { db },
                StoredOutcome::Terminal { db, answer } => Outcome::Terminal { db, answer },
                StoredOutcome::Suspended { pool, cell, suspension } => Outcome::Suspended { pool, cell, suspension },
                StoredOutcome::Running(scope) => Outcome::Running(scope),
                StoredOutcome::Resumed { pool, cell, resume, successor_epoch } => Outcome::Resumed {
                    pool, cell, resume, successor_epoch,
                },
            }),
            Self::Err(refusal) => Err(refusal),
        })
    }

    /// True iff this recorded receipt admits attaching `child`.
    pub fn admits_fork(&self, child: Db) -> bool {
        matches!(self, Self::Ok(StoredOutcome::Forked { scope, .. }) if scope.r#ref.database_id == child)
    }
}

#[derive(Clone, Copy)]
enum Plan {
    Unneeded,
    Allocate,
    Fixed(Db),
}

impl Plan {
    fn database(self) -> Option<Db> {
        match self {
            Self::Unneeded => None,
            Self::Allocate => Some(Db(uuid::Uuid::new_v4())),
            Self::Fixed(db) => Some(db),
        }
    }
}

enum DropSubject {
    Scoped(Scope),
    Deployment(Db),
}

enum Mutation<'a> {
    Create { name: &'a str, birth: Birth<'a>, source: Result<Option<SourceDeclaration>>, window_micros: Option<u64> },
    Drop { subject: DropSubject, caller_label: &'a [u8] },
    Fork(ForkOrder<'a>),
    Restore { scope: Scope, cut: Result<TerminalCut>, keep_as: Option<&'a str>, request_bytes: Vec<u8> },
    BindSource { db: Result<Db>, source: Result<SourceBinding> },
    UnbindSource { db: Result<Db> },
    Resume { scope: Scope, retry_key: &'a [u8], expected_head: Result<TerminalCut> },
}

impl CellLifecycle {
    pub async fn serve(
        &self, caller: &Caller, principal: &str, request: Request<'_>,
    ) -> ServingResult<Outcome> {
        if let Some(db) = request.command.subject() {
            self.require_access(db, principal).await??;
        }
        if let Some(db) = request.command.rebuilds() {
            self.registers.control_records().require_rebuildable(&self.cell, db).await?;
        }
        let Request { retry_key, fingerprint, command } = request;
        let id = RetryId::new(&caller.principal(principal), retry_key);
        let fingerprint = Cow::Borrowed(fingerprint);
        let (id, fingerprint, plan, mutation) = match command {
            Command::Create { name, birth, source, window_micros } => {
                let birth = birth?;
                let (id, plan) = match &birth {
                    Birth::Deployment(Some(db)) => (admin_retry(b"create/id", db.0.as_bytes()), Plan::Fixed(*db)),
                    Birth::Deployment(None) => (admin_retry(b"create/name", name.as_bytes()), Plan::Allocate),
                    Birth::Reserved { db, .. } => (id, Plan::Fixed(*db)),
                };
                (id, fingerprint, plan, Mutation::Create { name, birth, source, window_micros })
            }
            Command::DeleteDeployment { name } => {
                let db = self.deployment_database(caller, name).await??;
                (admin_retry(b"delete/id", db.0.as_bytes()), Cow::Owned(request_fingerprint("DeleteDeployment", db.0.as_bytes())),
                    Plan::Unneeded, Mutation::Drop { subject: DropSubject::Deployment(db), caller_label: &[] })
            }
            Command::Drop { scope, caller_label } => {
                (id, fingerprint, Plan::Unneeded, Mutation::Drop { subject: DropSubject::Scoped(scope), caller_label })
            }
            Command::Fork { child, parent, cut, filter, order, feed_key } => {
                let child = child?;
                let filter = filter?;
                if let Some(filter) = &filter { crate::lifecycle::admit_fork_filter(filter)?; }
                let fork = ForkOrder { parent: parent?, proof: cut?, filter, feed_key };
                if fork.parent == child { return Err(LifecycleRefusal::Forbidden); }
                if matches!(order?, Order::Replay) {
                    return self.replay_fork(caller, &id, &fingerprint, child, &fork).await;
                }
                (id, fingerprint, Plan::Fixed(child), Mutation::Fork(fork))
            }
            Command::DiscardFork { child, parent, cut, filter, feed_key } => {
                let child = child?;
                let filter = filter?;
                if let Some(filter) = &filter { crate::lifecycle::admit_fork_filter(filter)?; }
                let fork = ForkOrder { parent: parent?, proof: cut?, filter, feed_key };
                if fork.parent == child { return Err(LifecycleRefusal::Forbidden); }
                return self.discard_fork(caller, &id, &fingerprint, child, &fork).await;
            }
            Command::Attach { child, name, grants } => {
                return self.attach_fork(caller, &id, child?, name, grants).await;
            }
            Command::Restore { scope, cut, keep_as, request_bytes } => {
                let plan = if keep_as.is_some() { Plan::Allocate } else { Plan::Unneeded };
                (id, fingerprint, plan, Mutation::Restore { scope, cut, keep_as, request_bytes })
            }
            Command::BindSource { db, source } => (id, fingerprint, Plan::Unneeded, Mutation::BindSource { db, source }),
            Command::UnbindSource { db } => (id, fingerprint, Plan::Unneeded, Mutation::UnbindSource { db }),
            Command::SealTerminal { db, decision, order } => {
                let order = order?;
                let decision = decision?;
                return self.terminal(caller, db?, decision, order).await;
            }
            Command::Suspend { scope } => {
                self.retries.begin(&id, &fingerprint, None, None).await?;
                return self.suspension(caller, scope.reference()?, SuspensionCommand::Suspend(retry_key)).await;
            }
            Command::ReadSuspension { scope } => {
                return self.suspension_status(caller, scope.reference()?).await;
            }
            Command::Resume { scope, expected_head } => (id, fingerprint, Plan::Unneeded, Mutation::Resume { scope, retry_key, expected_head }),
        };
        self.decide(caller, &id, &fingerprint, plan, &mutation).await
    }

    async fn decide(
        &self, caller: &Caller, id: &RetryId, fingerprint: &str, plan: Plan, mutation: &Mutation<'_>,
    ) -> ServingResult<Outcome> {
        let is_fork = matches!(mutation, Mutation::Fork(_));
        let fork_pool = if let Mutation::Fork(fork) = mutation {
            match self.retries.fork_retry(id).await? {
                ForkReceipt::Recorded(recorded) => recorded.value.fork.map(|fork| fork.pool),
                ForkReceipt::Expired => return Err(LifecycleRefusal::ForkNeverAdmitted),
                ForkReceipt::Missing => Some(self.fork_parent_pool(caller, fork.parent).await?),
            }
        } else {
            None
        };
        let (mut record, attempt) = match self.retries.begin(id, fingerprint, plan.database(), fork_pool).await? {
            Begun::Recorded(outcome) => return outcome.into_result()?,
            Begun::Expired => return Err(LifecycleRefusal::ForkNeverAdmitted),
            Begun::Drive { record, attempt } => (record, attempt),
        };
        let planned = record.value.planned.map(|db| match (plan, attempt) {
            (Plan::Fixed(_), Attempt::First) => Planned::Claimed(db),
            _ => Planned::Recorded(db),
        });
        let mut outcome = self.drive(caller, id, mutation, planned, &record.value, attempt).await;
        if matches!(&outcome, Err(LifecycleRefusal::Anomaly(error)) if error.code == PLANNED_ENDED) {
            if matches!(plan, Plan::Fixed(_)) {
                outcome = Err(LifecycleRefusal::Gone(NameGone::Dropped));
            } else {
                match self.retries.replan(id, &record).await {
                    Ok(replanned) => {
                        record = replanned;
                        outcome = self.drive(caller, id, mutation, record.value.planned.map(Planned::Recorded),
                            &record.value, Attempt::First).await;
                    }
                    Err(error) => outcome = Err(error.into()),
                }
            }
        }
        if match &outcome { Ok(_) => true, Err(reason) => reason.settled() } {
            let recorded = RecordedOutcome::from_result(&outcome)?;
            let saved = self.retries.record_outcome(id, &record, recorded).await;
            if matches!(&outcome, Ok(Outcome::Dropped { .. })) || is_fork {
                match saved {
                    Ok(PutOutcome::Applied(_)) => {}
                    Ok(PutOutcome::Conflict) => return self.replay(id, fingerprint, is_fork).await,
                    Err(error) => return Err(error.into()),
                }
            } else if let Err(error) = saved {
                tracing::debug!(target: "rtdb_multi::lifecycle", code = %error.code, "An outcome was not recorded; a retry drives the request again");
            }
        }
        outcome
    }

    async fn replay(&self, id: &RetryId, fingerprint: &str, is_fork: bool) -> ServingResult<Outcome> {
        let record = if is_fork {
            match self.retries.fork_retry(id).await.map_err(|_| LifecycleRefusal::Unavailable)? {
                ForkReceipt::Recorded(record) => record.value,
                ForkReceipt::Expired => return Err(LifecycleRefusal::ForkNeverAdmitted),
                ForkReceipt::Missing => return Err(LifecycleRefusal::NoDecision),
            }
        } else {
            self.retries.recorded(id).await.map_err(|_| LifecycleRefusal::Unavailable)?
                .ok_or(LifecycleRefusal::NoDecision)?.value
        };
        if record.request != fingerprint { return Err(LifecycleRefusal::KeyConflict); }
        record.outcome.ok_or(LifecycleRefusal::Unavailable)?.into_result()?
    }

    async fn drive(
        &self, caller: &Caller, id: &RetryId, mutation: &Mutation<'_>, planned: Option<Planned>,
        record: &RetryRecord, attempt: Attempt,
    ) -> ServingResult<Outcome> {
        match mutation {
            Mutation::Create { name, birth, source, window_micros } => {
                self.create(caller, id, name, birth, source.clone()?, *window_micros, planned, &record.request).await
            }
            Mutation::Drop { subject, caller_label } => self.drop_database(caller, subject, caller_label, id, attempt).await,
            Mutation::Fork(fork) => {
                self.prepare_fork(id, fork, planned, record).await
            }
            Mutation::Restore { scope, cut, keep_as, request_bytes } => {
                self.restore(caller, id, scope.reference()?, cut.clone()?, *keep_as, request_bytes, planned).await
            }
            Mutation::BindSource { db, source } => {
                let SourceBinding { declaration, cursor } = source.as_ref().map_err(Clone::clone)?;
                let target = self.resolve(caller, db.clone()?).await??;
                let act = Act::BindSource {
                    name: target.name.clone(), retry_key: writer_key(id), source: declaration.clone(), cursor: cursor.clone(),
                };
                let acted = self.act(&target.pool, Some(target.db), &act).await?;
                self.answer(&target.pool, &target.name, Some(&target), &acted).await??;
                let bound_at = acted.bound_at.ok_or(LifecycleRefusal::Unavailable)?;
                Ok(Outcome::SourceBound { db: target.db, bound_at })
            }
            Mutation::UnbindSource { db } => {
                let target = self.resolve(caller, db.clone()?).await??;
                let act = Act::UnbindSource { name: target.name.clone(), retry_key: writer_key(id) };
                let acted = self.act(&target.pool, Some(target.db), &act).await?;
                self.answer(&target.pool, &target.name, Some(&target), &acted).await??;
                Ok(Outcome::SourceUnbound { db: target.db })
            }
            Mutation::Resume { scope, retry_key, expected_head } => {
                self.suspension(caller, scope.reference()?, SuspensionCommand::Resume(retry_key, expected_head.clone()?)).await
            }
        }
    }

    async fn create(
        &self, caller: &Caller, id: &RetryId, name: &str, birth: &Birth<'_>, source: Option<SourceDeclaration>,
        window_micros: Option<u64>, planned: Option<Planned>, fingerprint: &str,
    ) -> ServingResult<Outcome> {
        let pool = self.placement(caller);
        crate::DatabaseName::parse(name)?;
        let window_secs = window_secs(window_micros)?;
        if let Some(secs) = window_secs { check_window(self.options.history_policy, Duration::from_secs(secs))?; }
        let planned = planned.ok_or_else(unplanned)?;
        let db = planned.db();
        let claimed = matches!(planned, Planned::Claimed(_));
        let (expected_feed_key, act) = match birth {
            Birth::Deployment(_) => {
                if claimed && self.is_provisioned(db).await? { return Err(LifecycleRefusal::Forbidden); }
                (rtdb_log::feed_key::at_birth(&[], db.0), Act::Create { name: name.to_owned(), window_secs, db: Some(db), source, claimed })
            }
            Birth::Reserved { feed_key, grants, census, class, .. } => {
                let birth = BirthReservation { database: db, feed_key, owner: id, request: fingerprint, pool: pool.clone() };
                let class = *class;
                self.reserve_birth(birth, ReservedBirth::Named { name, grants, class }).await?;
                (rtdb_log::feed_key::at_birth(feed_key, db.0), Act::CreateReserved {
                    name: name.to_owned(), db, census: census.clone(), window_secs, source, claimed: false,
                })
            }
        };
        let acted = self.act(&pool, None, &act).await?;
        if self.answer(&pool, name, None, &acted).await?? != Some(db) { return Err(LifecycleRefusal::Unavailable); }
        self.name_database(&pool, db, name).await?;
        let scope = acted.require_scope(db)?.clone();
        let birth = self.created_birth(&pool, db, &expected_feed_key, &scope, &acted)?;
        Ok(Outcome::Created { scope, birth: Box::new(birth) })
    }

    fn created_birth(
        &self, pool: &Pool, db: Db, feed_key: &[u8], scope: &ServingScope, acted: &Acted,
    ) -> ServingResult<SealedBirth> {
        let sealed = acted.sealed.as_ref().ok_or(LifecycleRefusal::Unavailable)?;
        let birth = SealedBirth::decode(sealed)?;
        let (database, writer_epoch) = birth.created().ok_or_else(rtdb_log::seal_pack::malformed)?;
        let genesis = &birth.witness.genesis;
        if database.0 != db.0.into_bytes() || writer_epoch.0 == 0 || writer_epoch.0 > scope.r#ref.writer_epoch
            || scope.pool != *pool || scope.cell != self.cell
            || genesis.db.cell.as_str() != self.cell.as_str()
            || genesis.db.pool.as_str() != pool.as_str()
            || genesis.feed_key.as_bytes() != feed_key
        {
            return Err(rtdb_log::seal_pack::malformed().into());
        }
        Ok(birth)
    }

    fn attached_birth(&self, child: Db, acted: &Acted) -> ServingResult<SealedBirth> {
        let sealed = acted.sealed.as_ref().ok_or(LifecycleRefusal::Unavailable)?;
        let birth = SealedBirth::decode(sealed)?;
        let header = birth.forked().ok_or_else(rtdb_log::seal_pack::malformed)?;
        if header.child().0 != child.0.into_bytes() || header.branch().is_none() || birth.witness.genesis.db.cell.as_str() != self.cell.as_str() {
            return Err(rtdb_log::seal_pack::malformed().into());
        }
        Ok(birth)
    }

    async fn drop_database(
        &self, caller: &Caller, subject: &DropSubject, caller_label: &[u8], id: &RetryId, attempt: Attempt,
    ) -> ServingResult<Outcome> {
        let (db, scope_epoch) = match subject {
            DropSubject::Scoped(scope) => {
                let scope = scope.reference()?;
                (scope.database_id, Some(scope.writer_epoch))
            }
            DropSubject::Deployment(db) => (*db, None),
        };
        if caller_label.len() > crate::records::MAX_DROP_CALLER_LABEL_BYTES {
            return Err(Anomaly::incorrect("rtdb.multi/drop-caller-label", "A drop caller label may contain at most 256 bytes").into());
        }
        let origin = DropOrigin { caller_label: caller_label.to_vec(), retry: Some(id.clone()), scope_epoch };
        let resolved = match self.resolve(caller, db).await? {
            Ok(resolved) => resolved,
            Err(reason @ LifecycleRefusal::Gone(NameGone::Dropped | NameGone::Rebound(_))) => {
                if matches!(attempt, Attempt::Retry)
                    && let Some(pool) = self.routed_pool(db).await?.filter(|pool| caller.admits(pool))
                    && let Some(record) = self.dropped(&pool, db, &origin).await?
                {
                    return Ok(Outcome::Dropped { db, record });
                }
                return Err(reason);
            }
            Err(reason) => return Err(reason),
        };
        let act = Act::DropBound { name: resolved.name.clone(), db, origin: origin.clone() };
        let acted = self.act(&resolved.pool, Some(db), &act).await?;
        self.answer(&resolved.pool, &resolved.name, Some(&resolved), &acted).await??;
        let record = self.dropped(&resolved.pool, db, &origin).await?.ok_or(LifecycleRefusal::Gone(NameGone::Dropped))?;
        Ok(Outcome::Dropped { db, record })
    }

    async fn replay_fork(
        &self, caller: &Caller, id: &RetryId, fingerprint: &str, child: Db, fork: &ForkOrder<'_>,
    ) -> ServingResult<Outcome> {
        let record = match self.retries.fork_retry(id).await? {
            ForkReceipt::Missing => return Err(LifecycleRefusal::NoDecision),
            ForkReceipt::Expired => return Err(LifecycleRefusal::ForkNeverAdmitted),
            ForkReceipt::Recorded(record) => record,
        };
        if record.value.request != fingerprint || record.value.planned != Some(child) {
            return Err(LifecycleRefusal::KeyConflict);
        }
        let pool = &record.value.fork.as_ref().ok_or_else(unplanned)?.pool;
        if !caller.admits(pool) { return Err(LifecycleRefusal::Forbidden); }
        if let Some(outcome) = record.value.outcome { return outcome.into_result()?; }

        let named = self.registers.control_records().named(&self.cell, child).await?
            .ok_or(LifecycleRefusal::Unavailable)?;
        let belongs = named.value.provisioned.as_ref().is_some_and(|reservation| {
            reservation.is_fork && reservation.owner.same_fork_reservation(id) && reservation.request == fingerprint && reservation.pool == *pool
        });
        if !belongs || named.value.feed_key != rtdb_log::feed_key::at_birth(fork.feed_key, child.0) {
            return Err(LifecycleRefusal::KeyConflict);
        }
        let acted = self.act(pool, Some(child), &Act::ReadForkBirth { child }).await?;
        let outcome = self.fork_outcome(pool, child, fork, &acted)?;
        let result = Ok(outcome);
        let recorded = RecordedOutcome::from_result(&result)?;
        match self.retries.record_outcome(id, &record, recorded).await? {
            PutOutcome::Applied(_) => result,
            PutOutcome::Conflict => self.replay(id, fingerprint, true).await,
        }
    }

    async fn fork_parent_pool(&self, caller: &Caller, parent: Db) -> ServingResult<Pool> {
        let gone = match self.resolve(caller, parent).await? {
            Ok(parent) => return Ok(parent.pool),
            Err(refusal @ (LifecycleRefusal::Gone(_) | LifecycleRefusal::Forbidden)) => refusal,
            Err(refusal) => return Err(refusal),
        };
        let shared = self.registers.shared();
        let Some(kept) = shared.terminals().terminal(&self.cell, parent).await?.filter(|kept|
            kept.value.retain_until.is_some() && matches!(kept.value.record, TerminalRecord::Dropped(_)))
        else { return Err(gone); };
        let pool = kept.value.pool;
        if !caller.admits(&pool) { return Err(LifecycleRefusal::Forbidden); }
        Ok(pool)
    }

    async fn prepare_fork(
        &self, id: &RetryId, fork: &ForkOrder<'_>, planned: Option<Planned>, record: &RetryRecord,
    ) -> ServingResult<Outcome> {
        let ForkOrder { parent, proof, filter, feed_key } = fork;
        let child = planned.ok_or_else(unplanned)?.db();
        let retry = record.fork.as_ref().ok_or_else(unplanned)?;
        let pool = &retry.pool;
        let birth = BirthReservation { database: child, feed_key, owner: id, request: &record.request, pool: pool.clone() };
        self.reserve_birth(birth, ReservedBirth::Fork(ForkSource { parent: *parent, cut: proof.cut })).await?;
        if self.registers.control_records().fork_disposition(pool, child).await?.is_some_and(|state| {
            matches!(state.value, ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. })
        }) {
            return Err(LifecycleRefusal::DiscardSelected);
        }
        let ParentCut { cut, evidence } = proof;
        let expires_at = record.expires_at;
        let act = match filter {
            None => Act::PrepareFork { parent: *parent, child, cut: *cut, evidence: evidence.clone(), expires_at },
            Some(filter) => Act::PrepareFilteredFork { parent: *parent, child, cut: *cut, evidence: evidence.clone(), expires_at, filter: filter.clone() },
        };
        let acted = self.act(pool, Some(*parent), &act).await.map_err(|error| LifecycleRefusal::at_cut(*parent, *cut, error))?;
        if let Some(mark) = acted.undone {
            return Err(LifecycleRefusal::Undone { db: *parent, mark });
        }
        if self.answer(pool, "", None, &acted).await?? != Some(child) { return Err(LifecycleRefusal::Unavailable); }
        self.fork_outcome(pool, child, fork, &acted)
    }

    fn fork_outcome(&self, pool: &Pool, child: Db, fork: &ForkOrder<'_>, acted: &Acted) -> ServingResult<Outcome> {
        let sealed = acted.sealed.as_ref().ok_or(LifecycleRefusal::Unavailable)?;
        let birth = SealedBirth::decode(sealed)?;
        let header = birth.forked().ok_or_else(rtdb_log::seal_pack::malformed)?;
        let scope = acted.require_scope(child)?;
        let cut = fork.proof.cut;
        let genesis = &birth.witness.genesis;
        let point = header.branch().ok_or_else(rtdb_log::seal_pack::malformed)?;
        if header.child().0 != child.0.into_bytes() || point.cut.basis.database.0 != fork.parent.0.into_bytes()
            || point.cut.basis.version.0 != cut.position || point.time_micros() != cut.time_micros
            || point.filter.is_some() != fork.filter.is_some()
            || scope.pool != *pool || scope.cell != self.cell
            || genesis.db.pool.as_str() != pool.as_str() || genesis.db.cell.as_str() != self.cell.as_str()
            || genesis.feed_key.as_bytes() != rtdb_log::feed_key::at_birth(fork.feed_key, child.0).as_slice()
        {
            return Err(rtdb_log::seal_pack::malformed().into());
        }
        Ok(Outcome::Forked { scope: scope.clone(), birth: Box::new(birth) })
    }

    async fn attach_fork(
        &self, caller: &Caller, id: &RetryId, child: Db, name: &str, grants: &[String],
    ) -> ServingResult<Outcome> {
        crate::DatabaseName::parse(name)?;
        let ForkPlacement { pool, binding, attached_epoch } = self.attach(caller, child, id, name, grants).await??;
        if let Some(writer_epoch) = attached_epoch {
            let scope = ServingScope { r#ref: ScopeRef { database_id: child, writer_epoch }, pool: pool.clone(), cell: self.cell.clone() };
            let acted = self.act(&pool, Some(child), &Act::ReadForkBirth { child }).await?;
            let birth = self.attached_birth(child, &acted)?;
            return Ok(Outcome::Created { scope, birth: Box::new(birth) });
        }
        let act = Act::AttachFork { name: name.to_owned(), db: child };
        let acted = self.act(&pool, Some(child), &act).await?;
        if self.answer(&pool, name, None, &acted).await?? != Some(child) { return Err(LifecycleRefusal::Unavailable); }
        let mut scope = acted.require_scope(child)?.clone();
        let birth = self.attached_birth(child, &acted)?;
        let records = self.registers.control_records();
        let prior = records.fork_disposition(&pool, child).await?.ok_or(LifecycleRefusal::Unavailable)?;
        match prior.value {
            ForkDisposition::Attaching { binding: held } if held == binding => {
                let outcome = ForkDisposition::Attached { binding, writer_epoch: scope.r#ref.writer_epoch };
                if records.put_fork_disposition(&pool, child, Some(&prior.tag), &outcome).await? == PutOutcome::Conflict {
                    return Err(LifecycleRefusal::Unavailable);
                }
            }
            ForkDisposition::Attached { binding: held, writer_epoch } if held == binding => scope.r#ref.writer_epoch = writer_epoch,
            _ => return Err(LifecycleRefusal::KeyConflict),
        }
        Ok(Outcome::Created { scope, birth: Box::new(birth) })
    }

    async fn discard_fork(&self, caller: &Caller, id: &RetryId, fingerprint: &str, child: Db, fork: &ForkOrder<'_>) -> ServingResult<Outcome> {
        id.fork_issued_at()?;
        id.fork_nonce().ok_or(LifecycleRefusal::KeyConflict)?;
        let records = self.registers.control_records();
        if records.named(&self.cell, child).await?.is_none() {
            let parent = self.resolve(caller, fork.parent).await??;
            self.reserve_birth(BirthReservation { database: child, feed_key: fork.feed_key, owner: id,
                request: fingerprint, pool: parent.pool },
                ReservedBirth::Fork(ForkSource { parent: fork.parent, cut: fork.proof.cut })).await?;
        }
        let named = records.named(&self.cell, child).await?.ok_or(LifecycleRefusal::Unavailable)?.value;
        let reservation = named.provisioned.as_ref().ok_or(LifecycleRefusal::Forbidden)?;
        if !caller.admits(&reservation.pool) || reservation.owner.principal != id.principal { return Err(LifecycleRefusal::Forbidden); }
        if !reservation.owner.same_fork_reservation(id) || reservation.request != fingerprint
            || named.feed_key != rtdb_log::feed_key::at_birth(fork.feed_key, child.0)
            || named.fork_source != Some(ForkSource { parent: fork.parent, cut: fork.proof.cut })
        {
            return Err(LifecycleRefusal::KeyConflict);
        }
        let pool = &reservation.pool;
        let order = crate::lifecycle::fork_discard_order(&self.cell, child, &named)?;
        let acted = self.act(pool, Some(child), &Act::DiscardFork { child, order }).await.map_err(|error| {
            if error.code == "rtdb.multi/fork-attach-selected" { LifecycleRefusal::AttachSelected } else { error.into() }
        })?;
        self.answer(pool, "", None, &acted).await??;
        let fence = acted.sealed.ok_or(LifecycleRefusal::Unavailable)?;
        let fence = serde_json::from_slice(&fence).map_err(|error| Anomaly::fault("rtdb.multi/fork-discard-receipt", error.to_string()))?;
        Ok(Outcome::ForkDiscarded { child, pool: pool.clone(), cell: self.cell.clone(), feed_key: named.feed_key, order, fence })
    }

    async fn restore(
        &self, caller: &Caller, id: &RetryId, scope: ScopeRef, to: TerminalCut, keep_as: Option<&str>,
        request_bytes: &[u8], planned: Option<Planned>,
    ) -> ServingResult<Outcome> {
        let db = scope.database_id;
        let resolved = self.resolve(caller, db).await??;
        let kept = match keep_as {
            Some(name) => {
                crate::DatabaseName::parse(name)?;
                let kept = planned.ok_or_else(unplanned)?.db();
                if !self.reserve_restore(id, &resolved, kept, name).await? { return Err(LifecycleRefusal::KeyConflict); }
                Some(kept)
            }
            None => None,
        };
        let retry_digest = Sha256::new().chain_update(writer_key(id)).chain_update(request_bytes).finalize().into();
        let act = Act::Restore { name: resolved.name.clone(), scope, to, retry_digest: Some(retry_digest), keep_as: keep_as.map(str::to_owned), kept };
        let acted = self.act(&resolved.pool, Some(db), &act).await.map_err(|error| LifecycleRefusal::at_cut(db, to, error))?;
        if let Some(mark) = acted.undone {
            return Err(LifecycleRefusal::Undone { db, mark });
        }
        self.answer(&resolved.pool, &resolved.name, Some(&resolved), &acted).await??;
        if let (Some(name), Some(kept)) = (keep_as, acted.kept) {
            self.name_database(&resolved.pool, kept, name).await?;
        }
        let receipt = acted.restored.ok_or(LifecycleRefusal::Unavailable)?;
        Ok(Outcome::Restored { db, kept: acted.kept, receipt: Box::new(receipt) })
    }

    async fn terminal(&self, caller: &Caller, db: Db, decision: TerminalDecision, order: Order) -> ServingResult<Outcome> {
        let answer = match order {
            Order::Replay => {
                if db.0.is_nil() {
                    return Err(Anomaly::incorrect("rtdb.multi/database-id", "A deployment's database id is 16 nonzero bytes").into());
                }
                self.replay_terminal(caller, db, decision).await??.terminal
            }
            Order::Decide => {
                let resolved = self.resolve(caller, db).await??;
                let act = Act::SealTerminal { name: resolved.name.clone(), decision, replay: false };
                let acted = self.act(&resolved.pool, Some(db), &act).await?;
                if acted.terminal.is_none() {
                    self.answer(&resolved.pool, &resolved.name, Some(&resolved), &acted).await??;
                }
                acted.terminal
            }
        }.ok_or(LifecycleRefusal::Unavailable)?;
        Ok(Outcome::Terminal { db, answer })
    }

    async fn suspension(&self, caller: &Caller, scope: ScopeRef, command: SuspensionCommand<'_>) -> ServingResult<Outcome> {
        let resolved = self.resolve(caller, scope.database_id).await??;
        let name = resolved.name.clone();
        let act = match command {
            SuspensionCommand::Suspend(key) => Act::Suspend { name, scope, retry_key: key.to_vec() },
            SuspensionCommand::Resume(key, expected_head) => Act::Resume { name, scope, retry_key: key.to_vec(), expected_head },
        };
        let mut acted = self.act(&resolved.pool, Some(resolved.db), &act).await?;
        let pool = resolved.pool.clone();
        let cell = self.cell.clone();
        match (command, acted.suspension.take()) {
            (SuspensionCommand::Suspend(_), Some(SuspensionAnswer::Suspended { suspension })) => {
                Ok(Outcome::Suspended { pool, cell, suspension })
            }
            (SuspensionCommand::Resume(..), Some(SuspensionAnswer::Resumed { resume, successor_epoch })) => {
                Ok(Outcome::Resumed { pool, cell, resume, successor_epoch })
            }
            (_, Some(SuspensionAnswer::Refused { refusal })) => Err(LifecycleRefusal::Suspension { pool, cell, refusal }),
            (_, None) => {
                self.answer(&resolved.pool, &resolved.name, Some(&resolved), &acted).await??;
                Err(LifecycleRefusal::Unavailable)
            }
            _ => Err(LifecycleRefusal::Unavailable),
        }
    }

    async fn suspension_status(&self, caller: &Caller, scope: ScopeRef) -> ServingResult<Outcome> {
        let resolved = self.resolve(caller, scope.database_id).await??;
        let pool = resolved.pool;
        let cell = self.cell.clone();
        match self.read_suspension(resolved.db, scope.writer_epoch).await? {
            SuspensionState::Suspended(suspension) => Ok(Outcome::Suspended { pool, cell, suspension }),
            SuspensionState::Running(reference) => Ok(Outcome::Running(ServingScope { r#ref: reference, pool, cell })),
            SuspensionState::Refused(refusal) => Err(LifecycleRefusal::Suspension { pool, cell, refusal }),
            SuspensionState::Settling => Err(LifecycleRefusal::Unavailable),
        }
    }
}

#[derive(Clone, Copy)]
enum SuspensionCommand<'a> {
    Suspend(&'a [u8]),
    Resume(&'a [u8], TerminalCut),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CutRefusal { Retired, Unsealable, SealUnavailable }

impl From<Anomaly> for LifecycleRefusal {
    fn from(error: Anomaly) -> Self { Self::Anomaly(error) }
}

impl LifecycleRefusal {
    fn at_cut(db: Db, cut: TerminalCut, error: Anomaly) -> Self {
        let reason = match error.code.as_str() {
            rtdb_value::error::CUT_RETIRED => CutRefusal::Retired,
            rtdb_value::error::CUT_UNSEALABLE => CutRefusal::Unsealable,
            "rtdb.adapter/seal-unavailable" => CutRefusal::SealUnavailable,
            _ => return error.into(),
        };
        Self::Cut { db, cut, reason }
    }

    fn settled(&self) -> bool {
        match self {
            Self::Unavailable | Self::Redirect(_) | Self::Cut { reason: CutRefusal::SealUnavailable, .. }
            | Self::Suspension { refusal: SuspensionRefusal::Suspended { .. } | SuspensionRefusal::HeadMoved { .. }, .. } => false,
            Self::Anomaly(error) => {
                if error.is_overloaded() || error.is(&Kind::Route(RouteRefusal::NoWriter)) { return false; }
                if error.is_gone() || error.category() == AnomalyCategory::Unsupported { return true; }
                match error.code.as_str() {
                    rtdb_value::error::SUSPENDED | rtdb_value::error::WRITER_QUARANTINED => false,
                    RETRY_KEY_REUSED | CLAIMED_ID_TAKEN | "rtdb.multi/fork-evidence" | "rtdb/name-taken"
                    | rtdb_value::error::ADAPTER_FENCED | rtdb_value::error::WRITER_EPOCH_STALE | rtdb_value::error::UNKNOWN_TABLE
                    | rtdb_value::error::NOT_ERASABLE | rtdb_value::error::INVALID_PREDICATE | "rtdb.auth/workload-grant"
                    | rtdb_value::error::ERASE_FAMILY_FORBIDDEN | "rtdb/idempotency-key" | rtdb_value::error::KEY_EXPIRED
                    | rtdb_value::error::CUT_UNDONE
                    | "rtdb.adapter/frame-unavailable" | rtdb_value::error::PIN_CONFLICT | rtdb_value::error::PIN_OUT_OF_WINDOW => true,
                    _ => matches!(error.category(), AnomalyCategory::Forbidden | AnomalyCategory::Incorrect),
                }
            }
            _ => true,
        }
    }
}

fn unplanned() -> Anomaly { Anomaly::fault("rtdb.multi/unplanned", "A create or fork reached its act with no planned database") }

fn admin_retry(kind: &[u8], from: &[u8]) -> RetryId {
    let digest = Sha256::new().chain_update(b"rtdb.admin.v1.retry-key\0").chain_update(kind)
        .chain_update(b"\0").chain_update(from).finalize();
    RetryId::new(ADMIN_PRINCIPAL, &digest)
}

pub fn request_fingerprint(verb: &str, bytes: &[u8]) -> String {
    let digest = Sha256::new().chain_update(b"rtdb.multi.lifecycle-request.v1").chain_update(verb).chain_update(bytes).finalize();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn writer_key(id: &RetryId) -> Vec<u8> { format!("{}.{}", id.principal, id.key).into_bytes() }

fn window_secs(micros: Option<u64>) -> Result<Option<u64>> {
    match micros {
        Some(micros) if micros == 0 || micros % 1_000_000 != 0 => Err(Anomaly::incorrect(
            "rtdb.multi/history-window", format!("A history window is a positive whole number of seconds; {micros} µs was asked"),
        )),
        Some(micros) => Ok(Some(micros / 1_000_000)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use logkeeper_contract::KeyDigest;
    use crate::registers::Registers;
    use rtdb_store::memory::MemoryStore;

    use super::*;
    use crate::{control::Acts, lifecycle_directory::LifecycleOptions, peer::NodeRef, seam::Fut, wire::Acted};

    struct NoActs;

    impl Acts for NoActs {
        fn act<'a>(&'a self, _: &'a Pool, _: Option<Db>, _: &'a Act) -> Fut<'a, Acted> {
            panic!("a recorded retry must not call a placement node")
        }

        fn writer<'a>(&'a self, _: &'a Pool, _: KeyDigest) -> Fut<'a, Option<NodeRef>> {
            panic!("a recorded retry must not look up a writer")
        }
    }

    fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    fn lifecycle(registers: Registers) -> CellLifecycle {
        CellLifecycle::new(registers, Cell::new("c"), Arc::new(NoActs),
            LifecycleOptions::for_pool(Pool::new("p"), "node-1"), rtdb_effects::system::wall())
    }

    #[tokio::test]
    async fn a_recorded_lifecycle_reply_precedes_the_placement_call() {
        let cell = lifecycle(registers());
        let id = RetryId::new("alice", b"key");
        let db = Db(uuid::Uuid::from_u128(1));
        let Begun::Drive { record, .. } = cell.retries.begin(&id, "original", Some(db), None).await.unwrap()
        else { panic!("a new key should drive") };
        let stored = RecordedOutcome::Ok(StoredOutcome::SourceUnbound { db });
        assert!(matches!(cell.retries.record_outcome(&id, &record, stored).await.unwrap(), PutOutcome::Applied(_)));

        let request = |fingerprint| Request {
            retry_key: b"key", fingerprint,
            command: Command::Create {
                name: "orders", birth: Ok(Birth::Reserved {
                    db, feed_key: &[], grants: &[], census: CensusRegister::ungrouped(), class: DatabaseClass::Data,
                }),
                source: Ok(None), window_micros: None,
            },
        };
        assert!(matches!(cell.serve(&Caller::Control, "alice", request("original")).await,
            Ok(Outcome::SourceUnbound { db: returned }) if returned == db));
        assert!(matches!(cell.serve(&Caller::Control, "alice", request("another")).await,
            Err(LifecycleRefusal::Anomaly(error)) if error.code == RETRY_KEY_REUSED));
    }

    #[test]
    fn recorded_outcome_admits_fork_matches_typed_child_only() {
        let child = Db(uuid::Uuid::from_u128(11));
        let other = Db(uuid::Uuid::from_u128(12));
        let scope = ServingScope {
            r#ref: ScopeRef { database_id: child, writer_epoch: 1 },
            pool: Pool::new("p"),
            cell: Cell::new("c"),
        };
        let forked = RecordedOutcome::Ok(StoredOutcome::Forked { scope, birth: vec![1, 2, 3] });
        assert!(forked.admits_fork(child));
        assert!(!forked.admits_fork(other));
        assert!(!RecordedOutcome::Ok(StoredOutcome::SourceUnbound { db: child }).admits_fork(child));
        assert!(!RecordedOutcome::Err(LifecycleRefusal::Forbidden).admits_fork(child));
    }

    #[test]
    fn a_standing_suspension_leaves_a_retry_key_unsettled() {
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let scope = ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 3 };
        assert!(!LifecycleRefusal::Suspension {
            pool, cell, refusal: SuspensionRefusal::Suspended { scope, fence: None },
        }.settled());
        assert!(!LifecycleRefusal::Unavailable.settled());
        assert!(LifecycleRefusal::Gone(NameGone::Dropped).settled());
    }

    #[test]
    fn windows_are_whole_seconds() {
        assert_eq!(window_secs(Some(86_400_000_000)).unwrap(), Some(86_400));
        assert_eq!(window_secs(None).unwrap(), None);
        assert_eq!(window_secs(Some(1)).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(window_secs(Some(0)).unwrap_err().code, "rtdb.multi/history-window");
    }


}
