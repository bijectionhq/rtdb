use std::{borrow::Cow, time::Duration};

use rtdb_store::PutOutcome;
use rtdb_store::directory::registers::dropped::DropRecord;
use rtdb_store::directory::registers::suspension::{Resume, Suspension};
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, Result, lineage::ForkFilter, sealed_frame::SealedBirth,
    source::SourceCursor,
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
use crate::lifecycle_retries::{Attempt, Begun};
use crate::seam::SourceDeclaration;
use crate::wire::{Act, RestoreReceipt, ServingScope, SuspensionAnswer, SuspensionRefusal, TerminalAnswer};

const ADMIN_PRINCIPAL: &str = "\0rtdb.admin.v1";

#[derive(Clone, Copy)]
pub enum Order {
    Decide,
    Replay,
}

#[derive(Clone, Copy)]
pub enum Birth<'a> {
    Deployment(Option<Db>),
    Reserved { db: Db, history: Db, feed_key: &'a [u8], grants: &'a [String] },
}

pub struct ParentCut {
    pub cut: TerminalCut,
    pub evidence: Vec<u8>,
}

pub struct SourceBinding {
    pub declaration: SourceDeclaration,
    pub cursor: Option<SourceCursor>,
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
    Fork { child: Result<Db>, parent: Result<Db>, cut: Result<ParentCut>, filter: Option<ForkFilter>, order: ServingResult<Order>, feed_key: &'a [u8] },
    Attach { child: Result<Db>, name: &'a str, grants: &'a [String] },
    Restore { scope: Scope, cut: Result<TerminalCut>, keep_as: Option<&'a str>, request_bytes: Vec<u8> },
    BindSource { db: Result<Db>, source: Result<SourceBinding> },
    UnbindSource { db: Result<Db> },
    EditDeadline { db: Result<Db>, slot: &'a str, edit: Result<DeadlineEdit> },
    SealTerminal { db: Result<Db>, decision: Result<TerminalDecision>, order: ServingResult<Order> },
    Suspend { scope: Scope },
    ReadSuspension { scope: Scope },
    Resume { scope: Scope },
}

impl Command<'_> {
    fn subject(&self) -> Option<Db> {
        let db = match self {
            Self::Drop { scope, .. } | Self::Restore { scope, .. } | Self::Suspend { scope }
            | Self::ReadSuspension { scope } | Self::Resume { scope } => &scope.database,
            Self::Fork { parent, .. } => parent,
            Self::BindSource { db, .. } | Self::UnbindSource { db } | Self::EditDeadline { db, .. } | Self::SealTerminal { db, .. } => db,
            Self::Create { .. } | Self::Attach { .. } | Self::DeleteDeployment { .. } => return None,
        };
        db.as_ref().ok().copied().filter(|db| !db.0.is_nil())
    }
}

pub struct Request<'a> {
    pub retry_key: &'a [u8],
    pub fingerprint: &'a str,
    pub command: Command<'a>,
}

pub enum Outcome {
    Created { history: Db, scope: ServingScope },
    Dropped { db: Db, record: DropRecord },
    Forked { scope: ServingScope, birth: Box<SealedBirth> },
    Restored { db: Db, kept: Option<Db>, receipt: Box<RestoreReceipt> },
    SourceBound { db: Db, bound_at: u64 },
    SourceUnbound { db: Db },
    DeadlineEdited { db: Db, slot: String, event: Option<uuid::Uuid> },
    Terminal { db: Db, answer: TerminalAnswer },
    Suspended { pool: Pool, cell: Cell, suspension: Suspension },
    Running(ServingScope),
    Resumed { pool: Pool, cell: Cell, resume: Resume, successor_epoch: u64 },
}

pub type ServingResult<T> = std::result::Result<T, LifecycleRefusal>;

pub enum Served {
    Fresh(Outcome),
    Recorded(String),
}

/// The retry register keeps the caller's receipt encoding.
pub trait ReceiptFormat: Sync {
    fn encode(&self, outcome: &ServingResult<Outcome>) -> Result<String>;
    fn admits_fork(&self, outcome: &str, child: Db) -> bool;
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
    Fork { parent: Db, proof: ParentCut, filter: Option<ForkFilter>, order: Order, feed_key: &'a [u8] },
    Restore { scope: Scope, cut: Result<TerminalCut>, keep_as: Option<&'a str>, request_bytes: Vec<u8> },
    BindSource { db: Result<Db>, source: Result<SourceBinding> },
    UnbindSource { db: Result<Db> },
    EditDeadline { db: Result<Db>, slot: &'a str, edit: Result<DeadlineEdit> },
    Resume { scope: Scope, retry_key: &'a [u8] },
}

impl CellLifecycle {
    pub async fn serve(
        &self, caller: &Caller, principal: &str, request: Request<'_>, format: &impl ReceiptFormat,
    ) -> ServingResult<Served> {
        if let Some(db) = request.command.subject() {
            self.require_access(db, principal).await??;
        }
        let Request { retry_key, fingerprint, command } = request;
        let id = RetryId::new(&caller.principal(principal), retry_key);
        let fingerprint = Cow::Borrowed(fingerprint);
        let (id, fingerprint, plan, mutation) = match command {
            Command::Create { name, birth, source, window_micros } => {
                let birth = birth?;
                let (id, plan) = match birth {
                    Birth::Deployment(Some(db)) => (admin_retry(b"create/id", db.0.as_bytes()), Plan::Fixed(db)),
                    Birth::Deployment(None) => (admin_retry(b"create/name", name.as_bytes()), Plan::Allocate),
                    Birth::Reserved { db, .. } => (id, Plan::Fixed(db)),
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
                if let Some(filter) = &filter { filter.check()?; }
                let proof = cut?;
                if parent.as_ref().is_ok_and(|parent| *parent == child) { return Err(LifecycleRefusal::Forbidden); }
                let order = order?;
                (id, fingerprint, Plan::Fixed(child), Mutation::Fork { parent: parent?, proof, filter, order, feed_key })
            }
            Command::Attach { child, name, grants } => {
                return self.attach_fork(caller, &id, child?, name, grants, format).await.map(Served::Fresh);
            }
            Command::Restore { scope, cut, keep_as, request_bytes } => {
                let plan = if keep_as.is_some() { Plan::Allocate } else { Plan::Unneeded };
                (id, fingerprint, plan, Mutation::Restore { scope, cut, keep_as, request_bytes })
            }
            Command::BindSource { db, source } => (id, fingerprint, Plan::Unneeded, Mutation::BindSource { db, source }),
            Command::UnbindSource { db } => (id, fingerprint, Plan::Unneeded, Mutation::UnbindSource { db }),
            Command::EditDeadline { db, slot, edit } => (id, fingerprint, Plan::Unneeded, Mutation::EditDeadline { db, slot, edit }),
            Command::SealTerminal { db, decision, order } => {
                let order = order?;
                let decision = decision?;
                return self.terminal(caller, db?, decision, order).await.map(Served::Fresh);
            }
            Command::Suspend { scope } => {
                self.retries.begin(&id, &fingerprint, None, None).await?;
                return self.suspension(caller, scope.reference()?, SuspensionCommand::Suspend(retry_key)).await.map(Served::Fresh);
            }
            Command::ReadSuspension { scope } => {
                return self.suspension_status(caller, scope.reference()?).await.map(Served::Fresh);
            }
            Command::Resume { scope } => (id, fingerprint, Plan::Unneeded, Mutation::Resume { scope, retry_key }),
        };
        self.decide(caller, &id, &fingerprint, plan, &mutation, format).await
    }

    async fn decide(
        &self, caller: &Caller, id: &RetryId, fingerprint: &str, plan: Plan, mutation: &Mutation<'_>,
        format: &impl ReceiptFormat,
    ) -> ServingResult<Served> {
        let fork_pool = if let Mutation::Fork { parent, order, .. } = mutation {
            match self.retries.fork_retry(id).await? {
                Some(recorded) => recorded.value.fork.map(|fork| (fork.pool, fork.tier)),
                None if matches!(order, Order::Replay) => return Err(LifecycleRefusal::NoDecision),
                None => {
                    let parent = self.resolve(caller, *parent).await??;
                    Some((parent.pool, parent.tier))
                }
            }
        } else {
            None
        };
        let (mut record, attempt) = match self.retries.begin(id, fingerprint, plan.database(), fork_pool).await? {
            Begun::Recorded(outcome) => return Ok(Served::Recorded(outcome)),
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
            let encoded = format.encode(&outcome)?;
            let saved = self.retries.record_outcome(id, &record, encoded).await;
            if matches!(&outcome, Ok(Outcome::Dropped { .. })) || matches!(mutation, Mutation::Fork { .. }) {
                match saved {
                    Ok(PutOutcome::Applied(_)) => {}
                    Ok(PutOutcome::Conflict) => return self.replay(id, fingerprint, mutation).await,
                    Err(error) => return Err(error.into()),
                }
            } else if let Err(error) = saved {
                tracing::debug!(target: "rtdb_multi::lifecycle", code = %error.code, "An outcome was not recorded; a retry drives the request again");
            }
        }
        outcome.map(Served::Fresh)
    }

    async fn replay(&self, id: &RetryId, fingerprint: &str, mutation: &Mutation<'_>) -> ServingResult<Served> {
        let observed = if matches!(mutation, Mutation::Fork { .. }) {
            self.retries.fork_retry(id).await
        } else {
            self.retries.recorded(id).await
        };
        let record = observed.map_err(|_| LifecycleRefusal::Unavailable)?.ok_or(LifecycleRefusal::NoDecision)?.value;
        if record.request != fingerprint { return Err(LifecycleRefusal::KeyConflict); }
        if record.fork.as_ref().is_some_and(|fork| fork.expired) { return Err(LifecycleRefusal::ForkNeverAdmitted); }
        record.outcome.map(Served::Recorded).ok_or(LifecycleRefusal::Unavailable)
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
            Mutation::Fork { parent, proof, filter, feed_key, .. } => {
                self.prepare_fork(id, *parent, proof, filter.as_ref(), feed_key, planned, record).await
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
            Mutation::EditDeadline { db, slot, edit } => {
                let edit = edit.clone()?;
                let target = self.resolve(caller, db.clone()?).await??;
                let digest = Sha256::digest(writer_key(id));
                let token = uuid::Uuid::from_bytes(digest[..16].try_into().expect("a SHA-256 digest has sixteen bytes"));
                let act = Act::EditDeadline {
                    name: target.name.clone(), db: target.db, command: DeadlineCommand { slot: (*slot).to_owned(), token, edit },
                };
                let acted = self.act(&target.pool, Some(target.db), &act).await?;
                self.answer(&target.pool, &target.name, Some(&target), &acted).await??;
                Ok(Outcome::DeadlineEdited { db: target.db, slot: (*slot).to_owned(), event: (edit != DeadlineEdit::Cancel).then_some(token) })
            }
            Mutation::Resume { scope, retry_key } => self.suspension(caller, scope.reference()?, SuspensionCommand::Resume(retry_key)).await,
        }
    }

    async fn create(
        &self, caller: &Caller, id: &RetryId, name: &str, birth: &Birth<'_>, source: Option<SourceDeclaration>,
        window_micros: Option<u64>, planned: Option<Planned>, fingerprint: &str,
    ) -> ServingResult<Outcome> {
        let (pool, tier) = self.placement(caller).ok_or(LifecycleRefusal::Unsupported("create.pool"))?;
        rtdb_types::lineage::validate_deployment_name(name)?;
        let window_secs = window_secs(window_micros)?;
        if let Some(secs) = window_secs { check_window(tier, Duration::from_secs(secs))?; }
        let planned = planned.ok_or_else(unplanned)?;
        let db = planned.db();
        let claimed = matches!(planned, Planned::Claimed(_));
        let (history, act) = match birth {
            Birth::Deployment(_) => {
                if claimed && self.is_provisioned(db).await? { return Err(LifecycleRefusal::Forbidden); }
                (db, Act::Create { name: name.to_owned(), tier, window_secs, db: Some(db), source, claimed })
            }
            Birth::Reserved { history, feed_key, grants, .. } => {
                let birth = BirthReservation { database: db, feed_key, owner: id, request: fingerprint, pool: pool.clone(), tier };
                self.reserve_birth(birth, ReservedBirth::Deployment { name, history: *history, grants }).await?;
                (*history, Act::CreateReserved { name: name.to_owned(), db, tier, window_secs, source, claimed: false })
            }
        };
        let acted = self.act(&pool, None, &act).await?;
        if self.answer(&pool, name, None, &acted).await?? != Some(db) { return Err(LifecycleRefusal::Unavailable); }
        self.name_database(&pool, db, name).await?;
        Ok(Outcome::Created { history, scope: acted.require_scope(db)?.clone() })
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
        if caller_label.len() > rtdb_types::lineage::MAX_DROP_CALLER_LABEL_BYTES {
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

    async fn prepare_fork(
        &self, id: &RetryId, db: Db, parent: &ParentCut, filter: Option<&ForkFilter>, feed_key: &[u8], planned: Option<Planned>, record: &RetryRecord,
    ) -> ServingResult<Outcome> {
        let child = planned.ok_or_else(unplanned)?.db();
        let retry = record.fork.as_ref().ok_or_else(unplanned)?;
        let pool = &retry.pool;
        let tier = retry.tier;
        let birth = BirthReservation { database: child, feed_key, owner: id, request: &record.request, pool: pool.clone(), tier };
        self.reserve_birth(birth, ReservedBirth::Fork).await?;
        let ParentCut { cut, evidence } = parent;
        let expires_at = record.expires_at;
        let act = match filter {
            None => Act::PrepareFork { parent: db, child, cut: *cut, evidence: evidence.clone(), tier, expires_at },
            Some(filter) => Act::PrepareFilteredFork { parent: db, child, cut: *cut, evidence: evidence.clone(), tier, expires_at, filter: filter.clone() },
        };
        let acted = self.act(pool, Some(db), &act).await?;
        if self.answer(pool, "", None, &acted).await?? != Some(child) { return Err(LifecycleRefusal::Unavailable); }
        let sealed = acted.sealed.as_ref().ok_or(LifecycleRefusal::Unavailable)?;
        let birth = SealedBirth::decode(sealed)?;
        let header = birth.frame.opening.header.birth.as_ref().ok_or_else(rtdb_types::seal_pack::malformed)?;
        if header.cut.child != child.0 || header.cut.parent != db.0 || header.cut.position != cut.position
            || header.cut.time_micros != cut.time_micros || header.filter_digest.is_some() != filter.is_some()
        {
            return Err(rtdb_types::seal_pack::malformed().into());
        }
        Ok(Outcome::Forked { scope: acted.require_scope(child)?.clone(), birth: Box::new(birth) })
    }

    async fn attach_fork(
        &self, caller: &Caller, id: &RetryId, child: Db, name: &str, grants: &[String], format: &impl ReceiptFormat,
    ) -> ServingResult<Outcome> {
        rtdb_types::lineage::validate_deployment_name(name)?;
        let ForkPlacement { pool, tier, history } = self.attach(caller, child, id, name, grants,
            |outcome| format.admits_fork(outcome, child)).await??;
        let act = Act::AttachFork { name: name.to_owned(), db: child, tier };
        let acted = self.act(&pool, Some(child), &act).await?;
        if self.answer(&pool, name, None, &acted).await?? != Some(child) { return Err(LifecycleRefusal::Unavailable); }
        Ok(Outcome::Created { history: Db(history), scope: acted.require_scope(child)?.clone() })
    }

    async fn restore(
        &self, caller: &Caller, id: &RetryId, scope: ScopeRef, to: TerminalCut, keep_as: Option<&str>,
        request_bytes: &[u8], planned: Option<Planned>,
    ) -> ServingResult<Outcome> {
        let db = scope.database_id;
        let resolved = self.resolve(caller, db).await??;
        let kept = match keep_as {
            Some(name) => {
                rtdb_types::lineage::validate_deployment_name(name)?;
                let kept = planned.ok_or_else(unplanned)?.db();
                if !self.reserve_restore(id, &resolved, kept, name).await? { return Err(LifecycleRefusal::KeyConflict); }
                Some(kept)
            }
            None => None,
        };
        let retry_digest = Sha256::new().chain_update(writer_key(id)).chain_update(request_bytes).finalize().into();
        let act = Act::Restore { name: resolved.name.clone(), scope, to, retry_digest: Some(retry_digest), keep_as: keep_as.map(str::to_owned), kept };
        let acted = self.act(&resolved.pool, Some(db), &act).await.map_err(|error| {
            let reason = match error.code.as_str() {
                rtdb_types::CUT_RETIRED => RestoreRefusal::Retired,
                rtdb_types::CUT_UNSEALABLE => RestoreRefusal::Unsealable,
                "rtdb.adapter/seal-unavailable" => RestoreRefusal::SealUnavailable,
                _ => return error.into(),
            };
            LifecycleRefusal::RestoreCut { db, cut: to, reason }
        })?;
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
            SuspensionCommand::Resume(key) => Act::Resume { name, scope, retry_key: key.to_vec() },
        };
        let mut acted = self.act(&resolved.pool, Some(resolved.db), &act).await?;
        let pool = resolved.pool.clone();
        let cell = self.cell.clone();
        match (command, acted.suspension.take()) {
            (SuspensionCommand::Suspend(_), Some(SuspensionAnswer::Suspended { suspension })) => {
                Ok(Outcome::Suspended { pool, cell, suspension })
            }
            (SuspensionCommand::Resume(_), Some(SuspensionAnswer::Resumed { resume, successor_epoch })) => {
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
    Resume(&'a [u8]),
}

pub enum RestoreRefusal { Retired, Unsealable, SealUnavailable }

impl From<Anomaly> for LifecycleRefusal {
    fn from(error: Anomaly) -> Self { Self::Anomaly(error) }
}

impl LifecycleRefusal {
    fn settled(&self) -> bool {
        match self {
            Self::Unavailable | Self::Redirect(_) | Self::RestoreCut { reason: RestoreRefusal::SealUnavailable, .. }
            | Self::Suspension { refusal: SuspensionRefusal::Suspended { .. }, .. } => false,
            Self::Anomaly(error) => {
                if error.overload_cause().is_some() || error.is(AnomalyKind::NoWriter) { return false; }
                if error.is_gone() || error.category == AnomalyCategory::Unsupported { return true; }
                match error.code.as_str() {
                    rtdb_types::SUSPENDED | rtdb_types::WRITER_QUARANTINED => false,
                    RETRY_KEY_REUSED | CLAIMED_ID_TAKEN | "rtdb.multi/fork-evidence" | "rtdb/name-taken"
                    | rtdb_types::ADAPTER_FENCED | rtdb_types::WRITER_EPOCH_STALE | rtdb_types::UNKNOWN_TABLE
                    | rtdb_types::NOT_ERASABLE | rtdb_types::INVALID_PREDICATE | "rtdb.auth/workload-grant"
                    | rtdb_types::ERASE_FAMILY_FORBIDDEN | "rtdb/idempotency-key" | rtdb_types::KEY_EXPIRED
                    | "rtdb.adapter/frame-unavailable" | rtdb_types::PIN_CONFLICT | rtdb_types::PIN_OUT_OF_WINDOW => true,
                    _ => matches!(error.category, AnomalyCategory::Forbidden | AnomalyCategory::Incorrect),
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
    use rtdb_identity::Clock as _;
    use rtdb_store::directory::Registers;
    use rtdb_testkit::memory_store::MemoryStore;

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

    struct OpaqueReceipt;

    impl ReceiptFormat for OpaqueReceipt {
        fn encode(&self, _: &ServingResult<Outcome>) -> Result<String> {
            panic!("a recorded retry must not regenerate the receipt")
        }

        fn admits_fork(&self, _: &str, _: Db) -> bool { false }
    }

    fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    fn lifecycle(registers: Registers) -> CellLifecycle {
        CellLifecycle::new(registers, Cell::new("c"), Arc::new(NoActs),
            LifecycleOptions::default(), &rtdb_testkit::TestHostClock)
    }

    #[tokio::test]
    async fn a_recorded_lifecycle_reply_precedes_the_placement_call() {
        let cell = lifecycle(registers());
        let id = RetryId::new("alice", b"key");
        let db = Db(uuid::Uuid::from_u128(1));
        let Begun::Drive { record, .. } = cell.retries.begin(&id, "original", Some(db), None).await.unwrap()
        else { panic!("a new key should drive") };
        assert!(matches!(cell.retries.record_outcome(&id, &record, "sealed reply".into()).await.unwrap(), PutOutcome::Applied(_)));

        let request = |fingerprint| Request {
            retry_key: b"key", fingerprint,
            command: Command::Create {
                name: "orders", birth: Ok(Birth::Reserved { db, history: db, feed_key: &[], grants: &[] }),
                source: Ok(None), window_micros: None,
            },
        };
        assert!(matches!(cell.serve(&Caller::Control, "alice", request("original"), &OpaqueReceipt).await,
            Ok(Served::Recorded(outcome)) if outcome == "sealed reply"));
        assert!(matches!(cell.serve(&Caller::Control, "alice", request("another"), &OpaqueReceipt).await,
            Err(LifecycleRefusal::Anomaly(error)) if error.code == RETRY_KEY_REUSED));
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
    #[tokio::test]
    async fn pool_members_partition_retry_prefixes_and_limited_passes_leave_other_keys() {
        use crate::membership::Membership;
        use rtdb_store::directory::NodeId;
        use rtdb_store::directory::registers::member::{MemberRecord, MemberRole};

        let registers = registers();
        let cell = lifecycle(registers.clone());
        let pool = cell.retry_pool();
        let clock = &rtdb_testkit::TestHostClock;
        let now = clock.unix_millis();
        let members = [NodeId::new("one"), NodeId::new("two")];
        for node in &members {
            registers.members().advertise_member(pool, node, &MemberRecord {
                role: MemberRole::Node, zone: "a".into(), addr: "localhost:1".into(), key_digest: node.to_string(),
                peer_cache: None, cache: None, reads_up_to: 1, draining: false, utilization: 0.0, expires_at: now + 60_000,
            }).await.unwrap();
        }
        let membership = Membership::default();
        membership.publish(&registers, pool, &members[0], clock, std::time::Duration::from_secs(10)).await.unwrap();
        let snapshot = membership.pool(pool).unwrap();
        let mut prefixes = members.iter().map(|node| crate::lifecycle_retries::retry_prefixes(pool, &snapshot, node, now));
        let (a, b) = (prefixes.next().unwrap(), prefixes.next().unwrap());
        assert!(!a.is_empty() && !b.is_empty());
        assert_eq!(a.len() + b.len(), 256);
        assert!(a.iter().all(|prefix| !b.contains(prefix)));

        let retries = registers.retries();
        let second = (0..=u8::MAX).map(|key| RetryId::new("alice", &[key])).find(|id| b.contains(&id.prefix())).unwrap();
        let timer = rtdb_store::directory::registers::retry::RetryTimer { pool: pool.clone(), at: now, id: second.clone() };
        retries.arm_retry(&timer, "two").await.unwrap();
        assert_eq!(cell.expire_retries(a, now).await.unwrap(), 0);
        assert_eq!(retries.due_retries(pool, second.prefix(), now, 10).await.unwrap(), vec![timer]);
        assert_eq!(cell.expire_retries(b, now).await.unwrap(), 1);
        assert!(retries.due_retries(pool, second.prefix(), now, 10).await.unwrap().is_empty());
    }

}
