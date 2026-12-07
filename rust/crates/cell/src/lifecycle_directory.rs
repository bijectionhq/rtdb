use rtdb_store::PutOutcome;
use std::{sync::Arc, time::Duration};

pub mod serve;

pub use rtdb_store::directory::{Cell, Db, Pool};
pub use rtdb_store::directory::registers::deadline::DeadlineEdit;
use rtdb_store::directory::registers::deadline::DeadlineCommand;
use rtdb_store::directory::registers::dropped::DropOrigin;
use rtdb_store::directory::registers::named::{ForkDisposition, ForkName, ForkSource, NamedRecord, Provisioned};
use crate::registers::retry::{RetryId, RetryRecord};
use crate::registers::route::Tier;
pub use rtdb_store::directory::registers::suspension::ScopeRef;
pub use rtdb_store::directory::registers::terminal::{TerminalCause, TerminalCut, TerminalDecision, TerminalEvidence, TerminalSource};

use crate::registers::Registers;
use rtdb_store::directory::registers::dropped::DropRecord;
use crate::registers::name::NameRecord;
use rtdb_store::directory::registers::suspension::{Suspension, SuspensionRecord};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::runtime::HostClock, rtdb_store::directory::registers::named::TenantAccess};
use uuid::Uuid;

use crate::control::{Acts, RETRY_FOR, name_database};
use crate::decide::{CLAIMED_ID_TAKEN, Outcome};
use crate::head_evidence::{NameGone, name_gone};
use crate::lifecycle_retries::{ForkReceipt, LifecycleRetries};
use crate::peer::NodeRef;
use crate::wire::{Act, Acted, SuspensionRefusal};

#[derive(Clone, Debug)]
pub struct LifecycleOptions {
    /// The pool a create places its database in. Without one, a create is refused `Unsupported{create.pool}`.
    pub pool: Option<Pool>,
    /// The tier a create is born at.
    pub tier: Tier,
    /// How long a retry record answers its key.
    pub retry_for: Duration,
    /// The node id recorded on new retry timers.
    pub armed_by: String,
}

impl Default for LifecycleOptions {
    fn default() -> Self { Self { pool: None, tier: Tier::default(), retry_for: RETRY_FOR, armed_by: "control".into() } }
}

/// Whom a lifecycle request acts for, from its sender's certificate: the cell's control pool acts for every pool, a
/// node only for its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    Control,
    Pool(Pool),
}

impl Caller {
    pub fn admits(&self, pool: &Pool) -> bool {
        match self {
            Caller::Control => true,
            Caller::Pool(own) => own == pool,
        }
    }

    /// The pool a create places its database in.
    fn create_pool(&self, options: &LifecycleOptions) -> Option<Pool> {
        match self {
            Caller::Control => options.pool.clone(),
            Caller::Pool(own) => Some(own.clone()),
        }
    }

    /// The principal a retry record is kept under.
    pub fn principal(&self, principal: &str) -> String {
        match self {
            Caller::Control => principal.to_owned(),
            Caller::Pool(pool) => format!("{pool}/{principal}"),
        }
    }
}

/// The database `name` binds, resolved from an adapter database id.
struct Resolved {
    db: Db,
    name: String,
    pool: Pool,
    tier: Tier,
    named: NamedRecord,
}

pub enum LifecycleRefusal {
    Gone(NameGone),
    Forbidden,
    Unavailable,
    NoDecision,
    ForkNeverAdmitted,
    AttachSelected,
    DiscardSelected,
    KeyConflict,
    Redirect(Option<NodeRef>),
    Unsupported(&'static str),
    Cut { db: Db, cut: TerminalCut, reason: serve::CutRefusal },
    Undone { db: Db, mark: crate::seam::RestoreMark },
    Suspension { pool: Pool, cell: Cell, refusal: SuspensionRefusal },
    Anomaly(Anomaly),
}

struct ForkPlacement {
    pool: Pool,
    tier: Tier,
    history: Uuid,
    binding: ForkName,
    attached_epoch: Option<u64>,
}

enum SuspensionState {
    Suspended(Suspension),
    Running(ScopeRef),
    Refused(SuspensionRefusal),
    Settling,
}

struct BirthReservation<'a> {
    database: Db,
    feed_key: &'a [u8],
    owner: &'a RetryId,
    request: &'a str,
    pool: Pool,
    tier: Tier,
}

enum ReservedBirth<'a> {
    Deployment { name: &'a str, history: Db, grants: &'a [String] },
    Fork(ForkSource),
}

/// Serves cell lifecycle requests through the placement nodes and owns their retry records.
pub struct CellLifecycle {
    registers: Registers,
    cell: Cell,
    retries: LifecycleRetries,
    acts: Arc<dyn Acts>,
    options: LifecycleOptions,
}

impl CellLifecycle {
    pub fn new(registers: Registers, cell: Cell, acts: Arc<dyn Acts>, options: LifecycleOptions, clock: &'static dyn HostClock) -> Self {
        let retry_pool = options.pool.clone().unwrap_or_else(|| Pool::new("control"));
        let retries = LifecycleRetries::new(registers.clone(), retry_pool, Arc::clone(&acts), options.retry_for, options.armed_by.clone(), clock);
        Self { registers, cell, retries, acts, options }
    }

    pub fn retry_pool(&self) -> &Pool { self.retries.pool() }

    pub(crate) async fn expire_retry(&self, marker: &crate::registers::due::DueMarker) -> Result<()> {
        self.retries.expire(marker).await
    }

    fn placement(&self, caller: &Caller) -> Option<(Pool, Tier)> {
        caller.create_pool(&self.options).map(|pool| (pool, self.options.tier))
    }

    async fn act(&self, pool: &Pool, db: Option<Db>, act: &Act) -> Result<Acted> {
        self.acts.act(pool, db, act).await
    }

    async fn name_database(&self, pool: &Pool, db: Db, name: &str) -> Result<()> {
        name_database(&self.registers, &self.cell, pool, db, name).await
    }

    async fn is_provisioned(&self, db: Db) -> Result<bool> {
        Ok(self.registers.shared().named_records().named(&self.cell, db).await?.is_some_and(|named| named.value.provisioned.is_some()))
    }

    async fn require_access(&self, db: Db, principal: &str) -> Result<std::result::Result<(), LifecycleRefusal>> {
        let access = self.registers.shared().named_records().binding(&self.cell, db).await?
            .and_then(|named| named.provisioned).map(|provisioned| provisioned.access);
        Ok(match access {
            Some(TenantAccess::Hidden) => Err(LifecycleRefusal::Gone(NameGone::Unknown)),
            Some(access) if !access.admits(Some(principal)) => Err(LifecycleRefusal::Forbidden),
            _ => Ok(()),
        })
    }

    async fn dropped(&self, pool: &Pool, db: Db, origin: &DropOrigin) -> Result<Option<DropRecord>> {
        self.registers.shared().quarantines().require_clear(&self.cell, db).await?;
        Ok(self.registers.shared().drops().dropped(pool, db).await?.filter(|record| record.origin == *origin))
    }

    async fn attach(
        &self, caller: &Caller, db: Db, id: &RetryId, name: &str, grants: &[String], committed: impl FnOnce(&str) -> bool,
    ) -> Result<std::result::Result<ForkPlacement, LifecycleRefusal>> {
        let binding = ForkName { name: name.to_owned(), principals: grant_principals(grants)? };
        let records = self.registers.shared().named_records();
        let Some(provisioned) = records.named(&self.cell, db).await?.and_then(|named| named.value.provisioned) else {
            return Ok(Err(LifecycleRefusal::ForkNeverAdmitted));
        };
        if !provisioned.owner.same_fork_reservation(id) || !provisioned.is_fork || !caller.admits(&provisioned.pool) {
            return Ok(Err(LifecycleRefusal::Forbidden));
        }
        let Provisioned { pool, tier, history, .. } = provisioned;
        let state = match records.fork_disposition(&pool, db).await? {
            Some(existing) => existing.value,
            None => {
                let admitted = match self.retries.fork_retry(id).await? {
                    ForkReceipt::Recorded(record) if record.value.fork.is_some() && record.value.request == provisioned.request => record.value.outcome,
                    _ => None,
                };
                if !admitted.as_deref().is_some_and(committed) {
                    return Ok(Err(LifecycleRefusal::ForkNeverAdmitted));
                }
                let claim = ForkDisposition::Attaching { binding: binding.clone() };
                match records.put_fork_disposition(&pool, db, None, &claim).await? {
                    PutOutcome::Applied(_) => claim,
                    PutOutcome::Conflict => match records.fork_disposition(&pool, db).await? {
                        Some(existing) => existing.value,
                        None => return Ok(Err(LifecycleRefusal::Unavailable)),
                    },
                }
            }
        };
        let attached_epoch = match state {
            ForkDisposition::Attaching { binding: prior } if prior == binding => None,
            ForkDisposition::Attached { binding: prior, writer_epoch } if prior == binding => Some(writer_epoch),
            ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => return Ok(Err(LifecycleRefusal::DiscardSelected)),
            ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => return Ok(Err(LifecycleRefusal::KeyConflict)),
        };
        Ok(Ok(ForkPlacement { pool, tier, history, binding, attached_epoch }))
    }

    async fn reserve_restore(&self, id: &RetryId, target: &Resolved, kept: Db, keep_as: &str) -> Result<bool> {
        let Some(mut provisioned) = target.named.provisioned.clone() else { return Ok(true); };
        provisioned.owner = id.clone();
        provisioned.history = kept.0;
        provisioned.is_fork = false;
        let birth = NamedRecord { provisioned: Some(provisioned), ..NamedRecord::new(keep_as) };
        let records = self.registers.shared().named_records();
        Ok(records.create_named(&self.cell, kept, &birth).await? != PutOutcome::Conflict
            || records.named(&self.cell, kept).await?.is_some_and(|record|
                record.value.name == birth.name && record.value.provisioned == birth.provisioned))
    }

    async fn replay_terminal(
        &self, caller: &Caller, db: Db, decision: TerminalDecision,
    ) -> Result<std::result::Result<Acted, LifecycleRefusal>> {
        let terminals = self.registers.shared().terminals();
        let kept = match terminals.terminal(&self.cell, db).await? {
            Some(kept) => kept,
            None => {
                let unresolved = self.resolve(caller, db).await?;
                match terminals.terminal(&self.cell, db).await? {
                    Some(kept) => kept,
                    None => return Ok(Err(unresolved.err().unwrap_or(LifecycleRefusal::NoDecision))),
                }
            }
        };
        if !caller.admits(&kept.value.pool) {
            return Ok(Err(LifecycleRefusal::Forbidden));
        }
        let act = Act::ReplayTerminal { name: kept.value.name, db, decision };
        Ok(Ok(self.acts.act(&kept.value.pool, Some(db), &act).await?))
    }

    async fn read_suspension(&self, db: Db, writer_epoch: u64) -> Result<SuspensionState> {
        let record = self.registers.shared().suspensions().suspension(&self.cell, db).await?.map(|record| record.value);
        let reference = ScopeRef { database_id: db, writer_epoch };
        Ok(match record {
            Some(SuspensionRecord::Suspended { suspension, .. }) if suspension.scope == reference => SuspensionState::Suspended(suspension),
            Some(record) if writer_epoch <= record.retired_through() => SuspensionState::Refused(SuspensionRefusal::Retired),
            Some(SuspensionRecord::Suspending { scope, .. }) if scope == reference => SuspensionState::Settling,
            Some(SuspensionRecord::Suspending { scope, .. }) => {
                SuspensionState::Refused(SuspensionRefusal::Suspended { scope, fence: None })
            }
            Some(SuspensionRecord::Suspended { suspension, .. }) => {
                SuspensionState::Refused(SuspensionRefusal::Suspended { scope: suspension.scope, fence: Some(suspension.fence) })
            }
            None | Some(SuspensionRecord::Resuming { .. } | SuspensionRecord::Resumed { .. }) => SuspensionState::Running(reference),
        })
    }

    async fn resolve(&self, caller: &Caller, db: Db) -> Result<std::result::Result<Resolved, LifecycleRefusal>> {
        let Some(named) = self.registers.shared().named_records().binding(&self.cell, db).await? else {
            return Ok(Err(LifecycleRefusal::Gone(NameGone::Unknown)));
        };
        let name = named.name.clone();
        let Some(route) = self.registers.routes().route(&self.cell, &name).await? else {
            return Ok(Err(LifecycleRefusal::Gone(NameGone::Dropped)));
        };
        if !caller.admits(&route.value.pool) { return Ok(Err(LifecycleRefusal::Forbidden)); }
        let state = self.registers.names().name(&route.value.pool, &name).await?.map(|observed| observed.value);
        if state.as_ref().and_then(NameRecord::serving) != Some(db) {
            return Ok(Err(LifecycleRefusal::Gone(name_gone(Some((db, &named)), state))));
        }
        Ok(Ok(Resolved { db, name, pool: route.value.pool, tier: route.value.tier, named }))
    }

    async fn answer(
        &self, pool: &Pool, name: &str, subject: Option<&Resolved>, acted: &Acted,
    ) -> Result<std::result::Result<Option<Db>, LifecycleRefusal>> {
        Ok(match acted.outcome.outcome()? {
            Outcome::Created { db } => Ok(Some(db)),
            Outcome::Done => Ok(None),
            Outcome::Writing { .. } => Err(LifecycleRefusal::Unavailable),
            Outcome::Redirect { writer } => Err(LifecycleRefusal::Redirect(self.acts.writer(pool, writer).await?)),
            Outcome::Elsewhere { pool } => Err(LifecycleRefusal::Gone(NameGone::Moved(pool.to_string()))),
            Outcome::Gone => {
                let state = self.registers.names().name(pool, name).await?.map(|observed| observed.value);
                Err(LifecycleRefusal::Gone(name_gone(subject.map(|target| (target.db, &target.named)), state)))
            }
        })
    }

    /// The database the deployment `name` binds, with its `named/` record written so the drop resolves it, or the one
    /// its `Dropped` record names; else the `Gone` to answer. A pool `caller` may not act for is `Forbidden`.
    async fn deployment_database(&self, caller: &Caller, name: &str) -> Result<std::result::Result<Db, LifecycleRefusal>> {
        crate::deployment_name::validate_deployment_name(name)?;
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else { return Ok(Err(LifecycleRefusal::Gone(NameGone::Unknown))) };
        let pool = route.value.pool;
        if !caller.admits(&pool) { return Ok(Err(LifecycleRefusal::Forbidden)) }
        Ok(match self.registers.names().name(&pool, name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => {
                name_database(&self.registers, &self.cell, &pool, db, name).await?;
                Ok(db)
            }
            Some(NameRecord::Dropped { db } | NameRecord::Retiring { db, .. }) => Ok(db),
            moved @ Some(NameRecord::Moved { .. }) => Err(LifecycleRefusal::Gone(name_gone(None, moved))),
            None => Err(LifecycleRefusal::Gone(NameGone::Unknown)),
        })
    }

    /// The pool the name `db`'s `named/` record names routes to.
    async fn routed_pool(&self, db: Db) -> Result<Option<Pool>> {
        let Some(named) = self.registers.shared().named_records().binding(&self.cell, db).await? else { return Ok(None) };
        Ok(self.registers.routes().route(&self.cell, &named.name).await?.map(|route| route.value.pool))
    }

    async fn reserve_birth(&self, birth: BirthReservation<'_>, kind: ReservedBirth<'_>) -> Result<()> {
        let BirthReservation { database, feed_key, owner, request, pool, tier } = birth;
        let (name, history, access, fork_source) = match kind {
            ReservedBirth::Deployment { name, history, grants } => {
                (name.to_owned(), history.0, TenantAccess::Granted { principals: grant_principals(grants)? }, None)
            }
            ReservedBirth::Fork(source) => (database.to_string(), database.0, TenantAccess::Hidden, Some(source)),
        };
        let provisioned = Provisioned { owner: owner.clone(), request: request.to_owned(), pool, tier, history, access, is_fork: fork_source.is_some() };
        self.reserve(database, &name, feed_key, provisioned, fork_source).await
    }

    async fn reserve(&self, db: Db, name: &str, requested_key: &[u8], provisioned: Provisioned, fork_source: Option<ForkSource>) -> Result<()> {
        let taken = || Anomaly::new(AnomalyCategory::Forbidden, CLAIMED_ID_TAKEN, "The database UUID has already been used");
        let records = self.registers.shared().named_records();
        let feed_key = rtdb_log::feed_key::at_birth(requested_key, db.0);
        let matches = |named: &NamedRecord| {
            named.feed_key == feed_key && named.fork_source == fork_source && named.provisioned.as_ref().is_some_and(|prior| {
                prior.request == provisioned.request && prior.pool == provisioned.pool
                    && (prior.owner == provisioned.owner || prior.is_fork && provisioned.is_fork && prior.owner.same_fork_reservation(&provisioned.owner))
            })
        };
        if let Some(existing) = records.named(&self.cell, db).await? {
            return if matches(&existing.value) { Ok(()) } else { Err(taken()) };
        }
        let check = self.acts.act(&provisioned.pool, Some(db), &Act::CheckUnclaimed { name: name.to_owned(), db }).await;
        if let Err(error) = check {
            let current = records.named(&self.cell, db).await?;
            return if current.is_some_and(|current| matches(&current.value)) {
                Ok(())
            } else {
                Err(error)
            };
        }
        let value = NamedRecord { provisioned: Some(provisioned.clone()), feed_key: feed_key.clone(), fork_source, ..NamedRecord::new(name) };
        match records.create_named(&self.cell, db, &value).await? {
            PutOutcome::Applied(_) => Ok(()),
            PutOutcome::Conflict => {
                if records.named(&self.cell, db).await?.is_some_and(|current| matches(&current.value)) {
                    Ok(())
                } else {
                    Err(taken())
                }
            }
        }
    }

}

fn grant_principals(principals: &[String]) -> Result<std::collections::BTreeSet<String>> {
    if principals.len() > 64 || principals.iter().any(|id| id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) || id == "*") {
        return Err(Anomaly::incorrect("rtdb.multi/provisioning-grants", "Provisioning grants name up to 64 exact principal IDs"));
    }
    Ok(principals.iter().cloned().collect())
}
