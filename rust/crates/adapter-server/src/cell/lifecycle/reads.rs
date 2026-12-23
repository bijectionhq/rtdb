//! The lifecycle calls that order nothing: ReadSuspension, ListForks and ReadLossHolds.
//!
//! A call here holds [`DeskReads`] and never the desk, so it cannot give an order. The node that answers may still end a
//! restore that another caller left pending.

use std::sync::Arc;

use logkeeper_contract::effects::WallClock;
use rtdb_cell::lifecycle::desk::{CallerScope, DeskReads};
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::records::{DatabaseBinding, DatabaseEnd, Db, NamedRecord, Pool, ScopeRef};
use rtdb_cell_records::standing::{Standing, TerminalDecision};
use rtdb_domain::tenant::TenantSelector;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_value::error::{Anomaly, Result};

use super::hosted::{render_fork, render_growth, render_standing_read, told_end, wire};
use super::reach_step::{Born, Wants, reaches};
use super::{Verb, admit};
use crate::protocol::decode::cell::{DecodedListForks, DecodedReadSuspension};
use crate::protocol::proto::refusal::{GoneCause, Reason};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone, lifecycle::{refusal, unavailable}};

/// The reads of a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycleReads {
    pub(super) reads: Arc<LifecycleReads>,
    pub(super) caller: CallerScope,
    pub(super) capability: Option<AdmittedCapability>,
    pub(super) creator: TenantSelector,
    pub(super) wall: Arc<dyn WallClock>,
}

impl BoundLifecycleReads {
    pub async fn read_suspension(&self, request: DecodedReadSuspension) -> Reply<SuspensionRead> {
        admit(Verb::ReadSuspension, self.capability.as_ref(), self.wall.as_ref())?;
        self.reads.read_suspension(&self.caller, self.capability.as_ref(), Some(&self.creator), request.0).await
    }

    pub async fn list_forks(&self, request: DecodedListForks) -> Reply<proto::ForksPage> {
        admit(Verb::ListForks, self.capability.as_ref(), self.wall.as_ref())?;
        self.reads.list_forks(&self.caller, self.capability.as_ref(), Some(&self.creator), request.scope, request.after).await
    }
}

/// Whether the fork was given to somebody: only Attach records an audience for it.
fn attached(binding: &DatabaseBinding) -> bool { !matches!(binding.access, rtdb_database::serving::AttachmentAccess::Closed) }

/// Whether the caller reaches `database` for what it `wants`, by the `binding` of its birth. Its `actor` is compared with the
/// audience, and its grant with the id and the birth key, never with a name.
pub(super) fn reaches_born(
    capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db,
    binding: Option<&DatabaseBinding>, wants: Wants,
) -> bool {
    let member = capability.and_then(|capability| actor.and_then(|actor| actor.member_in(capability.cell())));
    let born = binding.map(|binding| Born {
        admits: member.is_some_and(|member| binding.access.admits(Some(member))),
        covers: capability.is_some_and(|capability| capability.covers_database(database.0.into_bytes(), &binding.birth.feed_key)),
        attached: attached(binding),
    });
    reaches(capability.is_some(), born, wants)
}

/// What the lifecycle calls learn of a database of this pool before they answer or order anything.
pub(super) struct LifecycleReads {
    pub(super) desk: DeskReads,
    pub(super) pool: Pool,
}

impl LifecycleReads {
    pub(super) fn new(desk: DeskReads, pool: Pool) -> Self { Self { desk, pool } }

    /// The name under which the cell judges a call about `db`: the one of its birth record, or its id without one.
    pub(super) async fn resolve_name_for_db(&self, db: Db) -> Result<DatabaseName> {
        if let Some(binding) = self.desk.records().binding(self.desk.cell(), db).await?
            && let Some(name) = binding.birth.name.as_deref()
        {
            return DatabaseName::parse(name);
        }
        DatabaseName::parse(&db.to_string())
    }

    /// The answer about a database that no name serves, by the rule of the cell ([`gone_answer`]). `tells` says whether
    /// the caller may learn from the birth record that it stands. To anybody else it is absent.
    pub(super) async fn unserved(&self, db: Db, head: HeadSeen, tells: impl FnOnce(&NamedRecord) -> bool) -> Reason {
        let stands = match self.desk.records().binding(self.desk.cell(), db).await {
            Ok(binding) => binding.is_some_and(|binding| tells(&binding.birth)),
            Err(error) => return refusal(&error),
        };
        match gone_answer(head, false, stands) {
            GoneAnswer::Gone => gone(GoneCause::Unspecified),
            GoneAnswer::Moved | GoneAnswer::UnderWay => unavailable(),
        }
    }

    /// Refuses a hosted caller that does not reach `database`, before anything of the database is read or changed. The
    /// refusal is the same for another tenant's database, one outside the grant, an unattached one, an unknown one and one
    /// whose disposal deleted its birth record. The configured operator presents no capability and belongs to no audience.
    pub(super) async fn require_reach(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, database: Db,
    ) -> Reply<()> {
        if capability.is_none() { return Ok(()); }
        let binding = self.desk.records().binding(self.desk.cell(), database).await.map_err(|error| refusal(&error))?;
        if !reaches_born(capability, actor, database, binding.as_ref(), Wants::Order) { return Err(Reason::Forbidden(Empty {})); }
        Ok(())
    }

    /// What a reader of `db` is told of the `decision` that ended it. A lost database lives on in its successor, so it is
    /// never told as ended.
    pub(super) async fn decided_end(&self, db: Db, decision: &TerminalDecision) -> Reason {
        let loss = match decision {
            TerminalDecision::Lost { .. } => match self.desk.records().loss_record(self.desk.cell(), db).await {
                Ok(loss) => loss,
                Err(error) => return refusal(&error),
            },
            TerminalDecision::Dropped { .. } | TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. } => None,
        };
        told_end(db, &DatabaseEnd::decided(decision, loss))
    }

    /// One page of the forks of the database in `scope`. A fork that nobody was given yet is named, because it holds data of
    /// this database. One in an audience that the caller is not in is only counted, also where its birth record is gone.
    pub(super) async fn list_forks(
        &self, caller: &CallerScope, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>,
        scope: ScopeRef, mut after: Option<Db>,
    ) -> Reply<proto::ForksPage> {
        use proto::forks_page::More;

        self.require_reach(capability, actor, scope.database_id).await?;
        let fault = |error: Anomaly| refusal(&error);
        let name = self.resolve_name_for_db(scope.database_id).await.map_err(fault)?;
        let mut page = proto::ForksPage::default();
        // Those behind the last one named. The next page counts them, because its cursor is an id that the caller was told.
        let mut trailing = 0;
        loop {
            let Some(view) = self.desk.forks(caller, name.clone(), &self.pool, scope.database_id, after).await.map_err(fault)? else {
                return Err(self.unserved(scope.database_id, HeadSeen::Absent, |_| true).await);
            };
            let more = render_growth(scope, &view, &self.pool, self.desk.cell()).unwrap_or_else(|error| Err(refusal(&error)))?;
            if page.more.is_none() || matches!(more, More::Open(_)) { page.more = Some(more); }
            if let Standing::Ended(TerminalDecision::Lost { successor, .. }) = &view.head.standing {
                page.successor = wire(Db(*successor));
            }
            for fork in &view.forks {
                let binding = self.desk.records().binding(self.desk.cell(), fork.child).await.map_err(fault)?;
                if !reaches_born(capability, actor, fork.child, binding.as_ref(), Wants::ForkName) {
                    trailing += 1;
                    continue;
                }
                page.withheld += std::mem::take(&mut trailing);
                page.forks.push(render_fork(fork, binding.as_ref().is_some_and(attached)));
            }
            let Some(next) = view.next else {
                page.withheld += trailing;
                return Ok(page);
            };
            if let Some(last) = page.forks.last() {
                page.next = last.database_id.clone();
                return Ok(page);
            }
            after = Some(next);
        }
    }

    async fn read_suspension(
        &self, caller: &CallerScope, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, scope: ScopeRef,
    ) -> Reply<SuspensionRead> {
        self.require_reach(capability, actor, scope.database_id).await?;
        let name = self.resolve_name_for_db(scope.database_id).await.map_err(|error| refusal(&error))?;
        let head = self.desk.suspension(caller, name, &self.pool, scope.database_id).await.map_err(|error| refusal(&error))?;
        match head {
            None => Err(self.unserved(scope.database_id, HeadSeen::Absent, |_| true).await),
            Some(view) => match &view.standing {
                Standing::Ended(decision) => Err(self.decided_end(scope.database_id, decision).await),
                Standing::Live { .. } => render_standing_read(scope, view.writer_epoch, &view.standing, &self.pool, self.desk.cell())
                    .unwrap_or_else(|error| Err(refusal(&error))),
            },
        }
    }
}
