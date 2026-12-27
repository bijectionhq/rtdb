//! The lifecycle calls that order nothing: ReadSuspension, ListForks and ReadLossHolds.
//!
//! A call here holds [`DeskReads`] and never the desk, so it cannot give an order. The node that answers may still end a
//! restore that another caller left pending.

use std::sync::Arc;

use bijection_effects::WallClock;
use rtdb_cell::lifecycle::desk::{CallerScope, DeskReads, ForkEntry, ForksView};
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_records::records::{DatabaseBinding, DatabaseEnd, Db, NamedRecord, Pool, ScopeRef};
use rtdb_cell_records::standing::{Standing, TerminalDecision};
use rtdb_domain::tenant::TenantSelector;
use rtdb_log::physical::Replication;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_value::error::{Anomaly, Result};

use super::hosted::{render_fork, render_growth, render_standing_read, told_end, wire};
use super::reach_step::{Born, Wants, reaches};
use super::{Verb, admit};
use crate::protocol::decode::cell::{DecodedListForks, DecodedReadSuspension};
use crate::protocol::proto::refusal::{GoneCause, Reason};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone, lifecycle::{refusal, unavailable}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_page_step;

/// The reads of a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycleReads {
    pub(super) reads: Arc<LifecycleReads>,
    pub(super) caller: CallerScope,
    pub(super) capability: Option<AdmittedCapability>,
    pub(super) creator: TenantSelector,
    pub(super) wall: Arc<dyn WallClock>,
    pub(super) frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
}

impl BoundLifecycleReads {
    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts { self.frame_facts }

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

/// The forks that a page counts and does not name.
#[derive(Default)]
struct Passed {
    /// Those before the last fork named.
    named_over: u64,
    /// Those behind it. The next page counts them, because its cursor is an id that the caller was told.
    trailing: u64,
}

/// What the lifecycle calls learn of a database of this pool before they answer or order anything.
pub(super) struct LifecycleReads {
    pub(super) desk: DeskReads,
    pub(super) pool: Pool,
    replication: Replication,
}

impl LifecycleReads {
    pub(super) fn new(desk: DeskReads, pool: Pool, replication: Replication) -> Self { Self { desk, pool, replication } }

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
        self.require_reach(capability, actor, scope.database_id).await?;
        let fault = |error: Anomaly| refusal(&error);
        let mut page = proto::ForksPage::default();
        let mut passed = Passed::default();
        loop {
            let Some(view) = self.desk.forks(caller, &self.pool, scope.database_id, after).await.map_err(fault)? else {
                return Err(self.unserved(scope.database_id, HeadSeen::Absent, |_| true).await);
            };
            self.tell_parent(scope, &view, &mut page)?;
            passed = self.name_forks(capability, actor, &view.forks, &mut page, passed).await?;
            let Some((withheld, cursor)) = fork_page_step::finish_page(
                view.next.is_some(), page.forks.last(), passed.named_over, passed.trailing,
            ) else {
                after = view.next;
                continue;
            };
            page.withheld = Some(withheld);
            if let Some(last) = cursor { page.next = last.database_id.clone(); }
            return Ok(page);
        }
    }

    /// Puts into `page` what `view` says of the parent itself.
    fn tell_parent(&self, scope: ScopeRef, view: &ForksView, page: &mut proto::ForksPage) -> Reply<()> {
        let more = render_growth(scope, view, &self.pool, self.desk.cell(), self.replication).map_err(|error| refusal(&error))??;
        if fork_page_step::takes_more(page.more.is_some(), matches!(more, proto::forks_page::More::Open(_))) { page.more = Some(more); }
        if let Standing::Ended(TerminalDecision::Lost { successor, .. }) = &view.head.standing {
            page.successor = wire(Db(*successor));
        }
        Ok(())
    }

    /// Names in `page` those of `forks` that the caller may see named, and counts the others.
    async fn name_forks(
        &self, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, forks: &[ForkEntry],
        page: &mut proto::ForksPage, Passed { mut named_over, mut trailing }: Passed,
    ) -> Reply<Passed> {
        for fork in forks {
            let binding = self.desk.records().binding(self.desk.cell(), fork.child).await.map_err(|error| refusal(&error))?;
            let named = reaches_born(capability, actor, fork.child, binding.as_ref(), Wants::ForkName);
            (named_over, trailing) = fork_page_step::count_fork(named_over, trailing, named);
            if named {
                page.forks.push(render_fork(fork, binding.as_ref().is_some_and(attached)));
            }
        }
        Ok(Passed { named_over, trailing })
    }

    async fn read_suspension(
        &self, caller: &CallerScope, capability: Option<&AdmittedCapability>, actor: Option<&TenantSelector>, scope: ScopeRef,
    ) -> Reply<SuspensionRead> {
        self.require_reach(capability, actor, scope.database_id).await?;
        let head = self.desk.suspension(caller, &self.pool, scope.database_id).await.map_err(|error| refusal(&error))?;
        match head {
            None => Err(self.unserved(scope.database_id, HeadSeen::Absent, |_| true).await),
            Some(view) => match &view.standing {
                Standing::Ended(decision) => Err(self.decided_end(scope.database_id, decision).await),
                Standing::Live { .. } => render_standing_read(scope, view.writer_epoch, &view.standing, &self.pool, self.desk.cell(), self.replication)
                    .unwrap_or_else(|error| Err(refusal(&error))),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fork_page_step::{count_fork, finish_page};

    #[test]
    fn a_later_visible_child_charges_the_hidden_suffix_once() {
        let (prefix, suffix) = count_fork(2, 1, false);
        assert_eq!(finish_page(true, Some(7), prefix, suffix), Some((2, Some(7))));
        let (prefix, suffix) = count_fork(prefix, suffix, true);
        assert_eq!(finish_page(true, Some(9), prefix, suffix), Some((4, Some(9))));
        assert_eq!(count_fork(0, u64::MAX, false), (0, u64::MAX));
    }

    #[test]
    fn a_fork_cursor_counts_only_the_hidden_prefix_before_its_last_visible_name() {
        assert_eq!(finish_page(true, None::<u8>, 0, 3), None);
        assert_eq!(finish_page(true, Some(7), 2, 3), Some((2, Some(7))));
        assert_eq!(finish_page(false, Some(7), 2, 3), Some((5, None)));
        assert_eq!(finish_page(false, None::<u8>, 0, 3), Some((3, None)));
        assert_eq!(finish_page(false, None::<u8>, u64::MAX, 1), Some((u64::MAX, None)));
    }
}
