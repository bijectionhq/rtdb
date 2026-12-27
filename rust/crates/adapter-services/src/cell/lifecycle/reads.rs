//! Read the current suspension without ordering a lifecycle change.
//!
//! A call here holds [`DeskReads`] and never the desk, so it cannot give an order. The node that answers may still end a
//! restore that another caller left pending.

use std::sync::Arc;

use bijection_effects::WallClock;
use rtdb_cell::lifecycle::desk::{CallerScope, DeskReads};
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_registers::records::{DatabaseBinding, DatabaseEnd, Db, NamedRecord, Pool, ScopeRef};
use rtdb_cell_registers::standing::{Standing, TerminalDecision};
use rtdb_domain::tenant::PrincipalIdentity;
use rtdb_log::physical::Replication;
use rtdb_trust::trust_roots::DatabaseSession;
use rtdb_value::error::{Anomaly, Result};

use super::hosted::{render_standing_read, told_end, wire};
use super::reach_step::{Born, Wants, reaches};
use super::{Verb, admit};
use crate::protocol::decode::cell::{DecodedReadSuspension};
use crate::protocol::proto::{Reason, refusal::{GoneCause}};
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone, lifecycle::{refusal, unavailable}};

/// The reads of a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycleReads {
    pub(super) reads: Arc<LifecycleReads>,
    pub(super) caller: CallerScope,
    pub(super) capability: Option<DatabaseSession>,
    pub(super) creator: PrincipalIdentity,
    pub(super) wall: Arc<dyn WallClock>,
    pub(super) frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
}

impl BoundLifecycleReads {
    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts { self.frame_facts }

    pub async fn read_suspension(&self, request: DecodedReadSuspension) -> Reply<SuspensionRead> {
        admit(Verb::ReadSuspension, self.capability.as_ref(), self.wall.as_ref())?;
        self.reads.read_suspension(&self.caller, self.capability.as_ref(), Some(&self.creator), request.0).await
    }

}

/// Whether the fork was given to somebody: only Attach records an audience for it.
fn attached(binding: &DatabaseBinding) -> bool { !matches!(binding.access, rtdb_history::attachment::access::AttachmentAccess::Closed) }

/// Whether the caller reaches `database` for what it `wants`, by the `binding` of its birth. Its `actor` is compared with the
/// audience, and its grant with the id and the birth key, never with a name.
pub(super) fn reaches_born(
    capability: Option<&DatabaseSession>, actor: Option<&PrincipalIdentity>, database: Db,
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
        &self, capability: Option<&DatabaseSession>, actor: Option<&PrincipalIdentity>, database: Db,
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
            TerminalDecision::Dropped { .. } | TerminalDecision::Sealed { .. } => None,
        };
        told_end(db, &DatabaseEnd::decided(decision, loss))
    }

    async fn read_suspension(
        &self, caller: &CallerScope, capability: Option<&DatabaseSession>, actor: Option<&PrincipalIdentity>, scope: ScopeRef,
    ) -> Reply<SuspensionRead> {
        self.require_reach(capability, actor, scope.database_id).await?;
        let head = self.desk.suspension(caller, &self.pool, scope.database_id).await.map_err(|error| refusal(&error))?;
        match head {
            None => Err(self.unserved(scope.database_id, HeadSeen::Absent, |_| true).await),
            Some(seen) => match &seen.view().standing {
                Standing::Ended(decision) => Err(self.decided_end(scope.database_id, decision).await),
                Standing::Live { .. } => render_standing_read(scope, &seen, &self.pool, self.desk.cell(), self.replication)
                    .unwrap_or_else(|error| Err(refusal(&error))),
            },
        }
    }
}

