//! Birth authority and terminal decisions read by the lifecycle service.

use rtdb_cell::lifecycle::desk::DeskReads;
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_registers::records::{DatabaseBinding, Db, NamedRecord};
use rtdb_domain::tenant::PrincipalIdentity;
use rtdb_trust::trust_roots::DatabaseSession;

use super::reach_step::{Born, Wants, reaches};
use crate::protocol::proto::{Reason, refusal::GoneCause};
use crate::protocol::proto::Empty;
use crate::protocol::{Outcome as Reply, gone, lifecycle::{refusal, unavailable}};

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
}

impl LifecycleReads {
    pub(super) fn new(desk: DeskReads) -> Self { Self { desk } }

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
}

