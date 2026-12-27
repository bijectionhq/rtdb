//! Where a reserved fork waits for its attach, and whose audience decides over a fork.

use rtdb_cell_registers::records::{ControlRecords, NamedRecord};
use rtdb_cell_registers::records::fork_step::{ForkAudience, OwnAudience, fork_audience, reservation_pool};
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_domain::tenant::TenantMember;
use rtdb_value::error::Result;

use super::{Db, HeadAccess, Pool};

impl HeadAccess {
    /// Locate a reservation before Attach publishes a route, or after a move.
    /// Only a reader of the exact source may discover it. A different child
    /// binding is indistinguishable from no reservation. The adapter checks
    /// the pool ceiling before releasing the answer.
    pub async fn fork_reservation_route(
        &self, source: rtdb_cell_registers::records::ForkSource, child: Db, feed_key: &[u8],
        member: Option<TenantMember<'_>>, may_read: impl FnOnce(Option<&str>, &[u8]) -> Result<bool>,
    ) -> Result<Option<(Pool, Vec<u8>, Option<String>)>> {
        let records = self.registers.control_records();
        let Some(parent) = records.binding(&self.cell, source.parent).await? else { return Ok(None) };
        let key = rtdb_log::feed_key::at_birth(&parent.birth.feed_key, source.parent.0);
        if !parent.access.admits(member) || !may_read(parent.birth.name.as_deref(), &key)? { return Ok(None); }
        let Some(record) = records.named(&self.cell, child).await? else { return Ok(None) };
        let pool = reservation_pool(
            record.value.fork_source == Some(source),
            record.value.feed_key == rtdb_log::feed_key::at_birth(feed_key, child.0),
            record.value.fork_reservation_pool,
        );
        Ok(pool.map(|pool| (pool, key, parent.birth.name)))
    }

    /// Whether the audience that decides over a fork admits `member` ([`fork_audience`]). `own` is the audience that the fork
    /// was given, and `birth` its birth record.
    pub(super) async fn fork_admits(
        &self, records: &ControlRecords, own: &AttachmentAccess, birth: &NamedRecord, member: Option<TenantMember<'_>>,
    ) -> Result<bool> {
        let own = if own.is_hidden() {
            OwnAudience::Closed
        } else if own.admits(member) {
            OwnAudience::Admits
        } else {
            OwnAudience::Refuses
        };
        match (fork_audience(own, birth.fork_reservation_pool.is_some()), &birth.fork_source) {
            (ForkAudience::Admits, _) => Ok(true),
            (ForkAudience::AsksParent, Some(source)) => {
                Ok(records.binding(&self.cell, source.parent).await?.is_some_and(|parent| parent.access.admits(member)))
            }
            (ForkAudience::AsksParent, None) | (ForkAudience::Refuses, _) => Ok(false),
        }
    }
}
