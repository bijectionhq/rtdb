//! Whether a reserved fork can still be attached, for a reader of the fork.

use rtdb_cell_records::records::{ControlRecords, NamedRecord, attach_told};
use rtdb_cell_records::records::fork_step::{
    AttachHead, AttachTold, ForkAudience, OwnAudience, fork_audience, reservation_pool,
};
use rtdb_database::serving::AttachmentAccess;
use rtdb_domain::tenant::TenantMember;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{Db, HeadAccess, Pool, ended::{OwnHead, ReadThrough}};
use logkeeper_contract::Head;

/// The answer to the question whether a fork can still be attached.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForkAttachable {
    /// The caller may not hear of the database, or none was ever born under the id.
    Unknown,
    /// The database is no fork that was reserved for an attach.
    NotReserved { pool: Pool, birth_key: Vec<u8> },
    Told { pool: Pool, birth_key: Vec<u8>, told: AttachTold },
}

impl HeadAccess {
    /// Locate a reservation before Attach publishes a route, or after a move.
    /// Only a reader of the exact source may discover it. A different child
    /// binding is indistinguishable from no reservation. The adapter checks
    /// the pool ceiling before releasing the answer.
    pub async fn fork_reservation_route(
        &self, source: rtdb_cell_records::records::ForkSource, child: Db, feed_key: &[u8],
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

    /// Whether `database` can still be attached, by the rule that an attach follows. It writes nothing and reserves nothing.
    ///
    /// The audience of the fork decides who hears it, and that of its parent before the fork has one. The grant `covers` the
    /// pool and the birth key as for any read. Once disposal has deleted the birth record, the caller names the key
    /// (`named_key`), and hears of the end where [`Self::told_end`] tells it.
    pub async fn fork_attachable(
        &self, database: Uuid, member: Option<TenantMember<'_>>, covers: impl Fn(&Pool, &[u8]) -> Result<bool>, named_key: &[u8],
    ) -> Result<ForkAttachable> {
        let db = Db(database);
        let records = self.registers.control_records();
        let Some(birth) = records.named(&self.cell, db).await?.map(|birth| birth.value) else {
            if self.told_end(database, member, covers, Some(named_key)).await?.is_none() { return Ok(ForkAttachable::Unknown); }
            let kept = records.ended(&self.cell, db).await?.and_then(|ended| ended.access);
            return Ok(kept.map_or(ForkAttachable::Unknown, |access| ForkAttachable::Told {
                pool: access.pool, birth_key: named_key.to_vec(), told: AttachTold::Ended,
            }));
        };
        // Read before the head: a fork that is attached or given up after this was still open when it was read.
        let disposition = match &birth.fork_reservation_pool {
            Some(pool) => records.fork_disposition(pool, db).await?.map(|disposition| disposition.value),
            None => None,
        };
        let Some(own) = records.ended_audience(&self.cell, db).await? else { return Ok(ForkAttachable::Unknown) };
        if !self.fork_admits(&records, &own, &birth, member).await? { return Ok(ForkAttachable::Unknown); }
        let Some(through) = self.read_through(&records, db, &birth).await? else { return Ok(ForkAttachable::Unknown) };
        let birth_key = rtdb_log::feed_key::at_birth(&birth.feed_key, database);
        if matches!(&through, ReadThrough::Route(pool) if !covers(pool, &birth_key)?) { return Ok(ForkAttachable::Unknown); }
        let own_head = match self.own_head(db, through.pool()).await {
            Ok(own_head) => own_head,
            // Only a caller whose grant covers the fork hears that its head could not be read.
            Err(error) => return if covers(through.pool(), &birth_key)? { Err(error) } else { Ok(ForkAttachable::Unknown) },
        };
        let (pool, head) = match own_head {
            OwnHead::Absent => (through.pool().clone(), AttachHead::Missing),
            OwnHead::Unborn => (through.pool().clone(), AttachHead::Ended),
            OwnHead::Settled(settled) => {
                let head = if matches!(settled.head.value, Head::End { .. }) { AttachHead::Ended } else { AttachHead::Lives };
                (settled.pool, head)
            }
        };
        if !covers(&pool, &birth_key)? { return Ok(ForkAttachable::Unknown); }
        if birth.fork_reservation_pool.is_none() { return Ok(ForkAttachable::NotReserved { pool, birth_key }); }
        Ok(ForkAttachable::Told { pool, birth_key, told: attach_told(disposition.as_ref(), head) })
    }
}
