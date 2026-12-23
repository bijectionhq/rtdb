//! Whether a reserved fork can still be attached, for a reader of the fork.

use rtdb_cell_records::records::attach_told;
use rtdb_cell_records::records::fork_step::{AttachHead, AttachTold};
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
        let own = records.ended_audience(&self.cell, db).await?;
        let admitted = match (own, &birth.fork_source) {
            (Some(own), _) if !own.is_hidden() => own.admits(member),
            (Some(_), Some(source)) if birth.fork_reservation_pool.is_some() =>
                records.binding(&self.cell, source.parent).await?.is_some_and(|parent| parent.access.admits(member)),
            _ => false,
        };
        if !admitted { return Ok(ForkAttachable::Unknown); }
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
