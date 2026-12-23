//! The head of a database that may have ended, read through the pool that the head names.

use logkeeper_contract::{Head, Refusal, Versioned};
use rtdb_cell_records::records::{ControlRecords, NamedRecord};
use rtdb_value::error::Result;

use super::{Db, HeadAccess, Pool, keeper_refusal};

/// What stands under the head of a database.
pub(super) enum OwnHead {
    Absent,
    /// The id was retired before any birth.
    Unborn,
    Settled(Box<SettledHead>),
}

/// A checked head and the pool that holds it.
pub(super) struct SettledHead {
    pub(super) pool: Pool,
    pub(super) head: Versioned<Head>,
}

/// The pool to read the head of a database through.
pub(super) enum ReadThrough {
    /// The route names it.
    Route(Pool),
    /// The database has no route. A lost one has none once its name passed on. The pool is one of the same storage domain,
    /// and the head says which one holds it.
    Domain(Pool),
}

impl ReadThrough {
    pub(super) fn pool(&self) -> &Pool {
        match self { Self::Route(pool) | Self::Domain(pool) => pool }
    }
}

impl HeadAccess {
    /// `None` where no record names a pool of the storage domain of `db`.
    pub(super) async fn read_through(&self, records: &ControlRecords, db: Db, birth: &NamedRecord) -> Result<Option<ReadThrough>> {
        if let Some(route) = records.read_route(&self.cell, db).await? { return Ok(Some(ReadThrough::Route(route.value.pool))); }
        let reserved = birth.fork_reservation_pool.clone().or_else(|| birth.provisioned.as_ref().map(|reserved| reserved.pool.clone()));
        if let Some(pool) = reserved { return Ok(Some(ReadThrough::Domain(pool))); }
        let Some(loss) = records.loss_record(&self.cell, db).await? else { return Ok(None) };
        // A successor starts in the pool of the database that it continues, and a move stays in the storage domain.
        let heir = match records.read_route(&self.cell, loss.successor).await? {
            Some(route) => Some(route.value.pool),
            None => records.ended(&self.cell, loss.successor).await?.and_then(|ended| ended.access).map(|access| access.pool),
        };
        Ok(heir.map(ReadThrough::Domain))
    }

    /// The head of `db`. Its key names the storage domain and no pool, so a read through any pool of the domain finds it, and
    /// it is checked under the pool that it names.
    pub(super) async fn own_head(&self, db: Db, through: &Pool) -> Result<OwnHead> {
        let mut pool = through.clone();
        for _ in 0..2 {
            let log = self.logs.of(&pool).await?.database(db.0);
            let head = match log.head().await {
                Ok(head) => head,
                Err(Refusal::NotFound) => return Ok(OwnHead::Absent),
                Err(Refusal::RetiredUnborn { .. }) => return Ok(OwnHead::Unborn),
                Err(error) => return Err(keeper_refusal(error)),
            };
            if head.pool == log.db.pool {
                log.check_head(&head.value).map_err(keeper_refusal)?;
                return Ok(OwnHead::Settled(Box::new(SettledHead { pool, head })));
            }
            pool = Pool::new(head.pool.name.as_str());
        }
        // The database moved between the two reads.
        Err(keeper_refusal(Refusal::Busy))
    }
}
