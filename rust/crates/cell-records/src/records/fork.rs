//! Fork attachment and discard state transitions.

use super::*;

/// The reserved fork's parent, cut, optional filter and birth feed key checked by `DiscardFork`
/// against the reservation before retiring or dropping the child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkDiscardTarget {
    pub parent: Db,
    pub cut: rtdb_value::coord::TerminalCut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<rtdb_history::fork_filter::ForkFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feed_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkDiscard {
    pub reservation: [u8; 32],
    pub decision: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiscardedBirth {
    Sealed(Vec<u8>),
    EndedBeforeSeal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkDiscardFence {
    Unborn(Vec<u8>),
    Born { head_version: u64, position: u64, unreadable_by_micros: i64, birth: DiscardedBirth },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ForkDisposition {
    Attaching { binding: ForkPublication },
    Attached { binding: ForkPublication, pool: Pool, writer_epoch: u64 },
    /// The expiry owner won the reservation. Head retirement is still a separate step.
    Expired,
    Discarding { order: ForkDiscard, target: ForkDiscardTarget },
    Discarded { order: ForkDiscard, target: ForkDiscardTarget, fence: ForkDiscardFence },
}

impl ControlRecords {
    pub fn fork_dispositions(&self) -> Register<ForkDisposition> { self.store.family(ControlFamily::ForkDisposition.declaration()) }

    pub fn fork_disposition_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::ForkDisposition.key(pool.as_str(), &[&db.to_string()])
    }

    pub async fn fork_disposition(&self, pool: &Pool, db: Db) -> Result<Option<Tagged<ForkDisposition>>> {
        self.fork_dispositions().read(&self.fork_disposition_key(pool, db)?).await
    }

    pub async fn put_fork_disposition(
        &self,
        pool: &Pool,
        db: Db,
        prior: Option<&Tag>,
        disposition: &ForkDisposition,
    ) -> Result<CasOutcome> {
        self.fork_dispositions().cas(&self.fork_disposition_key(pool, db)?, prior, disposition).await
    }

    /// Forgets the attach of `db`, a fork that ended. An attach that never published holds a placement and maybe a name,
    /// and its caller may never ask again. Both are given up first, so a disposal that stops here does it again.
    pub async fn forget_attached_fork(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        if let Some(record) = self.fork_disposition(pool, db).await?
            && matches!(record.value, ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. })
        {
            if let ForkDisposition::Attaching { binding } = &record.value {
                self.release_fork_placement(cell, db, binding.name.as_deref()).await?;
            }
            self.fork_dispositions()
                .delete_tagged(&self.fork_disposition_key(pool, db)?, &record.tag)
                .await?;
        }
        Ok(())
    }
}
