//! Fork attachment and discard state transitions.

use super::{*, fork_step::{Phase, may_follow}};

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
    /// An attach chose what it publishes and asks for the name. Nothing of the fork has moved, so the fork's expiry still ends it.
    Claimed { binding: ForkPublication },
    /// The attach holds the name and goes on to its end ([`ControlRecords::name_attach`]).
    Attaching { binding: ForkPublication },
    Attached { binding: ForkPublication, pool: Pool, writer_epoch: u64 },
    /// The expiry owner won the reservation. Head retirement is still a separate step.
    Expired,
    Discarding { order: ForkDiscard, target: ForkDiscardTarget },
    Discarded { order: ForkDiscard, target: ForkDiscardTarget, fence: ForkDiscardFence },
}

impl ForkDisposition {
    fn phase(&self) -> Phase {
        match self {
            Self::Claimed { .. } => Phase::Claimed,
            Self::Attaching { .. } => Phase::Attaching,
            Self::Attached { .. } => Phase::Attached,
            Self::Expired => Phase::Expired,
            Self::Discarding { .. } => Phase::Discarding,
            Self::Discarded { .. } => Phase::Discarded,
        }
    }

    /// The publication that an attach claimed.
    pub fn binding(&self) -> Option<&ForkPublication> {
        match self {
            Self::Claimed { binding } | Self::Attaching { binding } | Self::Attached { binding, .. } => Some(binding),
            Self::Expired | Self::Discarding { .. } | Self::Discarded { .. } => None,
        }
    }

    /// Whether `next` repeats this claim.
    fn keeps(&self, next: &Self) -> bool {
        match (self, next) {
            (Self::Claimed { binding }, Self::Attaching { binding: named }) => binding == named,
            (Self::Attaching { binding }, Self::Attached { binding: published, .. }) => binding == published,
            (Self::Discarding { order, target }, Self::Discarded { order: ended, target: named, .. }) =>
                order == ended && target == named,
            _ => false,
        }
    }
}

impl ControlRecords {
    pub fn fork_dispositions(&self) -> Register<ForkDisposition> { self.store.family(ControlFamily::ForkDisposition.declaration()) }

    pub fn fork_disposition_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::ForkDisposition.key(pool.as_str(), &[&db.to_string()])
    }

    pub async fn fork_disposition(&self, pool: &Pool, db: Db) -> Result<Option<Tagged<ForkDisposition>>> {
        self.fork_dispositions().read(&self.fork_disposition_key(pool, db)?).await
    }

    /// Claims a disposition for `db`, or completes the claim `prior` with the same binding or discard ([`may_follow`]).
    pub async fn put_fork_disposition(
        &self,
        pool: &Pool,
        db: Db,
        prior: Option<&Tagged<ForkDisposition>>,
        disposition: &ForkDisposition,
    ) -> Result<CasOutcome> {
        let keeps = prior.is_some_and(|prior| prior.value.keeps(disposition));
        if !may_follow(prior.map(|prior| prior.value.phase()), disposition.phase(), keeps) {
            return Err(Anomaly::from_code(crate::errors::STANDING_STEP,
                format!("{db}'s fork disposition is written once and only its own claim completes it")));
        }
        self.fork_dispositions().cas(&self.fork_disposition_key(pool, db)?, prior.map(|prior| &prior.tag), disposition).await
    }

    /// Takes the name of the claimed attach `claimed` of `db`, and only then lets the attach go on: a name that another
    /// database holds would stop it after its pool was reserved. Such a name ends the claim instead, the fork is as it was
    /// prepared, and the caller learns which name. The register decides between this, the fork's expiry and a second caller,
    /// so a refusal is only answered by the call that ended the claim. A name taken for an attach that did not go on stays
    /// with the fork, whose disposal finds it by its name index.
    pub async fn name_attach(&self, cell: &Cell, pool: &Pool, db: Db, claimed: &Tagged<ForkDisposition>) -> Result<CasOutcome> {
        let ForkDisposition::Claimed { binding } = &claimed.value else {
            return Err(Anomaly::from_code(crate::errors::STANDING_STEP, format!("{db}'s attach has no open claim")));
        };
        if let Some(name) = binding.name.as_deref() {
            self.index_name(cell, db, &binding.placement, name).await?;
            if let Err(error) = self.reserve_create_name(cell, &binding.placement, name, db).await {
                if error.code == crate::errors::NAME_TAKEN
                    && self.fork_dispositions().delete_tagged(&self.fork_disposition_key(pool, db)?, &claimed.tag).await?
                        == rtdb_blob::DeleteOutcome::Conflict
                {
                    return Ok(CasOutcome::Conflict);
                }
                return Err(error);
            }
        }
        self.put_fork_disposition(pool, db, Some(claimed), &ForkDisposition::Attaching { binding: binding.clone() }).await
    }

    /// Refuses a move of a fork whose attach has not ended. Its route is published before its head lets go of the attach's own
    /// move, and a second move in between would leave each waiting for the other. A fork is routed only by its attach, so one
    /// that is read without an open attach never has one again.
    pub(super) async fn require_no_open_attach(&self, cell: &Cell, db: Db) -> Result<()> {
        let Some(pool) = self.named(cell, db).await?.and_then(|birth| birth.value.fork_reservation_pool) else { return Ok(()) };
        if self.fork_disposition(&pool, db).await?.is_some_and(|record| {
            matches!(record.value, ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. })
        }) {
            return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("The attach of the fork {db} has not ended; retry")));
        }
        Ok(())
    }

    /// Forgets the attach of `db`, a fork that ended. An attach that never published holds a placement and maybe a name,
    /// and its caller may never ask again. Both are given up first, so a disposal that stops here does it again.
    pub async fn forget_attached_fork(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        if let Some(record) = self.fork_disposition(pool, db).await?
            && matches!(record.value, ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. })
        {
            if let ForkDisposition::Claimed { binding } | ForkDisposition::Attaching { binding } = &record.value {
                self.release_fork_placement(cell, db, binding.name.as_deref()).await?;
            }
            self.fork_dispositions()
                .delete_tagged(&self.fork_disposition_key(pool, db)?, &record.tag)
                .await?;
        }
        Ok(())
    }
}
