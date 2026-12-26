//! Fork attachment and discard state transitions.

use std::ops::ControlFlow;

use super::{*, fork_step::{AttachHead, AttachStart, AttachStep, AttachTold, Phase, Reservation, may_follow}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attach_end_step;
use attach_end_step::{EndMove, Named, Standing};

/// How long the record of an ended attach stands after a control process first saw it. It is far longer than an act runs, and
/// no call holds an attach between a reservation and the read that follows it for more than one act.
pub const ENDED_ATTACH_KEPT_MILLIS: i64 = 60 * 60 * 1000;

/// The reserved fork's parent, cut and birth feed key, and whether it has a filter, checked by `DiscardFork`
/// against the reservation before retiring or dropping the child.
///
/// This record outlives the fork, and no erase reaches it. So it never holds the filter or a digest of it: a filter can
/// name row ids. The target and the reservation digest in [`ForkDiscard`] tell which fork is meant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkDiscardTarget {
    pub parent: Db,
    pub cut: rtdb_value::coord::TerminalCut,
    pub filtered: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feed_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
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
    /// The fork ended, by its disposal or by a declared loss. A process that still carries the attach reads this after it
    /// reserved something and gives that back. The recovery of the attaches deletes the record later
    /// ([`ControlRecords::forget_ended_attach`]). `seen_at_millis` is when that recovery first saw the end.
    Ended { binding: ForkPublication, seen_at_millis: Option<i64> },
    /// The expiry owner won the reservation. Head retirement is still a separate step.
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Expired,
    Discarding { order: ForkDiscard, target: ForkDiscardTarget },
    Discarded { order: ForkDiscard, target: ForkDiscardTarget, fence: ForkDiscardFence },
}

/// What became of a claimed attach that asked for its name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachName {
    /// The attach holds the name and goes on.
    Taken,
    /// Another step on the fork came first, or may have. The register says where the fork stands.
    Overtaken,
    /// This call ended the claim before anything else of the attach was written, so nothing of it remains.
    Withdrawn(Anomaly),
}

impl ForkDisposition {
    fn phase(&self) -> Phase {
        match self {
            Self::Claimed { .. } => Phase::Claimed,
            Self::Attaching { .. } => Phase::Attaching,
            Self::Attached { .. } => Phase::Attached,
            Self::Ended { .. } => Phase::Ended,
            Self::Expired => Phase::Expired,
            Self::Discarding { .. } => Phase::Discarding,
            Self::Discarded { .. } => Phase::Discarded,
        }
    }

    /// What the disposition says of an attach.
    fn standing(&self) -> Standing {
        match self {
            Self::Claimed { .. } => Standing::Claimed,
            Self::Attaching { .. } => Standing::Attaching,
            Self::Attached { .. } => Standing::Attached,
            Self::Ended { .. } => Standing::Ended,
            Self::Expired | Self::Discarding { .. } | Self::Discarded { .. } => Standing::Without,
        }
    }

    /// Whether an ended attach was seen, and `None` for a disposition that is no end.
    fn end_seen(&self) -> Option<bool> {
        match self {
            Self::Ended { seen_at_millis, .. } => Some(seen_at_millis.is_some()),
            _ => None,
        }
    }

    /// What an attach may do with the fork.
    pub fn attach_step(&self) -> AttachStep { fork_step::attach_step(Some(self.phase())) }

    /// Whether no attach of the fork ever took effect and none will.
    pub fn never_attached(&self) -> bool { fork_step::never_attached(Some(self.phase())) }

    /// The publication that an attach claimed.
    pub fn binding(&self) -> Option<&ForkPublication> {
        match self {
            Self::Claimed { binding } | Self::Attaching { binding } | Self::Attached { binding, .. }
                | Self::Ended { binding, .. } => Some(binding),
            Self::Expired | Self::Discarding { .. } | Self::Discarded { .. } => None,
        }
    }

    /// Whether `next` repeats this claim.
    fn keeps(&self, next: &Self) -> bool {
        let same = match (self, next) {
            (Self::Discarding { order, target }, Self::Discarded { order: ended, target: named, .. }) =>
                attach_end_step::is_same_discard(order == ended, target == named),
            _ => self.binding().is_some() && self.binding() == next.binding(),
        };
        let first_look = attach_end_step::is_first_look(self.end_seen(), next.end_seen());
        super::life_step::goes_on(self.phase(), next.phase(), same, first_look)
    }
}

/// Where an attach under `reservation` begins, whose receipt says `held` of the child ([`fork_step::attach_start`]).
pub fn attach_start(
    disposition: Option<&ForkDisposition>, reservation: &ReceiptKey, held: Reservation, recorded: bool,
) -> AttachStart {
    let own = attach_end_step::is_own(disposition.and_then(ForkDisposition::binding).map(|binding| binding.owner == *reservation));
    fork_step::attach_start(disposition.map(ForkDisposition::phase), own, held, recorded)
}

/// What a reader hears of a reserved fork whose disposition was read before its head.
pub fn attach_told(disposition: Option<&ForkDisposition>, head: AttachHead) -> AttachTold {
    fork_step::attach_told(disposition.map(ForkDisposition::phase), head)
}

impl ControlRecords {
    pub fn fork_dispositions(&self) -> RemovableRegister<ForkDisposition> { self.store.removable(removable_family!(ControlFamily::ForkDisposition.declaration())) }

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
        let key = self.fork_disposition_key(pool, db)?;
        self.fork_dispositions().cas(Expected::at(&key, prior.map(|prior| &prior.tag))?, disposition).await
    }

    /// Takes the name of the claimed attach `claimed` of `db`, and only then lets the attach go on: a name that another
    /// database holds would stop it after its pool was reserved. Such a name ends the claim instead, the fork is as it was
    /// prepared, and the caller learns which name. The register decides between this, the fork's expiry and a second caller,
    /// so only the call that ended the claim answers [`AttachName::Withdrawn`], and an error says nothing of the claim. A name taken for an attach that did not go on stays
    /// with the fork, whose disposal finds it by its name index.
    ///
    /// A pool that drains ends the claim too. The pool is read after the claim stands, and a retirement scans the claims after
    /// its drain stands ([`ControlRecords::pool_still_needed`]), so one of the two sees the other. An attach that goes on already
    /// holds its pool open until it ends.
    pub async fn name_attach(&self, cell: &Cell, pool: &Pool, db: Db, claimed: &Tagged<ForkDisposition>) -> Result<AttachName> {
        let binding = claimed.value.binding().filter(|_| attach_end_step::asks_name(claimed.value.standing()))
            .ok_or_else(|| Anomaly::from_code(crate::errors::STANDING_STEP, format!("{db}'s attach has no open claim")))?;
        if let Err(closed) = self.require_open_route_pool(cell, pool).await {
            return self.withdraw_claim(pool, db, claimed, closed).await;
        }
        if let Some(name) = binding.name.as_deref() {
            self.index_name(cell, db, &binding.placement, name).await?;
            if let Err(error) = self.reserve_create_name(cell, &binding.placement, name, db).await {
                if error.code == crate::errors::NAME_TAKEN { return self.withdraw_claim(pool, db, claimed, error).await; }
                return Err(error);
            }
        }
        let step = self.put_fork_disposition(pool, db, Some(claimed), &ForkDisposition::Attaching { binding: binding.clone() }).await?;
        Ok(match attach_end_step::named(step.applied().is_some()) {
            Named::Taken => AttachName::Taken,
            Named::Overtaken => AttachName::Overtaken,
        })
    }

    /// Ends a claim that cannot go on and answers why. The fork is as it was prepared, and its expiry still finds it.
    async fn withdraw_claim(&self, pool: &Pool, db: Db, claimed: &Tagged<ForkDisposition>, why: Anomaly) -> Result<AttachName> {
        if !attach_end_step::withdraws(why.code == crate::errors::POOL_CLOSED, why.code == crate::errors::NAME_TAKEN) { return Err(why); }
        let ended = self.fork_dispositions().delete_tagged(claimed.tag.at(&self.fork_disposition_key(pool, db)?)?).await?;
        // Whoever took a claim that is missing can have let the attach go on first.
        Ok(if ended.is_deleted() { AttachName::Withdrawn(why) } else { AttachName::Overtaken })
    }

    /// Refuses a move of a fork whose attach has not ended. Its route is published before its head lets go of the attach's own
    /// move, and a second move in between would leave each waiting for the other. A fork is routed only by its attach, so one
    /// that is read without an open attach never has one again.
    pub(super) async fn require_no_open_attach(&self, cell: &Cell, db: Db) -> Result<()> {
        let Some(pool) = self.named(cell, db).await?.and_then(|birth| birth.value.fork_reservation_pool) else { return Ok(()) };
        if self.fork_disposition(&pool, db).await?.is_some_and(|record| attach_end_step::is_open(record.value.standing())) {
            return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("The attach of the fork {db} has not ended; retry")));
        }
        Ok(())
    }

    /// Ends the attach of `db`, a fork that ended, and gives up the placement and the name that it held. The end is written
    /// first: a process that reserves for the attach later reads it and gives that back too. A disposal that stops here does
    /// both again.
    pub async fn end_fork_attach(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        if let Some(binding) = self.record_attach_end(pool, db, |_| true).await? {
            self.release_fork_placement(cell, db, binding.name.as_deref()).await?;
        }
        Ok(())
    }

    /// Ends the open attach of `db`, whose loss was declared after its route was published and before its attach ended. Its
    /// slot is about to be vacated, and the recovery would otherwise reserve a pool in it again, for a database that nobody
    /// can publish any more. An attach that ended keeps its record, which says who may read the database.
    ///
    /// Nothing of the attach's move is left to do. A head that selects a move takes no End, and it lets go of the move only
    /// after the preparation pool's timers of the database went to the destination.
    pub(super) async fn end_lost_attach(&self, cell: &Cell, db: Db) -> Result<()> {
        if let Some(pool) = self.named(cell, db).await?.and_then(|birth| birth.value.fork_reservation_pool) {
            self.record_attach_end(&pool, db, |attach| attach_end_step::loss_ends(attach.standing())).await?;
        }
        Ok(())
    }

    /// Writes the end of the attach of `db` if `ends` takes what stands, and answers what an ended attach had bound.
    async fn record_attach_end(
        &self, pool: &Pool, db: Db, ends: impl Fn(&ForkDisposition) -> bool,
    ) -> Result<Option<ForkPublication>> {
        const ATTEMPTS: usize = 8;
        let mut made = 0;
        while let Some(next) = attach_end_step::next_attempt(made, ATTEMPTS) {
            made = next;
            if let ControlFlow::Break(bound) = self.end_attach_as_read(pool, db, &ends).await? { return Ok(bound); }
        }
        Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("The attach of the fork {db} kept changing; retry")))
    }

    /// Reads the attach of `db` once and writes its end over what it read. It goes on where another write came between.
    async fn end_attach_as_read(
        &self, pool: &Pool, db: Db, ends: &impl Fn(&ForkDisposition) -> bool,
    ) -> Result<ControlFlow<Option<ForkPublication>>> {
        let Some(record) = self.fork_disposition(pool, db).await? else { return Ok(ControlFlow::Break(None)) };
        let Some(binding) = record.value.binding().cloned() else { return Ok(ControlFlow::Break(None)) };
        match attach_end_step::end_move(record.value.standing(), ends(&record.value)) {
            EndMove::Answer => return Ok(ControlFlow::Break(Some(binding))),
            EndMove::Nothing => return Ok(ControlFlow::Break(None)),
            EndMove::Write => {}
        }
        let ended = ForkDisposition::Ended { binding: binding.clone(), seen_at_millis: None };
        let written = self.put_fork_disposition(pool, db, Some(&record), &ended).await?.applied();
        Ok(written.map_or(ControlFlow::Continue(()), |_| ControlFlow::Break(Some(binding))))
    }

    /// Deletes the record of an attach that ended long ago, after it gave up once more what a process that stopped may have
    /// reserved for it since. The first call writes `now_millis` into the record, and the hour counts from there
    /// ([`ENDED_ATTACH_KEPT_MILLIS`]), so neither a restart of a control process nor a second one starts it again.
    pub async fn forget_ended_attach(&self, cell: &Cell, pool: &Pool, db: Db, now_millis: i64) -> Result<()> {
        let Some(record) = self.fork_disposition(pool, db).await? else { return Ok(()) };
        let ForkDisposition::Ended { binding, seen_at_millis } = &record.value else { return Ok(()) };
        let Some(seen) = seen_at_millis else {
            let seen = ForkDisposition::Ended { binding: binding.clone(), seen_at_millis: Some(now_millis) };
            // On a conflict another control process wrote its time, or forgot the attach.
            self.put_fork_disposition(pool, db, Some(&record), &seen).await?;
            return Ok(());
        };
        if !super::life_step::kept_long_enough(*seen, now_millis, ENDED_ATTACH_KEPT_MILLIS) { return Ok(()); }
        self.release_fork_placement(cell, db, binding.name.as_deref()).await?;
        self.fork_dispositions().delete_tagged(&record.tag).await?;
        Ok(())
    }
}
