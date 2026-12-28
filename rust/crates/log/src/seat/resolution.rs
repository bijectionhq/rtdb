//! Individual recovery operations under the exclusive writer lock.
//! Each operation consumes its authority.
//! The stand retains the original claims if the caller drops the operation.
//! Only the writer drives these operations to completion.

use super::{
    Arc, Cause, DatabaseLog, LivePath, LiveSettlement, Recovered, RecoveryError, RetainedClaim, RwLockWriteGuard,
    Sealed, Seat, SegmentId, Stand, Standing, Writer, answer_of, turn,
};
use crate::{LogCursor, retry::Backoff, segment_log::SeatedLog};
use rtdb_storage_encoding::coord::WriterEpoch;

/// A pending operation keeps the writer fixed until the caller consumes or drops it.
/// A live decision needs fresh authority. A roll needs every claim checked against its installed cut.
#[must_use]
pub enum Resolution<'a> {
    Live(LiveRound<'a>),
    Reseal(ResealRound<'a>),
    Head(HeadRound<'a>),
    Finished(Option<Recovered>),
}

struct Exclusive<'a> {
    seat: &'a Seat,
    log: &'a DatabaseLog,
    held: RwLockWriteGuard<'a, Option<Box<dyn Writer>>>,
    stand: Arc<Stand>,
    epoch: u64,
    claims: Vec<RetainedClaim>,
}

pub struct LiveRound<'a>(Exclusive<'a>, Backoff);
pub struct ResealRound<'a>(Exclusive<'a>, Backoff);
pub struct HeadRound<'a>(Exclusive<'a>, Backoff);

impl SeatedLog {
    /// Start settlement against the segment observed when the writer stopped.
    pub async fn resolution(&self, from: LogCursor, epoch: WriterEpoch) -> Result<Resolution<'_>, RecoveryError> {
        if self.epoch != epoch || from.database() != self.database_id() {
            return Err(Cause::Fenced.into());
        }
        self.writer.begin_resolution(&self.log, from.segment_id(), epoch.0).await
    }
}

impl Seat {
    async fn begin_resolution(&self, log: &DatabaseLog, from: SegmentId, epoch: u64) -> Result<Resolution<'_>, RecoveryError> {
        let log = self.bind_origin(log, epoch)?;
        log.check_cell_writer().await?;
        let held = self.exclusive().await;
        let stand = self.stand();
        let standing = stand.standing(self.is_withdrawn());
        if standing == Standing::Fenced { return Err(Cause::Fenced.into()); }
        if stand.segment.id != from {
            self.require_live_authority(log, &stand, &stand.segment, epoch).await?;
            let end = self.settled_end(from, stand.prior_roll(from)?);
            return Ok(Resolution::Finished(Some(Recovered::Rolled { end })));
        }
        if standing == Standing::Open { return Ok(Resolution::Finished(None)); }
        let claims = stand.retained_claims();
        let exclusive = Exclusive { seat: self, log, held, stand, epoch, claims };
        Ok(Resolution::Live(LiveRound(exclusive, Backoff::new())))
    }

    #[cfg(test)]
    pub(crate) async fn exercise_resolution(
        &self, log: &DatabaseLog, from: SegmentId, epoch: u64,
    ) -> Result<Option<Recovered>, RecoveryError> {
        let mut operation = self.begin_resolution(log, from, epoch).await?;
        loop {
            operation = match operation {
                Resolution::Live(round) => round.check().await?,
                Resolution::Reseal(round) => round.reseal().await?,
                Resolution::Head(round) => round.observe().await?,
                Resolution::Finished(answer) => return Ok(answer),
            };
        }
    }
}

impl<'a> Exclusive<'a> {
    async fn install(mut self, fresh: Box<dyn Writer>) -> Result<Resolution<'a>, RecoveryError> {
        let through = self.seat.install_settled(
            self.log, self.epoch, &mut self.held, &self.stand, fresh, &self.claims,
        ).await?;
        let end = self.seat.settled_end(self.stand.segment.id, through);
        Ok(Resolution::Finished(Some(Recovered::Rolled { end })))
    }

    fn lookup(self) -> Result<Resolution<'a>, RecoveryError> {
        self.log.scoped_heads().ok_or(Cause::Fenced)?;
        Ok(Resolution::Head(HeadRound(self, Backoff::new())))
    }

    async fn live(&mut self) -> Result<Option<LivePath>, RecoveryError> {
        let Some(writer) = self.held.as_ref() else { return Ok(Some(LivePath::Fence)) };
        let timer = logkeeper_proto::RoundTimer::start(self.log.monotonic.as_ref()).map_err(crate::time::unwitnessed);
        match writer.settle_live().await {
            Ok(LiveSettlement::Resumed { held: quorum }) => self.seat.check_live_resumed(
                self.log, &mut self.held, &self.stand, self.epoch, &self.claims, quorum,
            ).await.map(Some),
            Ok(LiveSettlement::Undecided { round }) => {
                let elapsed = timer.and_then(|timer| self.log.witness_settle_round(&self.stand.segment, &round, timer))
                    .is_ok_and(|now| Seat::judge_live_undecided(&self.stand, now));
                Ok(elapsed.then_some(LivePath::Fence))
            }
            Err(error) => Ok(self.seat.handle_live_error(&mut self.held, &self.stand, error)?),
        }
    }
}

impl<'a> LiveRound<'a> {
    /// Ask for one witnessed settlement round. A wait spends the current live retry budget.
    pub async fn check(self) -> Result<Resolution<'a>, RecoveryError> {
        let Self(mut exclusive, mut pacing) = self;
        match exclusive.live().await? {
            Some(LivePath::Resumed(through)) => {
                Ok(Resolution::Finished(exclusive.seat.publish_resumed_stand(through)?))
            }
            Some(LivePath::Fence) => {
                exclusive.seat.store_votes(&exclusive.stand).await;
                Ok(Resolution::Reseal(ResealRound(exclusive, Backoff::new())))
            }
            None => {
                if !pacing.pause(exclusive.log.monotonic.as_ref()).await { return Err(Cause::Unreachable.into()); }
                Ok(Resolution::Live(Self(exclusive, pacing)))
            }
        }
    }
}

impl<'a> ResealRound<'a> {
    /// A lost capability requires a new observation, even if a prior CAS may have succeeded.
    pub async fn reseal(self) -> Result<Resolution<'a>, RecoveryError> {
        let Self(mut exclusive, mut pacing) = self;
        let Some(writer) = exclusive.held.take() else { return exclusive.lookup() };
        match exclusive.log.reseal(writer, None).await {
            Ok(fresh) => exclusive.install(fresh).await,
            Err(failed) => {
                *exclusive.held = failed.writer;
                let onward = turn::after_reseal(answer_of(&failed.error), exclusive.held.is_some());
                if exclusive.seat.retry_reseal(exclusive.log, &exclusive.stand, &mut pacing, failed.error, onward).await? {
                    Ok(Resolution::Reseal(Self(exclusive, pacing)))
                } else {
                    exclusive.lookup()
                }
            }
        }
    }
}

impl<'a> HeadRound<'a> {
    /// Compare and seal only the exact observation that continues this tenure's last known opening.
    pub async fn observe(self) -> Result<Resolution<'a>, RecoveryError> {
        let Self(exclusive, mut pacing) = self;
        let (seat, log, stand) = (exclusive.seat, exclusive.log, &exclusive.stand);
        if let Some(observed) = seat.observe_recovery_head(log, &mut pacing).await? {
            let (segment, first_roll) = seat.select_recovery_head(log, stand, stand.segment.id, exclusive.epoch, &observed)?;
            match log.seal_roll(observed.head.version, segment).await {
                Ok(Sealed::Hot { writer, .. }) => return exclusive.install(writer).await,
                Ok(Sealed::Settled(_)) => return Err(Cause::Corrupted.into()),
                Err(error) => seat.continue_recovery_seal_error(log, stand, first_roll, error, &mut pacing).await?,
            }
        }
        Ok(Resolution::Head(Self(exclusive, pacing)))
    }
}
