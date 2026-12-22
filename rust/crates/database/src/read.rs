use std::sync::Arc;

use logkeeper_contract::effects::Tick;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_log::region_answer::RegionServed;
use rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis};

use super::read_capture::{CapturedHead, UnopenedHead};
use super::DatabaseHandle;
use super::delivery::cleared::Cleared;
use super::read_progress::{self, InflightBasis};

use rtdb_value::cut_selection;


/// The least cut a read must see, and until when a followed database may take to apply it.
#[derive(Clone, Copy, Debug)]
pub struct MinCut {
    pub position: u64,
    pub until: Tick,
}

impl MinCut {
    /// Refuses `rtdb/basis-ahead` unless `head` is at or above the cut ([`cut_selection::cut_ahead`]).
    pub fn admits(&self, head: &CapturedHead) -> Result<()> { self.admits_cut(head.cut().basis) }

    fn admits_cut(&self, head: Basis) -> Result<()> {
        if cut_selection::cut_ahead(head.position(), self.position) {
            return Err(basis_ahead(self.position));
        }
        Ok(())
    }
}

/// Where a read of a database may be served, decided once from its request by [`ReadConsistency::of`]: the database's
/// writer, or a followed replica that has applied through the read's cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadConsistency {
    /// The database's latest commit, as its writer confirms it now: every read naming neither a min cut nor an exact
    /// position (a head read, with any seal evidence), and every read bound to a writer epoch.
    /// A follower can serve a head read once it carries the writer's certified exact cut.
    Linearizable,
    /// A read bounded by a cut it names, which a replica may serve once it has applied through that cut.
    Bounded(ReplicaRead),
}

/// A read a followed replica may serve, bounded by the request or by the writer's certified read index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicaRead(ReplicaCut);

/// The cut a replica read is bounded by.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicaCut {
    /// Answered at the replica's applied head once that head is at or above the cut.
    AtLeast(u64),
    /// Answered at exactly this retained position, once the replica has applied it.
    Exact(u64),
    /// Answered at exactly the database and version the writer certified for this request.
    Certified(Basis),
}

/// The current floor and durable erasure masks a captured read must use, independently of its replica's applied cut,
/// shared by writers, followers and views. Its floor check is [`cut_selection::cut_retired`].
pub struct ReadAdmission {
    floor: u64,
    masks: Arc<LineageErasures>,
}

impl ReadAdmission {
    /// An admission of `floor` and the committed `masks`, as a test reads them.
    #[cfg(test)]
    pub(crate) fn committed(floor: u64, masks: Arc<LineageErasures>) -> Self { Self { floor, masks } }

    /// The floor read from the live head register by [`DatabaseHandle::admit_replica_read`].
    pub fn floor_in_force(&self) -> u64 { self.floor }

    pub fn require_cut(&self, position: u64) -> Result<()> {
        require_floor(self.floor, position)
    }

    /// The committed lineage mask this read admitted, including all ancestor ledgers in force.
    pub fn family_closure(&self) -> &Arc<LineageErasures> { &self.masks }

    /// Admits the owner's folded erases together with this read's committed family mask (SHARD-v2 R52).
    pub fn admit_owner(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened_as_owner(&self.masks)
    }

    /// Opens the head for a read under the committed family closure.
    pub fn mask(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened(self.family_closure())
    }

}

fn require_floor(floor: u64, position: u64) -> Result<()> {
    if cut_selection::cut_retired(floor, position) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The read cut is below the floor in force")
            .with_context("position", position.into()).with_context("floor", floor.into()));
    }
    Ok(())
}

impl ReadConsistency {
    /// The consistency a read asks for: `Linearizable` when it is bound to a writer epoch or names no cut, and
    /// otherwise bounded by its min cut, or else by its exact position.
    pub fn of(writer_epoch: Option<u64>, at: Option<u64>, min_cut: Option<u64>) -> Self {
        if writer_epoch.is_some() {
            return Self::Linearizable;
        }
        match (min_cut, at) {
            (Some(cut), _) => Self::Bounded(ReplicaRead(ReplicaCut::AtLeast(cut))),
            (None, Some(at)) => Self::Bounded(ReplicaRead(ReplicaCut::Exact(at))),
            (None, None) => Self::Linearizable,
        }
    }
}

impl ReplicaRead {
    /// Admits the read index received from the writer over an authenticated pool relay.
    pub fn from_read_index(basis: Basis) -> Self {
        Self(ReplicaCut::Certified(basis))
    }

    pub fn cut(&self) -> ReplicaCut { self.0 }

    /// The least position the replica must have applied before it answers.
    pub fn applied_through(&self) -> u64 {
        match self.0 {
            ReplicaCut::AtLeast(position) | ReplicaCut::Exact(position) => position,
            ReplicaCut::Certified(basis) => basis.position(),
        }
    }
}

impl DatabaseHandle {
    /// Refuses an answer that no mask check precedes, in a cell that another region replaced or may have replaced.
    pub fn require_region(&self) -> Result<RegionServed> { self.writes.require_region() }

    /// Certifies a pool read's cut under this database's current writer.
    pub async fn certify_read_index(&self, scope: Option<rtdb_typed::read::ReadIndexScope>) -> Result<rtdb_value::coord::Cut> {
        self.writes.certify_read_index(scope).await.map(rtdb_writer::ReadIndex::basis)
    }

    /// The shared admission for historical, followed and viewed reads. It takes the floor from the live head register
    /// the handle was opened at, whatever the handle (`CutView` CV1), before a bounded read waits for apply, and checks
    /// both its requested and selected cuts against that floor.
    /// The capture uses the member's current durable family masks, even before its replica folds them.
    /// The mask applies directly at one shard and at every owner across shards (SHARD-v2 R52): no read waits on a resolution.
    pub async fn admit_replica_read(&self, requested: Option<u64>) -> Result<ReadAdmission> {
        let floor = self.floor_in_force.run(false, |_| self.writes.read_floor_in_force()).await?;
        if let Some(position) = requested {
            require_floor(floor, position)?;
        }
        let (masks, _) = self.writes.read_masks().await?;
        Ok(ReadAdmission { floor, masks })
    }

    pub(crate) async fn admit_speculative_read(
        &self, generation: rtdb_value::coord::SpeculativeGeneration, position: u64, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(ReadAdmission, RegionServed)> {
        let (floor, masks, region) = self.writes.speculative_read_admission(generation, epoch, pool).await?;
        let admission = ReadAdmission { floor, masks };
        admission.require_cut(position)?;
        Ok((admission, region))
    }

    /// Observes family changes for feed invalidation, without granting a row read.
    pub(crate) async fn observe_family_mask(&self) -> Result<Arc<LineageErasures>> {
        self.writes.read_masks().await.map(|(masks, _)| masks)
    }

    /// Confirms a head read here is linearizable: this handle writes its database, and its applied head holds every
    /// commit acknowledged before the call. A followed handle or a cut view refuses `DATABASE_NOT_HELD`: its head may
    /// lag the writer's. A certified read instead uses the exact-cut admission.
    pub async fn confirm_head_read(&self) -> Result<()> {
        if !self.is_seat() {
            return Err(Anomaly::from_code(
                crate::errors::DATABASE_NOT_HELD,
                "A followed replica serves only a read bounded by a min cut or an exact position; a head read goes to the writer",
            ));
        }
        self.confirm_linearizable().await
    }

    /// Confirms a head read here is linearizable and returns its captured head in a single round.
    pub async fn confirm_head_read_captured(&self) -> Result<UnopenedHead> {
        if !self.is_seat() {
            return Err(Anomaly::from_code(
                crate::errors::DATABASE_NOT_HELD,
                "A followed replica serves only a read bounded by a min cut or an exact position; a head read goes to the writer",
            ));
        }
        self.linearizable_head().await.map(super::confirmed_head::ConfirmedHead::into_head)
    }

    /// Whether this handle follows its database through a replica rather than writing it.
    pub fn follows(&self) -> bool {
        self.followed().is_some()
    }

    /// Whether this handle reads its own seat: neither a followed replica nor a cut view, whose heads may lag the
    /// writer's.
    pub fn is_seat(&self) -> bool {
        matches!(self.source, super::Source::Seat)
    }

    /// Refuses `rtdb/follower-unavailable` unless this handle follows its database.
    pub fn require_follows(&self) -> Result<()> {
        self.followed_handle().map(drop)
    }

    /// Tells a followed replica that the writer certified `position`, so it folds through it. A cut view's head is
    /// fixed and its admission alone judges whether it covers the position (`CutView` CV3); a seat refuses.
    pub(crate) fn push_certified(&self, position: u64) -> Result<()> {
        match &self.source {
            super::Source::Followed(followed) => followed.replica.push_certified(position),
            super::Source::Viewed(_) => {}
            super::Source::Seat => return Err(follower_unavailable()),
        }
        Ok(())
    }

    /// Whether the followed database's replica follows no further: it latched a log regression, a successor writer
    /// fenced its segment, or it was opened on a parked database. Its holder follows the database afresh.
    pub fn follower_ended(&self) -> bool {
        self.followed().is_some_and(|followed| {
            let applied = followed.replica.applied();
            applied.ended || applied.fault.is_some()
        })
    }

    /// The followed database's applied head, read from its replica's monitor without waiting.
    pub fn follower_head(&self) -> Result<UnopenedHead> {
        self.followed_handle()?.replica.head().map(UnopenedHead::from)
    }

    /// The head a read that must see `min_cut` reads at: a followed database's applied head once its replica applied
    /// `min_cut`, waiting for it until `until`, and the writer's current head or a cut view's fixed head otherwise.
    /// Refused `rtdb/basis-ahead` when the head is still below `min_cut`: no read is ever answered below the cut it must
    /// see.
    pub async fn admitted_head(&self, min_cut: u64, until: Tick) -> Result<UnopenedHead> {
        if let Some(followed) = self.followed() {
            return followed.replica.admitted(min_cut, until).await.map(UnopenedHead::from);
        }
        let head = self.applied_head().await?;
        MinCut { position: min_cut, until }.admits_cut(head.cut().basis)?;
        Ok(head)
    }

    /// Catches the followed database's replica up to the log head now, and answers the writer head's basis and stream
    /// version.
    pub async fn follower_progress(&self) -> Result<(Basis, u64)> {
        self.followed_handle()?.replica.progress().await
    }

    /// The row source can be fixed or lagging. Delivery always judges the writer's refreshed erase history.
    pub async fn check_erased_since(&self, basis: &InflightBasis) -> Result<RegionServed> {
        read_progress::check_erased_since(self, basis).await
    }

    pub async fn require_current_family(&self, basis: &InflightBasis) -> Result<RegionServed> {
        self.check_current_family(basis, None).await
    }

    pub async fn check_current_family(
        &self, basis: &InflightBasis, report: Option<&rtdb_typed::read::ReadReport>,
    ) -> Result<RegionServed> {
        let (masks, region) = self.writes.read_masks().await?;
        let current = basis.require_family_unchanged(&masks);
        if current.is_err() && let Some(report) = report {
            report.observe_cover(masks.admitted_custody_edeps().max())?;
        }
        current.map(|()| region)
    }

    /// Clears `value` for delivery once the family of the basis it was read at is rechecked.
    pub async fn clear_family<T>(
        &self, basis: &InflightBasis, report: Option<&rtdb_typed::read::ReadReport>, value: T,
    ) -> Result<Cleared<T>> {
        let region = self.check_current_family(basis, report).await?;
        Ok(Cleared::checked(value, region))
    }

    /// The followed head at or above the cut a round of the log answers after this call. The replica may fold that cut and
    /// not publish it, when no claim on it can be kept, so the published head is held to the cut: it is refused below it,
    /// as [`Self::admitted_head`] refuses, and never handed out stale.
    pub async fn caught_up_follower_head(&self) -> Result<UnopenedHead> {
        let (cut, _) = self.follower_progress().await?;
        self.admitted_head(cut.position(), self.monotonic.now()).await
    }

    fn followed_handle(&self) -> Result<&super::Followed> {
        self.followed().ok_or_else(follower_unavailable)
    }
}

fn basis_ahead(min_cut: u64) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_AHEAD, "The head is below the cut the read must see")
        .with_context("min-cut", min_cut.into())
}

fn follower_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "This database is not followed here")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_naming_no_cut_is_linearizable() {
        assert_eq!(ReadConsistency::of(None, None, None), ReadConsistency::Linearizable);
    }

    #[test]
    fn a_read_bound_to_a_writer_epoch_is_linearizable_whatever_cut_it_names() {
        assert_eq!(ReadConsistency::of(Some(3), None, None), ReadConsistency::Linearizable);
        assert_eq!(ReadConsistency::of(Some(3), None, Some(7)), ReadConsistency::Linearizable);
        assert_eq!(ReadConsistency::of(Some(3), Some(7), None), ReadConsistency::Linearizable);
    }

    #[test]
    fn a_read_naming_a_min_cut_or_an_exact_position_is_bounded_by_it() {
        let ReadConsistency::Bounded(at_least) = ReadConsistency::of(None, None, Some(7)) else {
            panic!("a min-cut read is bounded")
        };
        assert_eq!((at_least.cut(), at_least.applied_through()), (ReplicaCut::AtLeast(7), 7));
        let ReadConsistency::Bounded(exact) = ReadConsistency::of(None, Some(5), None) else {
            panic!("an exact read is bounded")
        };
        assert_eq!((exact.cut(), exact.applied_through()), (ReplicaCut::Exact(5), 5));
    }

    fn admission(floor: u64) -> ReadAdmission {
        ReadAdmission { floor, masks: Arc::new(LineageErasures::default()) }
    }

    /// SHARD-v2 R1 through the one seam: a shard follower's cut below the live floor is refused CutRetired whether or not
    /// the follower folded the raise, since the floor is the admission's and not the folded head's.
    #[test]
    fn a_shard_followers_cut_below_the_raised_floor_is_refused_cut_retired() {
        let raised = admission(9);
        let refused = raised.require_cut(8).unwrap_err();
        assert_eq!(refused.code.name, rtdb_fold_persisted::errors::CUT_RETIRED.name);
        raised.require_cut(9).unwrap();
        admission(0).require_cut(0).unwrap();
    }
}
