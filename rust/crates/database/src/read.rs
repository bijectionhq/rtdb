use std::sync::Arc;

use rtdb_effects::Tick;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis};

use super::read_capture::CapturedHead;
use super::DatabaseHandle;
use super::read_progress::{self, InflightBasis};

/// The least cut a read must see, and until when a followed database may take to apply it.
#[derive(Clone, Copy, Debug)]
pub struct MinCut {
    pub position: u64,
    pub until: Tick,
}

impl MinCut {
    /// Refuses `rtdb/basis-ahead` unless `head` is at or above the cut.
    pub fn admits(&self, head: &CapturedHead) -> Result<()> {
        if head.cut().basis.position() < self.position {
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

/// The current floor and durable erasure masks a captured read must use, independently of its replica's applied cut.
pub struct ReadAdmission {
    floor: Option<u64>,
    masks: Arc<LineageErasures>,
}

impl ReadAdmission {
    /// The floor read from the live head register by [`DatabaseHandle::admit_replica_read`].
    pub fn floor_in_force(&self) -> Option<u64> { self.floor }

    pub fn require_cut(&self, position: u64) -> Result<()> {
        require_floor(self.floor, position)
    }

    /// The committed lineage mask this read admitted, including all ancestor ledgers in force.
    pub fn family_closure(&self) -> &Arc<LineageErasures> { &self.masks }

    /// Refuses retryably while the family erases this admission read are not all resolved in `placement`, a shard's
    /// folded map (SHARD-v2 R5c), so a shard follower is admitted through this one seam for both the floor and
    /// the family closure.
    pub fn require_resolved_at(&self, placement: &rtdb_fold_persisted::history::ShardPlacement) -> Result<()> {
        rtdb_shard::require_resolved_in(&self.masks, placement)
    }

    pub fn mask(&self, head: &CapturedHead) -> CapturedHead {
        head.fold().with_lineage_erasures(Arc::clone(self.family_closure())).into()
    }

    /// The issuer's current admission and the owner's local erases both apply to a ranked snapshot.
    pub(crate) fn mask_ranked_owner(&self, head: &CapturedHead) -> CapturedHead {
        let mut masks = (**head.fold().snapshot().lineage_erasures()).clone();
        masks.extend(&self.masks);
        head.fold().with_lineage_erasures(Arc::new(masks)).into()
    }
}

fn require_floor(floor: Option<u64>, position: u64) -> Result<()> {
    if let Some(floor) = floor.filter(|floor| position < *floor) {
        return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The read cut is below the floor in force")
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
    /// Certifies a pool read's cut under this database's current writer.
    pub async fn certify_read_index(&self, scope: Option<rtdb_writer::ReadIndexScope>) -> Result<rtdb_writer::ReadIndex> {
        self.writes.certify_read_index(scope).await
    }

    /// The shared admission for historical and followed reads. It takes the floor from the live head register
    /// before a bounded read waits for apply, and checks both its requested and selected cuts against that floor.
    /// The capture uses the member's current durable family masks, even before its replica folds them.
    /// At one shard the mask applies directly. Placed members still keep the owner resolution fence during cutover.
    pub async fn admit_replica_read(&self, requested: Option<u64>) -> Result<ReadAdmission> {
        let floor = self.writes.read_floor_in_force().await?;
        if self.follows() && floor.is_none() {
            return Err(follower_unavailable());
        }
        if let Some(position) = requested {
            require_floor(floor, position)?;
        }
        let masks = self.writes.read_masks().await?;
        let masks = masks.admit()?;
        Ok(ReadAdmission { floor, masks })
    }

    /// Observes family changes for feed invalidation, without granting a row read.
    pub(crate) async fn observe_family_mask(&self) -> Result<Arc<LineageErasures>> {
        Ok(Arc::clone(self.writes.read_masks().await?.observed()))
    }

    /// Confirms a head read here is linearizable: this handle writes its database, and its applied head holds every
    /// commit acknowledged before the call. A followed handle refuses `DATABASE_NOT_HELD`: its replica's head may lag
    /// the writer's. A certified read instead uses the replica's exact-cut admission.
    pub async fn confirm_head_read(&self) -> Result<()> {
        if self.follows() {
            return Err(Anomaly::from_code(
                crate::errors::DATABASE_NOT_HELD,
                "A followed replica serves only a read bounded by a min cut or an exact position; a head read goes to the writer",
            ));
        }
        self.confirm_linearizable().await
    }

    /// Whether this handle follows its database through a replica rather than writing it.
    pub fn follows(&self) -> bool {
        self.follower.is_some()
    }

    /// Refuses `rtdb/follower-unavailable` unless this handle follows its database.
    pub fn require_follows(&self) -> Result<()> {
        self.followed_handle().map(drop)
    }

    /// Whether the followed database's replica follows no further: it latched a log regression, a successor writer
    /// fenced its segment, or it was opened on a parked database. Its holder follows the database afresh.
    pub fn follower_ended(&self) -> bool {
        self.follower.as_ref().is_some_and(|followed| {
            let applied = followed.replica.applied();
            applied.ended || applied.fault.is_some()
        })
    }

    /// The followed database's applied head, read from its replica's monitor without waiting.
    pub fn follower_head(&self) -> Result<CapturedHead> {
        self.followed_handle()?.replica.head().map(CapturedHead::from)
    }

    /// The head a read that must see `min_cut` reads at: a followed database's applied head once its replica applied
    /// `min_cut`, waiting for it until `until`, and the writer's current head otherwise. Refused `rtdb/basis-ahead`
    /// when the head is still below `min_cut`: no read is ever answered below the cut it must see.
    pub async fn admitted_head(&self, min_cut: u64, until: Tick) -> Result<CapturedHead> {
        if let Some(followed) = &self.follower {
            return followed.replica.admitted(min_cut, until).await.map(CapturedHead::from);
        }
        let head = self.current_head().await?;
        MinCut { position: min_cut, until }.admits(&head)?;
        Ok(head)
    }

    /// The followed database's head of every shard, home's first (SHARD-v1 §4); home's alone at one shard. Each comes
    /// with the last version of its shard's stream the follower read, through which the shard is complete (V5).
    /// The port a follower reaches home by, `None` for a handle that follows none or was given none ([`DatabaseHandle::with_home_port`]).
    pub fn home_port(&self) -> Option<Arc<dyn rtdb_shard::ShardPort>> {
        self.follower.as_ref().and_then(|followed| followed.home.get().cloned())
    }

    pub async fn follower_shard_heads(&self) -> Result<Vec<super::sharded_read::FollowerPart>> {
        use rtdb_shard::WriterShards as _;
        let followed = self.followed_handle()?;
        let (heads, marks) = self.writes.follower_shard_heads(&followed.owner).await?;
        let marks = Arc::new(marks);
        let mut captured = Vec::with_capacity(heads.len());
        for (shard, head, streamed) in heads {
            captured.push(super::sharded_read::FollowerPart {
                shard, head: head.into(), streamed: streamed.0, marks: Arc::clone(&marks),
            });
        }
        Ok(captured)
    }

    /// Catches the followed database's replica up to the log head now, and answers the writer head's basis and stream
    /// version.
    pub async fn follower_progress(&self) -> Result<(Basis, u64)> {
        self.followed_handle()?.replica.progress().await
    }

    pub async fn check_erased_since(&self, head: &CapturedHead, basis: &InflightBasis) -> Result<()> {
        let admitted = self.admit_replica_read(None).await?;
        basis.require_family_unchanged(&admitted.masks)?;
        read_progress::check_erased_since(&self.writes, admitted.mask(head).fold(), basis).await
    }

    pub async fn require_current_family(&self, basis: &InflightBasis) -> Result<()> {
        let admitted = self.admit_replica_read(None).await?;
        basis.require_family_unchanged(&admitted.masks)
    }

    fn followed_handle(&self) -> Result<&super::Followed> {
        self.follower.as_ref().ok_or_else(follower_unavailable)
    }
}

fn basis_ahead(min_cut: u64) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_AHEAD, "The head is below the cut the read must see")
        .with_context("min-cut", min_cut.into())
}

fn follower_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::FOLLOWER_UNAVAILABLE, "This database is not followed here")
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

    fn admission(floor: Option<u64>, family: Option<([u8; 32], bool)>) -> ReadAdmission {
        let mut masks = LineageErasures::default();
        if let Some((unit, resolved)) = family {
            masks.issue_family([1; 16], 4, [unit]);
            if resolved { masks.resolve([1; 16], 4); }
        }
        ReadAdmission { floor, masks: Arc::new(masks) }
    }

    /// SHARD-v2 R1 through the one seam: a shard follower's cut below the live floor is refused CutRetired whether or not
    /// the follower folded the raise, since the floor is the admission's and not the folded head's.
    #[test]
    fn a_shard_followers_cut_below_the_raised_floor_is_refused_cut_retired() {
        let raised = admission(Some(9), None);
        let refused = raised.require_cut(8).unwrap_err();
        assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name);
        raised.require_cut(9).unwrap();
        admission(None, None).require_cut(0).unwrap();
    }

    /// SHARD-v2 R5c through the same seam: a shard whose folded map has not closed a family erase's unit is refused
    /// retryably, one that has closed it, or whose database has no family erase, is admitted.
    #[test]
    fn a_shard_follower_is_refused_until_its_map_holds_the_family_erases_resolution() {
        let unit = [7; 32];
        let open = rtdb_fold_persisted::history::ShardPlacement::default();
        let closed = open.close_units(&[unit], 12);
        let owed = admission(None, Some((unit, false)));
        let refused = owed.require_resolved_at(&open).unwrap_err();
        assert_eq!(refused.code.name, rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED.name);
        owed.require_resolved_at(&closed).unwrap();
        admission(None, Some((unit, true))).require_resolved_at(&open).unwrap();
        admission(None, None).require_resolved_at(&open).unwrap();
    }
}
