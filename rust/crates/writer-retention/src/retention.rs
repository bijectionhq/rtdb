//! The restorable floor that one applied prefix of a database allows.
//!
//! An awake writer projects it before it raises its floor, and [`crate::parked_floor`] for a parked database.

use std::{sync::Arc, time::Duration};

use rtdb_log::physical::Lsn;
use rtdb_fold_persisted::{head::HeadState, persisted::{first_surviving_version_at_or_after, retention_version_at, surviving_data_time}};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::{SuspensionFence, Version};
use rtdb_value::{error::Result, timestamp::Timestamp};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod floor_step;
use floor_step::{Frozen, holds_stand, fence_retired, fenced_lane, holds_opening, kept_floor, lowest_lane, need_births, past_opening, search_opening, window_lane};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retention_w36_step;
#[path = "retention_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retention_w46_step;
use retention_w36_step::{FloorTime, floor_time, held_from};

/// The version whose state stands at `moment`, and its recorded time, which the floor is compared with. A moment that a restore
/// undid shows the state that the restore kept.
pub async fn standing(head: &HeadState, buffers: &Arc<BufferPool>, moment: Timestamp) -> Result<(Version, Option<Timestamp>)> {
    let at = match first_surviving_version_at_or_after(head, buffers, moment).await? {
        Some(next) => {
            let in_moment = surviving_data_time(head, buffers, next).await? == Some(moment);
            match next.0.checked_sub(1) {
                Some(before) if !in_moment && head.meta.check_not_undone(before).is_ok() => Version(before),
                // A commit in the moment itself stands there, and the versions right below a restore are undone.
                _ => retention_version_at(head, buffers, moment).await?,
            }
        }
        None => head.cut().basis.version(),
    };
    Ok((at, surviving_data_time(head, buffers, at).await?))
}

/// One applied prefix and its logical-to-physical mapping for every history search.
pub struct RetentionSnapshot {
    pub(crate) head: HeadState,
    pub(crate) buffers: Arc<BufferPool>,
    pub(crate) stream: rtdb_frame_evidence::frame_header::FrameCoordinates,
    pub(crate) end: Lsn,
    /// The fence of the suspension that stands over the database.
    pub(crate) fence: Option<SuspensionFence>,
}

impl RetentionSnapshot {
    pub fn new(
        head: HeadState, buffers: Arc<BufferPool>, stream: rtdb_frame_evidence::frame_header::FrameCoordinates,
        end: Lsn, fence: Option<SuspensionFence>,
    ) -> Self {
        Self { head, buffers, stream, end, fence }
    }

    /// Later batches extend the same time index. Holds and restore links can
    /// change the selected version even when the frozen catalog is unchanged.
    pub fn still_applies(
        &self, head: &HeadState, stream: rtdb_frame_evidence::frame_header::FrameCoordinates, end: Lsn, fence: Option<SuspensionFence>,
    ) -> bool {
        let current = &head.meta;
        let prior = &self.head.meta;
        holds_stand(Frozen {
            same_log: retention_w46_step::same_log(
                stream == self.stream, current.placed() == prior.placed(),
                current.inherited_birth_version().map(|version| version.0),
                prior.inherited_birth_version().map(|version| version.0),
            ),
            end: self.end.0,
            now: end.0,
            same_line: current.restore_links().eq(prior.restore_links()),
            same_window: current.readable_window() == prior.readable_window(),
            same_raise: current.raised_floor() == prior.raised_floor(),
            same_fence: fence == self.fence,
            same_pins: current.live_pins(None).eq(prior.live_pins(None)),
            same_scoped: current.live_scoped_hold_floor(None) == prior.live_scoped_hold_floor(None),
            same_forks: current.fork_pins().eq(prior.fork_pins()),
        })
    }

    pub fn head(&self) -> &HeadState { &self.head }

    async fn recorded_time(&self, version: Version) -> Result<Option<Timestamp>> {
        surviving_data_time(&self.head, &self.buffers, version).await
    }

    pub async fn lane(&self, after: Option<Version>) -> Result<Option<(Version, Option<Timestamp>)>> {
        match after {
            Some(after) => Ok(Some((after, self.recorded_time(after).await?))),
            None => Ok(None),
        }
    }

    /// The fence of a standing suspension, while it holds history. Whoever decides over the suspended database reads at the
    /// fence, however long the suspension stands, and an inherited erase moves the time that the window is measured from.
    /// No ordered raise passes it, because a suspended writer admits none. A raise that an earlier build let pass left nothing
    /// to hold.
    fn fenced(&self) -> Result<Option<Version>> {
        let Some(fence) = self.fence else { return Ok(None) };
        let at = self.stream.version(Lsn(fence.at.0))?;
        let retired = fence_retired(fence.time_micros, self.head.catalog().fold().read_floor().0);
        let raised = self.head.meta.raised_floor().map(|raised| raised.position);
        Ok(fenced_lane(at.0, raised, retired).map(Version))
    }

    /// The version whose state stood as the window opened, where a floor at the `opening` would pass the commit that made it.
    ///
    /// The window promises every state that stood at some moment of it. After a quiet time longer than the window, the
    /// state before the next commit is one of them, though its own commit is older. The same holds for a commit whose time
    /// leaps ahead of the true one: the history before it stays for a whole window of the line that follows it.
    async fn standing_at(&self, opening: Timestamp) -> Result<Option<Version>> {
        let floor = self.head.catalog().fold().read_floor();
        if !search_opening(floor.0, opening.0) { return Ok(None); }
        let (at, recorded) = standing(&self.head, &self.buffers, Timestamp(opening.0.saturating_add(1))).await?;
        Ok(holds_opening(floor.0, opening.0, recorded.map(|time| time.0)).then_some(at))
    }

    /// The lowest version that the fence of a suspension, a linked fork child or a reader at the
    /// first moment of the window ([`Self::standing_at`]) still needs, for a floor through `through` under `window`. A child holds
    /// its birth cut while this database decided nothing after it ([`lowest_lane`]), which is what a split needs whose children are not all born: each of them forks the one closing cut,
    /// and the parent records only its own expiry sweeps and publications past it. The hold ends with the child's disposal, or
    /// with the first decision after the cut, since the split can then no longer end this database there. A child keeps the
    /// files that it inherits by its own reference to their catalog, and never by this.
    ///
    /// The children are read only where the window alone would pass the last decision. Up to there no such cut is lost.
    pub async fn held_lane(&self, through: Timestamp, window: Duration) -> Result<Option<Version>> {
        let mut history = self.head.catalog().fold().clone();
        history.fold_publish(through, window, None);
        let opening = history.read_floor();
        let standing = self.standing_at(opening).await?;
        let held = window_lane(self.fenced()?.map(|fence| fence.0), standing.map(|version| version.0));
        let decided = self.head.meta.decided_through();
        let recorded = self.lane(decided).await?.and_then(|(_, time)| time);
        if !need_births(recorded.map(|time| time.0), opening.0) {
            return Ok(held.map(Version));
        }
        let database = uuid::Uuid::from_bytes(self.head.cut().basis.database_id());
        let births = rtdb_unit_store::lineage::birth_cuts(self.buffers.object_store().as_ref(), database).await?;
        Ok(lowest_lane(held, decided.map(|decided| decided.0), &births).map(Version))
    }

    /// The first version that stays readable by its time: past the window, unless a live pin or the lane still reads there.
    async fn readable_from(
        &self, through: Timestamp, window: Duration, witnessed: Option<rtdb_domain::lapse::WitnessedLower>, lane: Option<(Version, Option<Timestamp>)>,
    ) -> Result<u64> {
        let head = &self.head;
        let lane_time = lane.map(|(_, time)| Timestamp(held_from(time.map(|time| time.0))));
        let oldest_pin = head.meta.live_pins(witnessed).map(|(_, pin)| pin.time).chain(lane_time).min();
        let mut history = head.catalog().fold().clone();
        history.fold_publish(through, window, oldest_pin);
        let time = history.read_floor();
        let readable = if time == Timestamp::MIN { 0 } else {
            first_surviving_version_at_or_after(head, &self.buffers, time).await?
                .unwrap_or(head.cut().basis.version()).0
        };
        Ok(readable)
    }

    /// `readable`, held down by the lane and each live pin, and never below the floor that the owner raised.
    async fn held_position(
        &self, readable: u64, witnessed: Option<rtdb_domain::lapse::WitnessedLower>, lane: Option<(Version, Option<Timestamp>)>,
    ) -> Result<u64> {
        let head = &self.head;
        let mut holds: Vec<u64> = lane.map(|(after, _)| after.0).into_iter().collect();
        for (_, pin) in head.meta.live_pins(witnessed) {
            let held = match pin.after {
                Some(after) => after,
                None => retention_version_at(head, &self.buffers, pin.time).await?.0,
            };
            holds.push(held);
        }
        let position = kept_floor(readable, &holds, head.meta.raised_floor().map(|raised| raised.position));
        Ok(position)
    }

    pub async fn project(
        &self, through: Timestamp, window: Duration, witnessed: Option<rtdb_domain::lapse::WitnessedLower>, lane: Option<(Version, Option<Timestamp>)>,
    ) -> Result<RestorableFloor> {
        let head = &self.head;
        let readable = self.readable_from(through, window, witnessed, lane).await?;
        let position = self.held_position(readable, witnessed, lane).await?;
        // The annex records a sealed frame from this database's own log. Imported history has an aligned birth
        // offset even when it has no fork edge. Neither birth carries an Exact frame from this log.
        let inherited = head.meta.inherited_birth_version().map(|version| version.0);
        if !past_opening(position, self.stream.version(Lsn(0))?.0, inherited) {
            return Ok(RestorableFloor::default());
        }
        let position = head.meta.first_surviving_version(Version(position)).0;
        let head_version = self.stream.version(self.end)?;
        if Version(position) > head_version {
            return Ok(RestorableFloor::default());
        }
        let time_micros = match floor_time(lane.map(|(after, time)| (after.0, time.map(|time| time.0))), position) {
            FloorTime::Told(time) => time,
            FloorTime::Unread => self.recorded_time(Version(position)).await?.map(|time| time.0),
        };
        Ok(RestorableFloor { position, time_micros })
    }
}
