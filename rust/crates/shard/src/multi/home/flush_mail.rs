//! Home's flush mail (SHARD-v2 R60 S3, F2): the flushes home owes the owners whose durable roots must cover a version.
//!
//! A restore, a fork or a declared loss needs every owner's durable root to cover the cut, and the age-bounded flush (F2) keeps
//! every owner's root within about two full Marks of the version line. Home asks it with `FlushThrough{c}`
//! ([`Home::flush_through`]):
//!
//! - an owner seated on another node pulls it (`rtdb.shard.v1` is seat-to-home only, so home never calls a seat), flushes its
//!   writer and publishes the root with `PublishShardRoot`, which is the answer: no other reply exists;
//! - an owner whose writer runs in home's process is flushed by the sharded runtime's flush pipeline, which the post wakes.
//!
//! **Covered.** A root of `s` listed at frontier `f` covers `c` when `f ≥ c`, or when home knows `s`'s stream holds no frame
//! above `f` at or below `c` and none can land there: its stream head is at or below `f` and `s` is complete through `c` (V5:
//! every version at or below `c` granted to it landed or is a hole, no copy it owes is open, no lost append is unresolved). The
//! global records in `(f, c]` are home's, which a successor or a child catches up from home's log (SHARD-v2 R60 §1 F1). A quiet
//! owner, whose writer never applies a version near `c`, is covered by the root it already has.
//!
//! **Idempotent, one due per owner.** An owner owes at most one flush, the highest `c` posted: a lower one is implied by it, and a
//! pull repeated after a lost reply is the same answer. The due is settled once a listed root covers it, so the mail holds no
//! fact home's root of roots does not, and a due lost with a home that stopped is posted again by whoever needs it.

use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use tokio::sync::watch;

use super::{Home, HomeState};

/// How often a wait for a covering root looks again without a wake: a root listed before the last frame below the cut landed is
/// covering from that landing on, which wakes nothing. Liveness only; no decision reads it.
pub const FLUSH_RECHECK: Duration = Duration::from_millis(250);

/// The flushes home owes, by owner: the version each owner's durable root must cover.
pub(super) struct FlushMail {
    owed: Mutex<BTreeMap<ShardId, Version>>,
    /// Bumped whenever home's root of roots lists new roots ([`Home::roots_listed`]).
    rooted: watch::Sender<u64>,
}

impl Default for FlushMail {
    fn default() -> Self { Self { owed: Mutex::new(BTreeMap::new()), rooted: watch::channel(0).0 } }
}

impl FlushMail {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<ShardId, Version>> { self.owed.lock().unwrap_or_else(|error| error.into_inner()) }

    /// Posts a flush of `shard` through `through`. A higher due supersedes the one held, a lower one is implied by it.
    pub(super) fn post(&self, shard: ShardId, through: Version) {
        let mut owed = self.lock();
        let held = owed.entry(shard).or_insert(through);
        *held = (*held).max(through);
    }

    /// The due `shard` owes, if any.
    pub(super) fn owed(&self, shard: ShardId) -> Option<Version> { self.lock().get(&shard).copied() }

    /// Every due held.
    pub(super) fn all(&self) -> Vec<(ShardId, Version)> { self.lock().iter().map(|(shard, through)| (*shard, *through)).collect() }

    /// Settles `shard`'s due if it is at or below `covered`: a due raised since stays owed.
    pub(super) fn settle(&self, shard: ShardId, covered: Version) {
        let mut owed = self.lock();
        if owed.get(&shard).is_some_and(|through| *through <= covered) {
            owed.remove(&shard);
        }
    }

    /// Wakes the waits for a covering root.
    pub(super) fn rooted(&self) { self.rooted.send_modify(|count| *count = count.wrapping_add(1)); }
}

impl HomeState {
    /// Whether home's root of roots lists a root of `shard` that covers `through` (see the module): its frontier reaches
    /// `through`, or `shard`'s stream holds nothing above it at or below `through` and nothing more can land there.
    pub(super) fn root_covers(&self, shard: ShardId, through: Version) -> bool {
        let Some(&(frontier, _)) = self.own.listed.get(&shard) else { return false };
        frontier >= through
            || (shard != ShardId::HOME
                && self.streams.get(&shard).is_none_or(|head| *head <= frontier)
                && Home::complete_in(self, shard, through))
    }
}

impl HomeState {
    /// The owners the age-bounded flush at `w_prev` makes due (SHARD-v2 R60 F2): each placed owner, home included, whose listed
    /// root's frontier is below `w_prev` and that holds something above that frontier: a shard's durable issued bound above it,
    /// home's stream head above it.
    pub(super) fn age_lagging(&self, w_prev: Version) -> Vec<ShardId> {
        let placement = self.meta.shard_placement();
        placement.shards().filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME])
            .filter(|&shard| {
                let frontier = self.own.listed.get(&shard).map_or(Version(0), |(frontier, _)| *frontier);
                let above = if shard == ShardId::HOME {
                    self.streams.get(&shard).is_some_and(|head| *head > frontier)
                } else {
                    placement.issued(shard).is_some_and(|bound| Version(bound) > frontier)
                };
                frontier < w_prev && above
            })
            .collect()
    }
}

fn uncovered(shard: ShardId, through: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "Home's root of roots lists no root of the owner that covers the version yet")
        .with_context("shard", shard.0.into())
        .with_context("through", through.0.into())
}

impl Home {
    /// Posts `FlushThrough{through}` for `shard` (SHARD-v2 R60 S3): its writer flushes and its root, published to home's root of
    /// roots, covers `through`. A seat on another node pulls it ([`Home::flush_work`]); a writer in this process is flushed by the
    /// sharded runtime's flush pipeline, which the post wakes. Idempotent, and a higher `through` supersedes a lower one.
    pub fn flush_through(&self, shard: ShardId, through: Version) {
        self.flush_mail.post(shard, through);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        self.roots_due.notify_one();
    }

    /// The flush `shard`'s seat under `epoch` owes (`HomeSide::flush_work`): the version its root must cover, `None` where it owes
    /// none or a listed root covers it already. A seat that is not the shard's now is refused `stale`.
    pub fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>> {
        self.require_seat(shard, epoch)?;
        Ok(self.flush_owed(shard))
    }

    /// The flush `shard` owes and no listed root covers, settling a due a listed root covers.
    pub fn flush_owed(&self, shard: ShardId) -> Option<Version> {
        let through = self.flush_mail.owed(shard)?;
        if self.lock().root_covers(shard, through) {
            self.flush_mail.settle(shard, through);
            return None;
        }
        Some(through)
    }

    /// F2, the age-bounded flush (SHARD-v2 R60 §1): once a full Mark landed, every owner whose listed root's frontier is below the
    /// previous full Mark's `w_prev` and that holds something above that frontier (a shard's durable issued bound, home's stream
    /// head, above it) owes `FlushThrough{w_prev}`. This bounds every owner's lag, and with it what a loss undoes, at about two full
    /// Marks of the version line. The bound is in versions: an idle home writes no Mark, and then the line does not advance either.
    /// No decision reads a clock.
    pub(super) fn age_flush(&self) {
        let (w_prev, due) = {
            let mut state = self.lock();
            let Some(w_prev) = state.marks.take_age_due() else { return };
            (w_prev, state.age_lagging(w_prev))
        };
        for shard in due {
            self.flush_through(shard, w_prev);
        }
    }

    /// Every flush owed that no listed root covers, by owner: what the sharded runtime's flush pipeline runs for the owners whose
    /// writers run in this process.
    pub fn flushes_owed(&self) -> Vec<(ShardId, Version)> {
        self.flush_mail.all().into_iter().filter_map(|(shard, _)| self.flush_owed(shard).map(|through| (shard, through))).collect()
    }

    /// The frontier of the root of `shard` home's durable root of roots lists, `None` where it lists none.
    pub fn listed_frontier(&self, shard: ShardId) -> Option<Version> { self.lock().own.listed.get(&shard).map(|(frontier, _)| *frontier) }

    /// Whether home's root of roots lists a root of `shard` that covers `through` (see the module).
    pub fn root_covers(&self, shard: ShardId, through: Version) -> bool { self.lock().root_covers(shard, through) }

    /// Waits until home's root of roots, durable, lists a root of `shard` that covers `frontier` (SHARD-v2 R60 S3, A2), posting
    /// the flush that brings it about. Refused [`SHARD_ROOT_UNCOVERED`](crate::errors::SHARD_ROOT_UNCOVERED), Busy, once `patience`
    /// passes without one: the flush stays posted, and the caller asks again.
    pub async fn await_shard_root(&self, shard: ShardId, frontier: Version, patience: Duration) -> Result<()> {
        let mut rooted = self.flush_mail.rooted.subscribe();
        let mut committed = self.globals_committed.subscribe();
        if self.root_covers(shard, frontier) {
            return Ok(());
        }
        self.flush_through(shard, frontier);
        let covered = async {
            loop {
                if self.flush_owed(shard).is_none_or(|owed| owed < frontier) && self.root_covers(shard, frontier) {
                    return;
                }
                tokio::select! {
                    _ = rooted.changed() => {}
                    _ = committed.changed() => {}
                    () = tokio::time::sleep(FLUSH_RECHECK) => {}
                }
            }
        };
        tokio::time::timeout(patience, covered).await.map_err(|_| uncovered(shard, frontier))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_higher_due_supersedes_and_a_lower_one_is_implied() {
        let mail = FlushMail::default();
        mail.post(ShardId(1), Version(10));
        mail.post(ShardId(1), Version(10));
        mail.post(ShardId(1), Version(4));
        assert_eq!(mail.owed(ShardId(1)), Some(Version(10)), "a repeated post is the same due, and a lower one is implied by it");
        mail.post(ShardId(1), Version(12));
        assert_eq!(mail.owed(ShardId(1)), Some(Version(12)));
        assert_eq!(mail.owed(ShardId(2)), None, "a due is one owner's");
    }

    #[test]
    fn a_due_is_settled_only_by_a_root_that_covers_it() {
        let mail = FlushMail::default();
        mail.post(ShardId(1), Version(12));
        mail.settle(ShardId(1), Version(11));
        assert_eq!(mail.owed(ShardId(1)), Some(Version(12)), "a root below the due settles nothing");
        mail.settle(ShardId(1), Version(12));
        assert_eq!(mail.owed(ShardId(1)), None);
        assert!(mail.all().is_empty());
    }
}
