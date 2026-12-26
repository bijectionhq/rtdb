//! Where the host of an unkeyed reaction can start to read at a pending wake.
//!
//! The reaction has no frontier in RTDB that a page follows: its host reads from a cursor of its own. If the history floor has
//! passed that cursor, the page is expired, also where nothing of the reaction lies in between. What the deadline roots and
//! the head still hold can prove that nothing does.
//!
//! The event of a wake that a commit arms at an empty slot is a digest of the version and the address. So a commit that the
//! head still names as a change of the place, and whose event is the pending one, armed the wake. The reaction checkpoint
//! before that commit shows the empty slot and what the host had consumed by then.

use rtdb_fold_persisted::history::DbHead;
use rtdb_history::row_deadline::REACTION_PURPOSE;
use rtdb_keys::lineage::LineageKeys;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_row_deadlines::RowDeadlineIndex;
use rtdb_typed::{
    changes::lanes::MemberProgress,
    submit::reaction::{AdmittedInterest, EnrollmentFiring, MemberStart, MemberWake, ReactionAddress},
};
use rtdb_value::{coord::Version, error::{Anomaly, ConflictKind, Kind, Result}, hash::Digest};
use uuid::Uuid;

use super::{WriterCore, firing_sources::{place_commits, series_commits, unbound}, row_deadlines::ReactionHead};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod start_step;
use start_step::Start;

/// The commits of a place that are tried. The one that armed the wake is the first after the consumed position.
const CANDIDATES: usize = 256;

/// What is proved of the commit that armed a pending wake.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Woken {
    /// The version before that commit. The reaction owed nothing there.
    pub(super) quiet_through: Version,
    /// What the host had consumed there. It can have consumed ahead of its own cursor.
    consumed: Version,
}

/// Finds the commit that armed the pending wake `event` of `address`, or `None` where nothing proves it: the floor has passed
/// it, it is an erase that names no row, or a consume in parts, a restore or a fork armed the wake.
pub(super) async fn woken(
    index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, head: &DbHead, keys: &LineageKeys,
    address: &ReactionAddress, entry: &AdmittedInterest, progress: MemberProgress, event: Uuid,
) -> Result<Option<Woken>> {
    let Some((place, _)) = ReactionAddress::parts(&address.row().row_key) else { return Ok(None); };
    let (table, range) = (&address.row().table, entry.interest.range);
    let (after, through) = (progress.after(), head.index().cut().basis.version());
    let armed = |at: &Version| address.wake_event(*at) == event;
    let series = head.instant_series();
    let at = if series.is_instant_series_table(table) {
        series_commits(series, keys, table, place, range, after, through).map(|(at, _)| at).take(CANDIDATES).find(armed)
    } else {
        place_commits(head.index(), table, keys.change_place(table, place), range, after, through).take(CANDIDATES).find(armed)
    };
    let Some(quiet_through) = at.and_then(Version::previous) else { return Ok(None); };
    let Some((_, before)) = index.reaction_cut(roots, quiet_through).await? else { return Ok(None); };
    let occupied = index.slots(before, address.row()).await.map(|slots| slots.get(REACTION_PURPOSE).is_some());
    let Some(quiet) = start_step::quiet_checkpoint(before, occupied)? else { return Ok(None); };
    let consumed = start_step::prior_progress(
        index.member_progress(quiet, address).await, MemberProgress::existing(entry.enrolled_at, Version(0)),
    )?;
    Ok(Some(Woken { quiet_through, consumed: consumed.after() }))
}

impl Woken {
    /// The answer for a host whose cursor covers every change through `complete`. `goes_on` says up to where a reaction that
    /// owed nothing at a version can pass what lies after it: no restore, and no definition that changes what it is owed.
    fn start(
        self, retained: bool, complete: Version, enrolled_at: Version, goes_on: impl FnOnce(Version) -> Option<Version>,
    ) -> MemberStart {
        match start_step::member_start(retained, self.consumed.0, complete.0, enrolled_at.0) {
            Start::OwnCursor => MemberStart::OwnCursor,
            Start::OwesEarlier(through) => MemberStart::OwesEarlier { through: Version(through) },
            Start::CheckAfter(after) => goes_on(Version(after)).map_or(MemberStart::OwnCursor, MemberStart::After),
        }
    }
}

impl WriterCore {
    /// Where the host of the pending `wake` can start to read, from one committed deadline root. The wake of a whole enrollment
    /// has nothing to read, and the refusal names the loss that its host settles.
    pub(in crate::pipeline) async fn member_start(&self, wake: &MemberWake, principal: Digest) -> Result<MemberStart> {
        let ReactionHead { index, roots, .. } = self.keyed_read_head().await?;
        let head = self.applied_head()?;
        let row = wake.address.row();
        let (place, id) = ReactionAddress::parts(&row.row_key).ok_or_else(unbound)?;
        if ReactionAddress::is_of_enrollment(&row.row_key) {
            let firing = EnrollmentFiring::new(row.table.clone(), id, wake.event).ok_or_else(unbound)?;
            if firing.address() != &wake.address { return Err(unbound()); }
            let lost = index.enrollment_loss(roots, &firing, principal).await?;
            return Err(lost.named_in(Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
                "The wake tells its enrollment of a loss, and no change is to be read for it")));
        }
        let (address, entry, progress) = index.gated_member(roots, id, place, principal, wake.event).await?;
        if address != wake.address { return Err(unbound()); }
        let keys = head.snapshot().lineage_keys();
        let Some(woken) = woken(&index, roots, &head.meta, keys, &address, &entry, progress, wake.event).await? else {
            return Ok(MemberStart::OwnCursor);
        };
        // The floor has passed the change itself, so a start before it promises a page that is expired.
        let woke_at = woken.quiet_through.next_or_last();
        let retained = head.meta.check_retained_version(woke_at).is_ok();
        let complete = wake.host.first_version().previous_or_first();
        Ok(woken.start(retained, complete, entry.enrolled_at, |after| {
            head.meta.idle_lane_goes_on_from(&row.table, after, woke_at)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_read_empty_slot_permits_a_jump_and_only_a_read_miss_uses_enrollment() {
        let checkpoint = |slot: Result<bool>| start_step::quiet_checkpoint(12, slot);
        assert_eq!(checkpoint(Ok(false)).unwrap(), Some(12));
        assert_eq!(checkpoint(Ok(true)).unwrap(), None);
        assert!(checkpoint(Err(unbound())).is_err());
        let consumed = |prior: Result<Option<u64>>| start_step::prior_progress(prior, 4);
        assert_eq!(consumed(Ok(None)).unwrap(), 4);
        assert_eq!(consumed(Ok(Some(0))).unwrap(), 0);
        assert_eq!(consumed(Ok(Some(11))).unwrap(), 11);
        assert!(consumed(Err(unbound())).is_err());
    }

    #[test]
    fn a_host_starts_before_the_commit_that_woke_it_only_if_it_owes_nothing_earlier() {
        let woken = Woken { quiet_through: Version(89), consumed: Version(20) };
        let start = |complete| woken.start(true, Version(complete), Version(5), |after| (after < Version(89)).then_some(Version(89)));
        assert_eq!(start(10), MemberStart::OwesEarlier { through: Version(20) }, "the host consumed ahead of its cursor");
        assert_eq!(start(20), MemberStart::After(Version(89)));
        assert_eq!(start(50), MemberStart::After(Version(89)));
        assert_eq!(start(95), MemberStart::OwnCursor, "its own cursor is as good");
        assert_eq!(woken.start(true, Version(20), Version(5), |_| None), MemberStart::OwnCursor, "a restore or a definition lies in between");
    }

    #[test]
    fn a_host_that_never_consumed_reads_the_definition_of_its_enrollment() {
        let woken = Woken { quiet_through: Version(89), consumed: Version(4) };
        let start = woken.start(true, Version(4), Version(5), |after| { assert_eq!(after, Version(5)); Some(Version(89)) });
        assert_eq!(start, MemberStart::After(Version(89)));
    }

    #[test]
    fn a_retired_wake_or_earlier_debt_never_probes_for_a_jump() {
        let woken = Woken { quiet_through: Version(89), consumed: Version(20) };
        let start = |retained, complete| woken.start(retained, Version(complete), Version(5), |_| unreachable!());
        assert_eq!(start(false, 20), MemberStart::OwnCursor);
        assert_eq!(start(false, 19), MemberStart::OwnCursor);
        assert_eq!(start(true, 19), MemberStart::OwesEarlier { through: Version(20) });
    }
}
