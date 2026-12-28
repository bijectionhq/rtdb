//! One whole-commit read under one immutable database opening.
//! Projection can withhold an event. It cannot change its order, completeness,
//! or the boundary that every registration must reach before acknowledgement.
use std::{collections::BTreeMap, num::NonZeroU64};

use rtdb_typed_model::{
    changes::{ChangeCursor, ChangeGroup, ChangeLimits, Changes, ExpiredFeed, LastRestore, RangeCompleteness, ReceiptedChange, assembly::intersect_source, page::{self, InvalidPage}},
    interest::Selection,
};
use rtdb_typed_model::changes::{assembly::{Refused, Work}, whole::WholeWindow};
use {rtdb_storage_encoding::coord::{TimedCut, Version}, rtdb_value::{error::Anomaly, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

use super::{FeedSpan, MemoryDatabase, RegisteredWitness, WitnessVerdict};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod feed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feeds_w43_step;

use feeds_w43_step::Conclusion;

pub enum Source<'a> {
    Rows(Selection),
    /// The registration itself records whether the witness captured rows.
    Witness(&'a RegisteredWitness),
}

pub struct Window<'a> {
    pub after: Version,
    pub through: Version,
    pub limits: ChangeLimits,
    pub sources: Vec<Source<'a>>,
    pub scope: &'a ScopeFilter,
    pub now: Timestamp,
    /// Also includes the work of opening the catalog and registrations.
    pub work: Work,
}

/// A registration is identified by its zero-based index in the window.
/// Two registrations can name the same rows with different projections.
pub enum Delivery<T> {
    Page(Merged<T>),
    /// Deliver only this notice, remove the registration and read again
    /// from the same cursor. The source index breaks ties in caller order.
    Invalidated { source: usize, observed: TimedCut },
}

pub struct Merged<T> {
    /// Earliest time premise of any stable witness at this opening.
    pub recheck_at: Option<Timestamp>,
    pub through: TimedCut,
    pub groups: Vec<ChangeGroup<T>>,
    pub ranges: Vec<(usize, RangeCompleteness)>,
}

#[derive(Debug)]
pub enum ReadError<E> {
    Source(Anomaly),
    Witness { source: usize, reason: Anomaly },
    Admission(InvalidPage),
    Work(Refused),
    Projection(E),
}

struct HeldRange {
    end: Option<Vec<u8>>,
    through: Version,
}

/// Private evidence from admitted pages. Only the complete common prefix may escape.
#[derive(Default)]
struct RangeEvidence(BTreeMap<(usize, Vec<u8>), HeldRange>);

impl RangeEvidence {
    fn bind_ranges(&mut self, source: usize, page: Vec<RangeCompleteness>) -> Result<(), InvalidPage> {
        use std::collections::btree_map::Entry;
        for RangeCompleteness { start, end, complete_through } in page {
            match self.0.entry((source, start)) {
                Entry::Vacant(slot) => { slot.insert(HeldRange { end, through: complete_through }); }
                Entry::Occupied(mut slot) => {
                    let prior = slot.get_mut();
                    let joined = feed_step::extend_range(prior.through.0, complete_through.0, prior.end == end)
                        .ok_or(InvalidPage::PartialEvidence)?;
                    prior.through = Version(joined);
                }
            }
        }
        Ok(())
    }

    fn release_ranges(self, stop: u64) -> Vec<(usize, RangeCompleteness)> {
        self.0.into_iter().map(|((source, start), HeldRange { end, through })| {
            let complete_through = Version(intersect_source(through.0, stop));
            (source, RangeCompleteness { start, end, complete_through })
        }).collect()
    }
}

impl MemoryDatabase {
    /// Judge the complete native response, including events beyond a caller's projection.
    /// The caller can additionally bind a returned cut to its own writer envelope.
    pub fn admit_change_page(
        &self, database: [u8; 16], after: ChangeCursor, ceiling: u64, limits: ChangeLimits, reply: &Changes,
    ) -> Result<Option<TimedCut>, InvalidPage> {
        if database != self.id || self.birth.excludes(after.version().0) { return Err(InvalidPage::Window); }
        match reply {
            Changes::Expired(_) => Ok(None),
            Changes::Restored { cap, at, .. } => {
                if !feed_step::restore_here(cap.0, after.version().0, at.0, self.head) {
                    return Err(InvalidPage::Window);
                }
                Ok(None)
            }
            Changes::Page { through, cursor, groups, range_completeness } => {
                let upper = intersect_source(ceiling, self.head);
                page::native(database, after, upper, limits, through.basis, *cursor, groups, range_completeness)?;
                self.require_native_stamps(*through, groups)?;
                Ok(Some(*through))
            }
        }
    }

    fn require_native_stamps(&self, through: TimedCut, groups: &[ChangeGroup<ReceiptedChange>]) -> Result<(), InvalidPage> {
        if !self.admits_stamp(through) { return Err(InvalidPage::Window); }
        if groups.iter().any(|group| self.retained_stamp(group.at.0).is_none()) { return Err(InvalidPage::Group); }
        Ok(())
    }

    /// Drain incomplete groups before intersecting the registrations' coverage.
    /// A marker remains provisional until every other registration has also
    /// passed the erase check. A projection must be side-effect free: only
    /// entries in the returned prefix are authorized for delivery.
    pub fn merged_changes<T, E>(
        &self, window: Window<'_>,
        mut project: impl FnMut(usize, TimedCut, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<FeedSpan<Delivery<T>>, ReadError<E>> {
        let Window { after, through, ref sources, scope, .. } = window;
        if self.birth.excludes(after.0) || self.birth.excludes(through.0)
            || !feed_step::open_window(after.0, through.0, self.head, sources.len())
        {
            return Err(ReadError::Admission(InvalidPage::Window));
        }
        self.require_ordinary_history().map_err(ReadError::Source)?;
        if self.is_feed_expired(after.0) {
            return Ok(FeedSpan::Expired(self.expired_feed(
                ChangeCursor::Commit(after), scope, rtdb_typed_model::changes::WhyEnded::Unread { readable: self.retention.floor },
            )));
        }
        let mut merge = FeedMerge::new(self, &window);
        for (index, source) in sources.iter().enumerate() {
            if let Some(feed) = merge.read_source(index, source, &mut project)? {
                return Ok(FeedSpan::Expired(feed));
            }
        }
        merge.finish()
    }
}

/// Evidence stays private to this read until all registrations have passed the erase check.
struct FeedMerge<'a, 's, T> {
    db: &'a MemoryDatabase,
    window: &'a Window<'s>,
    work: Work,
    merged: WholeWindow<(NonZeroU64, T)>,
    ranges: RangeEvidence,
    restored: Option<LastRestore>,
    ended: Option<(usize, Anomaly)>,
    ready: Option<(u64, usize)>,
    recheck_at: Option<Timestamp>,
}

impl<'a, 's, T> FeedMerge<'a, 's, T> {
    fn new(db: &'a MemoryDatabase, window: &'a Window<'s>) -> Self {
        Self {
            db, window, work: window.work, merged: WholeWindow::new(window.through.0, window.limits),
            ranges: RangeEvidence::default(), restored: None, ended: None, ready: None, recheck_at: None,
        }
    }

    fn record_restore(&mut self, marker: LastRestore) -> Result<(), InvalidPage> {
        if self.restored.is_some_and(|prior| prior != marker) { return Err(InvalidPage::Window); }
        self.restored = Some(marker);
        Ok(())
    }

    fn read_source<E>(
        &mut self, index: usize, source: &Source<'_>,
        project: &mut impl FnMut(usize, TimedCut, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<Option<ExpiredFeed>, ReadError<E>> {
        self.work.charge(0, 1).map_err(ReadError::Work)?;
        let mut upper = self.window.through.0;
        if let Source::Witness(witness) = source {
            // Continuity precedes the verdict even for a witness that captures no rows.
            let start = ChangeCursor::Commit(self.window.after);
            match self.db.admit_feed_span(super::FeedOpening::Live, start, Some(upper), super::CHANGE_WINDOW,
                witness.0.rows(), self.window.scope).map_err(ReadError::Source)?
            {
                FeedSpan::Expired(feed) => return Ok(Some(feed)),
                FeedSpan::Restored(marker) => {
                    self.record_restore(marker).map_err(ReadError::Admission)?;
                    return Ok(None);
                }
                FeedSpan::Covered(end) => upper = end,
            }
            let Some(end) = self.witness_limit(index, witness, upper) else { return Ok(None) };
            upper = end;
        }
        self.drain_pages(index, source, upper, project)
    }

    fn witness_limit(&mut self, index: usize, witness: &RegisteredWitness, mut upper: u64) -> Option<u64> {
        let after = self.window.after.0;
        match self.db.witness_verdict(witness, self.window.scope, self.window.now) {
            Err(reason) => {
                self.ended.get_or_insert((index, reason));
                return None;
            }
            Ok(WitnessVerdict::Stable { recheck_at }) => {
                let earliest = feeds_w43_step::first_recheck(self.recheck_at.map(|t| t.0), recheck_at.map(|t| t.0));
                self.recheck_at = earliest.map(Timestamp);
            }
            Ok(WitnessVerdict::Invalidated(at)) => {
                let drained = witness.0.drained(after, false, at.0);
                if let Some(choice) = feeds_w43_step::ready_notice(self.ready, at.0, index, upper, drained) {
                    self.ready = Some(choice);
                    return None;
                }
                upper = feed_step::witness_end(after, at.0, upper);
            }
        }
        if witness.0.rows().is_none() {
            self.merged.cover(upper);
            return None;
        }
        Some(upper)
    }

    fn drain_pages<E>(
        &mut self, index: usize, source: &Source<'_>, mut upper: u64,
        project: &mut impl FnMut(usize, TimedCut, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<Option<ExpiredFeed>, ReadError<E>> {
        let mut cursor = ChangeCursor::Commit(self.window.after);
        let limits = self.window.limits;
        let scope = self.window.scope;
        loop {
            let answer = match source {
                Source::Witness(witness) => self.db.change_page(cursor, Some(upper), limits,
                    witness.0.rows(), witness.0.evidence.selection().valid, scope),
                Source::Rows(selection) => self.db.changes(cursor, Some(upper), limits, selection, scope),
            }.map_err(ReadError::Source)?;
            self.db.admit_change_page(self.db.id, cursor, upper, limits, &answer).map_err(ReadError::Admission)?;
            match answer {
                Changes::Expired(feed) => return Ok(Some(feed)),
                Changes::Restored { cap, at, cap_time } => {
                    self.record_restore(LastRestore { cap, at, cap_time }).map_err(ReadError::Admission)?;
                    return Ok(None);
                }
                Changes::Page { through: cut, cursor: next, groups, range_completeness } => {
                    self.work.native_page(&groups, &range_completeness, std::mem::size_of::<(NonZeroU64, T)>())
                        .map_err(ReadError::Work)?;
                    self.ranges.bind_ranges(index, range_completeness).map_err(ReadError::Admission)?;
                    self.project_groups(index, upper, groups, project)?;
                    let Some(drain) = self.merged.page(cut.basis.position(), next.ordinal().is_some(), upper) else { return Ok(None) };
                    cursor = next;
                    upper = drain;
                }
            }
        }
    }

    fn project_groups<E>(
        &mut self, index: usize, upper: u64, groups: Vec<ChangeGroup<ReceiptedChange>>,
        project: &mut impl FnMut(usize, TimedCut, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<(), ReadError<E>> {
        for group in groups.into_iter().take_while(|group| group.at.0 <= upper) {
            let stored = self.db.history.get(&group.at.0).ok_or(ReadError::Admission(InvalidPage::Group))?;
            let stamp = self.db.timed_cut(group.at.0, &stored.state);
            for entry in group.events {
                let charge = page::change_bytes(&entry.change);
                let ordinal = entry.receipt.ordinal;
                if let Some(value) = project(index, stamp, entry).map_err(ReadError::Projection)? {
                    self.merged.push(group.at.0, (ordinal, value), charge);
                }
            }
        }
        Ok(())
    }

    fn finish<E>(self) -> Result<FeedSpan<Delivery<T>>, ReadError<E>> {
        match feeds_w43_step::conclude(self.restored, self.ended, self.ready) {
            Conclusion::Restored(marker) => return Ok(FeedSpan::Restored(marker)),
            Conclusion::Ended((source, reason)) => return Err(ReadError::Witness { source, reason }),
            Conclusion::Notice(at, source) => {
                let observed = self.db.retained_stamp(at).ok_or(ReadError::Admission(InvalidPage::Window))?;
                return Ok(FeedSpan::Covered(Delivery::Invalidated { source, observed }));
            }
            Conclusion::Page => {}
        }
        if self.merged.through().is_none() { return Err(ReadError::Admission(InvalidPage::Window)); }
        let (stop, ordered) = self.merged.finish_receipts(|(ordinal, _)| Some(ordinal));
        let groups = ordered.into_iter().map(|(at, events)| ChangeGroup {
            at: Version(at), events: events.into_iter().map(|(_, value)| value).collect(),
        }).collect();
        let ranges = self.ranges.release_ranges(stop);
        let through = self.db.retained_stamp(stop).ok_or(ReadError::Admission(InvalidPage::Window))?;
        Ok(FeedSpan::Covered(Delivery::Page(Merged { through, groups, ranges, recheck_at: self.recheck_at })))
    }
}

#[cfg(test)]
#[test]
fn repeated_ranges_require_the_same_end_per_registration_and_release_only_the_common_prefix() {
    let range = |end: Option<u8>, through| RangeCompleteness {
        start: vec![1], end: end.map(|byte| vec![byte]), complete_through: Version(through),
    };
    let mut ranges = RangeEvidence::default();
    ranges.bind_ranges(0, vec![range(Some(2), 5), range(Some(2), 8), range(Some(2), 4)]).unwrap();
    ranges.bind_ranges(1, vec![range(None, 3)]).unwrap();
    assert_eq!(ranges.release_ranges(7), vec![(0, range(Some(2), 7)), (1, range(None, 3))]);

    let mut changed = RangeEvidence::default();
    changed.bind_ranges(0, vec![range(Some(2), 5)]).unwrap();
    assert_eq!(changed.bind_ranges(0, vec![range(None, 6)]), Err(InvalidPage::PartialEvidence));
    assert_eq!(changed.bind_ranges(0, vec![range(Some(3), 5)]), Err(InvalidPage::PartialEvidence));
}
