//! One whole-commit read under one immutable database opening.
//! Projection can withhold an event. It cannot change its order, completeness,
//! or the boundary that every registration must reach before acknowledgement.
use std::{collections::BTreeMap, num::NonZeroU64};

use rtdb_typed::{
    changes::{
        ChangeCursor, ChangeGroup, ChangeLimits, Changes, LastRestore, RangeCompleteness, ReceiptedChange,
        assembly::{Refused, Work, intersect_source}, page::{self, InvalidPage}, whole::WholeWindow,
    },
    interest::Selection,
};
use rtdb_value::{coord::{TimedCut, Version}, error::Anomaly, labels::ReaderScope, timestamp::Timestamp};

use super::{FeedSpan, MemoryDatabase, RegisteredWitness, WitnessChanges};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;

pub enum Source<'a> {
    Rows(Selection),
    Positioned(&'a RegisteredWitness),
}

pub struct Window<'a> {
    pub after: Version,
    pub through: Version,
    pub limits: ChangeLimits,
    pub sources: Vec<Source<'a>>,
    pub scope: &'a ReaderScope,
    pub now: Timestamp,
    pub holds_nothing: bool,
    /// Also includes the work of opening the catalog and registrations.
    pub work: Work,
}

/// A registration is identified by its zero-based index in the window.
/// Two registrations can name the same rows with different projections.
pub struct Merged<T> {
    pub through: TimedCut,
    pub groups: Vec<ChangeGroup<T>>,
    pub ranges: Vec<(usize, RangeCompleteness)>,
}

#[derive(Debug)]
pub enum ReadError<E> {
    Source(Anomaly),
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
        if database != self.id { return Err(InvalidPage::Window); }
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
                let position = through.basis.position();
                let stored = self.history.get(&position).ok_or(InvalidPage::Window)?;
                if self.timed_cut(position, &stored.state) != *through { return Err(InvalidPage::Window); }
                Ok(Some(*through))
            }
        }
    }

    /// Drain incomplete groups before intersecting the registrations' coverage.
    /// A marker remains provisional until every other registration has also
    /// passed the erase check. A projection must be side-effect free: only
    /// entries in the returned prefix are authorized for delivery.
    pub fn merged_changes<T, E>(
        &self, window: Window<'_>,
        mut project: impl FnMut(usize, TimedCut, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<FeedSpan<Merged<T>>, ReadError<E>> {
        let Window { after, through, limits, sources, scope, now, holds_nothing, mut work } = window;
        if !feed_step::open_window(after.0, through.0, self.head, sources.len())
            || (holds_nothing && sources.iter().any(|source| matches!(source, Source::Positioned(_))))
        {
            return Err(ReadError::Admission(InvalidPage::Window));
        }
        let start = ChangeCursor::Commit(after);
        self.require_live().map_err(ReadError::Source)?;
        if self.is_feed_expired(after.0) {
            return Ok(FeedSpan::Expired(self.expired_feed(
                start, scope, rtdb_typed::changes::WhyEnded::Unread { readable: self.retention.floor },
            )));
        }
        let mut merged = WholeWindow::new(through.0, limits);
        let mut restored = None;
        let mut ranges = RangeEvidence::default();
        for (index, source) in sources.iter().enumerate() {
            work.charge(0, 1).map_err(ReadError::Work)?;
            let mut cursor = start;
            let mut upper = through.0;
            loop {
                // A positioned witness reads to its first invalidation or
                // the opening head. Admit that entire reply before clipping.
                let (answer, limit) = match source {
                    Source::Positioned(witness) => match self.positioned_witness_changes(
                        witness, cursor, limits, scope, now,
                    ).map_err(ReadError::Source)? {
                        WitnessChanges::Page(page) => (page, self.head),
                        WitnessChanges::Invalidated(at) => {
                            work.charge(0, 1).map_err(ReadError::Work)?;
                            merged.cover(feed_step::witness_end(after.0, at.0, upper));
                            break;
                        }
                    },
                    Source::Rows(selection) => {
                        let page = self.ordinary_changes(
                            holds_nothing.then_some(self.head), cursor, Some(upper), limits, selection, scope,
                        ).map_err(ReadError::Source)?;
                        (page, upper)
                    }
                };
                self.admit_change_page(self.id, cursor, limit, limits, &answer).map_err(ReadError::Admission)?;
                match answer {
                    Changes::Expired(feed) => return Ok(FeedSpan::Expired(feed)),
                    Changes::Restored { cap, at, cap_time } => {
                        let marker = LastRestore { cap, at, cap_time };
                        if restored.is_some_and(|prior| prior != marker) {
                            return Err(ReadError::Admission(InvalidPage::Window));
                        }
                        restored = Some(marker);
                        break;
                    }
                    Changes::Page { through: cut, cursor: next, groups, range_completeness } => {
                        work.native_page(&groups, &range_completeness, std::mem::size_of::<(NonZeroU64, T)>())
                            .map_err(ReadError::Work)?;
                        ranges.bind_ranges(index, range_completeness).map_err(ReadError::Admission)?;
                        for group in groups.into_iter().take_while(|group| group.at.0 <= upper) {
                            let stored = self.history.get(&group.at.0).ok_or(ReadError::Admission(InvalidPage::Group))?;
                            let stamp = self.timed_cut(group.at.0, &stored.state);
                            for entry in group.events {
                                let charge = page::change_bytes(&entry.change);
                                let ordinal = entry.receipt.ordinal;
                                if let Some(value) = project(index, stamp, entry).map_err(ReadError::Projection)? {
                                    merged.push(group.at.0, (ordinal, value), charge);
                                }
                            }
                        }
                        let Some(drain) = merged.page(cut.basis.position(), next.ordinal().is_some(), upper) else { break };
                        cursor = next;
                        upper = drain;
                    }
                }
            }
        }
        if let Some(marker) = restored { return Ok(FeedSpan::Restored(marker)); }
        if merged.through().is_none() { return Err(ReadError::Admission(InvalidPage::Window)); }
        let (stop, ordered) = merged.finish_receipts(|(ordinal, _)| Some(ordinal));
        let groups = ordered.into_iter().map(|(at, events)| ChangeGroup {
            at: Version(at), events: events.into_iter().map(|(_, value)| value).collect(),
        }).collect();
        let ranges = ranges.release_ranges(stop);
        let end = self.history.get(&stop).ok_or(ReadError::Admission(InvalidPage::Window))?;
        Ok(FeedSpan::Covered(Merged { through: self.timed_cut(stop, &end.state), groups, ranges }))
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
