//! Merge admitted streams for a consumer that acknowledges whole commits.
//! Native sources supply the retained size of each fragment. A wire page
//! already paid for its shared images and supplies zero additional bytes.

use std::collections::{BTreeMap, BTreeSet};

use super::{ChangeLimits, delivery, group_limit};

struct Group<T> {
    entries: Vec<T>,
    bytes: u128,
}

/// A transient prefix of complete groups. Submit every source's coverage,
/// including a source that yielded no rows. The caller validates each page
/// against the same opening cursor before projection and finishes split
/// commits before acknowledging them.
pub struct WholeWindow<T> {
    through: u64,
    contributed: bool,
    groups: BTreeMap<u64, Group<T>>,
    first_omitted: Option<u64>,
    limits: ChangeLimits,
    bytes: u128,
}

impl<T> WholeWindow<T> {
    pub fn new(ceiling: u64, limits: ChangeLimits) -> Self {
        Self { through: ceiling, contributed: false, groups: BTreeMap::new(), first_omitted: None, limits, bytes: 0 }
    }

    /// An admitted source can shorten the window even if its projection is empty.
    pub fn cover(&mut self, through: u64) {
        self.contributed = true;
        if !delivery::shortens(Some(self.through), through) { return; }
        self.through = through;
        while self.groups.last_key_value().is_some_and(|(&at, _)| at > self.through) {
            if let Some((_, group)) = self.groups.pop_last() {
                self.bytes -= group.bytes;
            }
        }
    }

    /// Common coverage before applying the output page limit. An opening
    /// ceiling alone is never evidence that a source completed its walk.
    pub fn through(&self) -> Option<u64> { self.contributed.then_some(self.through) }

    /// Return the tighter bound to drain if the page stopped inside a
    /// selected commit. An over-read strictly past the bound is complete.
    pub fn page(&mut self, through: u64, partial: bool, upper: u64) -> Option<u64> {
        if delivery::needs_drain(through, partial, upper) { return Some(through); }
        self.cover(delivery::intersect_source(through, upper));
        None
    }

    /// Project a host control once at a covered position. Its bytes have
    /// already been accounted for by the reader's aggregate work budget.
    pub fn control(&mut self, at: u64, entry: T, same: impl Fn(&T, &T) -> bool) {
        if !self.contributed || at > self.through || self.first_omitted.is_some_and(|stop| at >= stop) { return; }
        if let Some(group) = self.groups.get_mut(&at) {
            if !group.entries.iter().any(|prior| same(prior, &entry)) { group.entries.insert(0, entry); }
        } else {
            self.push(at, entry, 0);
        }
    }

    /// Sources may arrive in any order. Drop only a suffix, since another
    /// source can still deliver earlier commits and more pieces of a group.
    /// The first whole commit always fits the merge target. Its individual
    /// transport pages must still have passed their hard admission limits.
    pub fn push(&mut self, at: u64, entry: T, bytes: usize) {
        if at > self.through || self.first_omitted.is_some_and(|stop| at >= stop) {
            return;
        }
        let group = self.groups.entry(at).or_insert_with(|| Group { entries: Vec::new(), bytes: 0 });
        group.entries.push(entry);
        group.bytes += bytes as u128;
        self.bytes += bytes as u128;
        while delivery::would_truncate(self.groups.len().saturating_sub(1), group_limit(self.limits.groups))
            || (self.groups.len() > 1 && self.bytes > self.limits.byte_limit() as u128)
        {
            let Some((at, group)) = self.groups.pop_last() else { break };
            self.first_omitted = Some(at);
            self.bytes -= group.bytes;
        }
    }

    /// A quiet suffix is covered unless a group within that suffix had to
    /// be left for another page. Stable order keeps the pieces of a receipt
    /// together. Use a constant key for a stream already in delivery order.
    pub fn finish<K: Ord>(self, key: impl Fn(&T) -> K) -> (u64, Vec<(u64, Vec<T>)>) {
        self.finish_by(|left, right| key(left).cmp(&key(right)))
    }

    /// Stable order for borrowed receipt keys, without allocating per comparison.
    pub fn finish_receipts<K: Ord>(self, key: impl Fn(&T) -> Option<&K>) -> (u64, Vec<(u64, Vec<T>)>) {
        self.finish_by(|left, right| key(left).cmp(&key(right)))
    }

    fn finish_by(self, compare: impl Fn(&T, &T) -> std::cmp::Ordering) -> (u64, Vec<(u64, Vec<T>)>) {
        let last = self.groups.last_key_value().map_or(self.through, |(&at, _)| at);
        let through = delivery::coverage_end(self.through, self.first_omitted, last);
        let groups = self.groups.into_iter().map(|(at, mut group)| {
            group.entries.sort_by(&compare);
            (at, group.entries)
        }).collect();
        (through, groups)
    }
}

/// Collapse overlapping interests only after projection. Every registration
/// can claim an output slot once, preserving repeated identical fragments
/// from the same receipt. Equality includes the caller's disclosed evidence.
pub fn coalesce<K: Ord, T: Eq>(selected: impl IntoIterator<Item = (u64, K, T)>) -> Vec<T> {
    let mut entries = Vec::new();
    let mut slots = BTreeMap::<K, Vec<usize>>::new();
    let mut claimed = BTreeSet::new();
    for (interest, key, entry) in selected {
        let positions = slots.entry(key).or_default();
        if positions.iter().any(|&i| entries.get(i) == Some(&entry) && claimed.insert((i, interest))) {
            continue;
        }
        positions.push(entries.len());
        claimed.insert((entries.len(), interest));
        entries.push(entry);
    }
    entries
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quiet_suffix_stops_only_for_an_omission_in_the_common_window() {
        assert_eq!(delivery::coverage_end(7, Some(7), 3), 3);
        assert_eq!(delivery::coverage_end(7, Some(8), 3), 7);
        assert_eq!(delivery::coverage_end(7, None, 3), 7);
        assert_eq!(delivery::ceiling(5, None, 4), None);
        assert_eq!(delivery::ceiling(5, Some(9), 5), Some(5));
        assert_eq!(delivery::ceiling(0, Some(0), u64::MAX), Some(0));
    }

    #[test]
    fn shorter_quiet_coverage_can_hide_a_budget_cut_but_never_fill_a_gap() {
        let merge = |quiet| {
            let mut page = WholeWindow::new(12, ChangeLimits { groups: 2, ..Default::default() });
            page.push(9, (1, 'a'), 0);
            page.push(4, (2, 'b'), 0);
            page.push(3, (1, 'c'), 0);
            page.push(4, (1, 'd'), 0);
            page.push(4, (1, 'e'), 0);
            page.cover(quiet);
            page.cover(11);
            page.finish(|entry| entry.0)
        };
        let groups = vec![(3, vec![(1, 'c')]), (4, vec![(1, 'd'), (1, 'e'), (2, 'b')])];
        assert_eq!(merge(8), (8, groups.clone()));
        assert_eq!(merge(9), (4, groups));
        assert_eq!(merge(2), (2, Vec::new()));
    }

    #[test]
    fn an_earlier_source_can_displace_a_full_group_but_never_split_it() {
        let mut page = WholeWindow::new(10, ChangeLimits { bytes: 6, ..Default::default() });
        page.push(8, 'a', 2);
        page.push(5, 'b', 4);
        page.push(5, 'c', 4);
        page.push(7, 'd', 1);
        assert_eq!(page.finish(|_| ()), (5, vec![(5, vec!['b', 'c'])]));
    }

    #[test]
    fn overlapping_interests_preserve_fragment_multiplicity_and_distinct_receipts() {
        let selected = [(0, 7, 'a'), (1, 7, 'a'), (1, 7, 'a'), (0, 7, 'a'), (1, 8, 'a'), (0, 8, 'b')];
        assert_eq!(coalesce(selected), ['a', 'a', 'a', 'b']);
    }
}
