//! Passive accumulation after page admission and before acknowledgement.
//! The caller owns authorization, row projection, stamps and evidence joins.
//! A turn owns one allowance across all pages and sources, including work
//! later dropped by projection or intersection. A refusal releases no cursor.

use super::{MAX_BYTES, MAX_EVENTS};
pub use super::delivery::{ceiling, intersect_source};

/// Order of two admitted deliveries inside the same commit.
pub trait DeliveryPosition {
    fn precedes(&self, next: &Self) -> bool;
}

#[path = "assembly_page_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod assembly_page_step;
pub use assembly_page_step::{Refused, Work};

/// Allow a decoded page beside its unfinished predecessor. The byte charge
/// includes projected expansion (each reference to a shared row counts).
/// The item ceiling also bounds empty reads, tiny pieces and quiet sources.
pub const ASSEMBLY_BYTES: usize = 2 * MAX_BYTES;
pub const ASSEMBLY_ITEMS: usize = 16 * MAX_EVENTS;
const LIMITS: Work = Work { bytes: ASSEMBLY_BYTES, items: ASSEMBLY_ITEMS };

impl Work {
    pub fn charge(&mut self, bytes: usize, items: usize) -> Result<(), Refused> {
        assembly_page_step::charge(self, Work { bytes, items }, LIMITS)
    }

    /// Count all native pieces before projecting, including repeated
    /// receipts and entries past the shared frontier.
    pub fn native_page(
        &mut self, groups: &[crate::changes::ChangeGroup<crate::changes::ReceiptedChange>],
        ranges: &[crate::changes::RangeCompleteness], projected_event: usize,
    ) -> Result<(), Refused> {
        let mut cost = Self::default();
        for group in groups {
            for event in &group.events {
                let bytes = assembly_page_step::counted(crate::changes::page::change_bytes(&event.change), projected_event);
                cost.charge(bytes, assembly_page_step::counted(event.change.before.len(), 1))?;
            }
        }
        for range in ranges {
            let end = range.end.as_ref().map(|end| end.len());
            cost.charge(assembly_page_step::range_bytes(range.start.len(), end, std::mem::size_of_val(range)), 1)?;
        }
        self.page(cost)
    }

    /// The caller charges each event and each read, even if it is filtered.
    pub fn page(&mut self, expanded: Self) -> Result<(), Refused> {
        assembly_page_step::charge_page(self, expanded, LIMITS)
    }
}

/// A caller-supplied cut carries its stamp and identity, compared together.
#[derive(Debug, Eq, PartialEq)]
pub struct Commit<C, E> {
    pub cut: C,
    pub events: Vec<E>,
}

pub struct Prefix<C, E, D> {
    pub after: u64,
    pub through: C,
    pub groups: Vec<Commit<C, E>>,
    pub evidence: D,
}

struct Tail<C, E, K, D> {
    group: Commit<C, E>,
    cursor: K,
    evidence: D,
    work: Work,
}

/// A consumer of admitted positioned pages. Only a committed prefix can
/// move the public watermark. The private cursor may name a later event.
pub struct Assembler<C, E, K, D> {
    covered: u64,
    tail: Option<Tail<C, E, K, D>>,
}

impl<C: Eq + Clone, E, K: DeliveryPosition, D: Copy> Assembler<C, E, K, D> {
    pub fn new(after: u64) -> Self { Self { covered: after, tail: None } }

    pub fn after_event(&self) -> Option<&K> { self.tail.as_ref().map(|tail| &tail.cursor) }

    /// Read and register against the private event cursor. Only completed
    /// prefixes are exposed to the consumer for acknowledgment.
    pub fn position(&self, at: impl FnOnce(&C) -> u64) -> u64 {
        assembly_page_step::standing(self.covered, self.tail.as_ref().map(|tail| at(&tail.group.cut)))
    }

    /// Include this charge when reserving decode expansion, before
    /// duplicating shared values. A complete prefix does not pay off a tail.
    pub fn retained(&self) -> Work {
        self.tail.as_ref().map_or(Work::default(), |tail| tail.work)
    }

    /// The page fold already checked exclusive receipt order, nonempty
    /// groups and the exact opening and closing event keys. Recheck the
    /// seam, including the cut's stamp, before moving any buffered events.
    /// Each projected event requires one item and at least its inline size.
    /// A decoder must also charge owned payloads and references before
    /// expansion. Those allocations are opaque to this generic accumulator.
    pub fn accept(
        &mut self, mut page: Prefix<C, E, D>, end: Option<K>, cost: Work,
        position: impl Fn(&C) -> u64, join: impl FnOnce(D, D) -> D,
    ) -> Result<Option<Prefix<C, E, D>>, Refused> {
        let opening = self.position(&position);
        let high = position(&page.through);
        let precedes = self.after_event().zip(end.as_ref()).map(|(prior, next)| prior.precedes(next));
        let moves = assembly_page_step::cursor_moves(self.tail.is_some(), precedes);
        assembly_page_step::seam(page.after, opening, high, moves)?;
        let mut charged = Work::default();
        charged.page(cost)?;
        let mut work = self.retained();
        work.charge(charged.bytes, charged.items)?;
        self.check_groups(&page, end.is_some(), cost, (opening, high), &position)?;
        self.join_tail(&mut page, opening, &position, join);
        // A later tail no longer owns earlier pages. Conservatively
        // retain the entire current page's charge with its final group.
        let work = assembly_page_step::tail_work(opening, high, charged, work);
        self.release(page, end, work, &position)
    }

    /// Check the page between `opening` and `high` against its price and the held tail. Nothing moves yet.
    fn check_groups(
        &self, page: &Prefix<C, E, D>, unfinished: bool, cost: Work, (opening, high): (u64, u64),
        position: &impl Fn(&C) -> u64,
    ) -> Result<(), Refused> {
        let mut last = None;
        let mut events = 0usize;
        for group in &page.groups {
            events = assembly_page_step::counted(events, group.events.len());
            let at = position(&group.cut);
            let same_cut = group.cut == page.through;
            assembly_page_step::next_group(group.events.is_empty(), at, opening, high, self.tail.is_some(), last, same_cut)?;
            last = Some(at);
        }
        assembly_page_step::pays(cost.items, cost.bytes, events, events.saturating_mul(std::mem::size_of::<E>()))?;
        assembly_page_step::closes(unfinished, last, high)?;
        let Some(tail) = &self.tail else { return Ok(()); };
        let first = page.groups.first().map(|first| (position(&first.cut), first.cut == tail.group.cut));
        assembly_page_step::meets_tail(opening, high, tail.group.cut == page.through, first)
    }

    /// Put the held tail before the events of the page, in one group with those of its commit.
    fn join_tail(
        &mut self, page: &mut Prefix<C, E, D>, opening: u64, position: &impl Fn(&C) -> u64,
        join: impl FnOnce(D, D) -> D,
    ) {
        let Some(mut tail) = self.tail.take() else { return; };
        page.evidence = join(page.evidence, tail.evidence);
        let continued = |group: &&mut Commit<C, E>| assembly_page_step::continues_tail(position(&group.cut), opening);
        if let Some(first) = page.groups.first_mut().filter(continued) {
            tail.group.events.append(&mut first.events);
            *first = tail.group;
        } else {
            page.groups.insert(0, tail.group);
        }
    }

    /// Hold back the commit that the page leaves unfinished, and give the whole ones before it.
    fn release(
        &mut self, mut page: Prefix<C, E, D>, end: Option<K>, work: Work, position: &impl Fn(&C) -> u64,
    ) -> Result<Option<Prefix<C, E, D>>, Refused> {
        if let Some(cursor) = end {
            let group = page.groups.pop().ok_or(Refused::Continuation)?;
            self.tail = Some(Tail { group, cursor, evidence: page.evidence, work });
            let Some(complete) = page.groups.last() else { return Ok(None); };
            page.through = complete.cut.clone();
        }
        page.after = self.covered;
        self.covered = position(&page.through);
        Ok(Some(page))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl DeliveryPosition for u8 {
        fn precedes(&self, next: &Self) -> bool { self < next }
    }

    type Cut = (u64, u64);
    type Pages = Assembler<Cut, u8, u8, u8>;

    fn prefix(after: u64, through: Cut, groups: &[(Cut, &[u8])], evidence: u8) -> Prefix<Cut, u8, u8> {
        Prefix {
            after, through, evidence,
            groups: groups.iter().map(|(cut, rows)| Commit { cut: *cut, events: rows.to_vec() }).collect(),
        }
    }

    fn pieces(count: usize) -> Work { Work { bytes: count, items: count } }

    fn take(
        pages: &mut Pages, input: Prefix<Cut, u8, u8>, end: Option<u8>, cost: Work,
    ) -> Result<Option<Prefix<Cut, u8, u8>>, Refused> {
        pages.accept(input, end, cost, |cut| cut.0, u8::max)
    }

    #[test]
    fn arbitrary_fragmentation_gives_the_same_prefix_at_the_final_cut() {
        let cut = (4, 9);
        let all = [2, 3, 5, 7, 11];
        for split in 1..all.len() {
            let mut reader = Pages::new(1);
            let first = prefix(1, cut, &[(cut, &all[..split])], 8);
            assert!(take(&mut reader, first, Some(1), pieces(split)).unwrap().is_none());
            let next = prefix(4, (7, 13), &[(cut, &all[split..]), ((6, 12), &[8])], 3);
            let actual = take(&mut reader, next, None, pieces(all.len() - split + 1)).unwrap().unwrap();
            let whole = prefix(1, (7, 13), &[(cut, &all), ((6, 12), &[8])], 8);
            assert_eq!(actual.groups, whole.groups);
            assert_eq!((actual.after, actual.through, actual.evidence), (1, (7, 13), 8));
            assert_eq!(reader.after_event(), None);
        }
    }

    #[test]
    fn refusal_preserves_the_unacknowledged_tail_and_never_joins_another_stamp() {
        let mut reader = Pages::new(1);
        let cost = Work { bytes: ASSEMBLY_BYTES - 1, items: 2 };
        let first = prefix(1, (4, 8), &[((3, 7), &[1]), ((4, 8), &[2])], 2);
        let whole = take(&mut reader, first, Some(7), cost).unwrap().unwrap();
        assert_eq!(whole.through, (3, 7));
        assert_eq!(whole.groups.len(), 1);
        let last = || prefix(4, (4, 8), &[((4, 8), &[3])], 4);
        assert!(matches!(take(&mut reader, last(), None, cost), Err(Refused::Bytes)));
        assert!(matches!(take(&mut reader, last(), Some(7), Work::default()), Err(Refused::Continuation)));
        assert!(matches!(take(&mut reader, last(), Some(6), pieces(1)), Err(Refused::Continuation)));
        assert_eq!(reader.position(|cut| cut.0), 4);
        let wrong = prefix(4, (5, 9), &[((4, 99), &[3])], 3);
        assert!(matches!(take(&mut reader, wrong, None, pieces(1)), Err(Refused::Commit)));
        assert_eq!(reader.after_event(), Some(&7));
        assert!(matches!(take(&mut reader, last(), None, Work::default()), Err(Refused::Commit)));
        let tail = take(&mut reader, last(), None, pieces(1)).unwrap().unwrap();
        assert_eq!(tail.groups[0].events, [2, 3]);
        assert_eq!((tail.after, tail.through), (3, (4, 8)));
    }

    #[test]
    fn quiet_sources_bound_the_union_and_only_truncation_loses_a_quiet_suffix() {
        assert_eq!(ceiling(5, Some(4), 7), None);
        assert_eq!(ceiling(5, Some(5), 7), Some(5));
        let merged = |limit| {
            let mut union = super::super::whole::WholeWindow::new(9, crate::changes::ChangeLimits { groups: limit, ..Default::default() });
            assert_eq!(union.page(5, true, 5), Some(5));
            assert_eq!(union.through(), None);
            union.push(2, (3, 9), 0);
            union.push(2, (1, 8), 0);
            union.push(2, (1, 7), 0);
            union.push(4, (4, 5), 0);
            union.push(6, (5, 6), 0);
            assert_eq!(union.page(9, true, 7), None);
            union.cover(5);
            union.cover(9);
            union.finish(|event| event.0)
        };
        let (end, groups) = merged(2);
        assert_eq!(end, 5);
        assert_eq!(groups, [(2, vec![(1, 8), (1, 7), (3, 9)]), (4, vec![(4, 5)])]);
        let (end, kept) = merged(1);
        assert_eq!(end, 2);
        assert_eq!(kept, groups[..1]);
    }

    #[test]
    fn the_first_page_can_spend_both_allowances_in_full() {
        let mut used = Work::default();
        used.page(Work { bytes: ASSEMBLY_BYTES, items: ASSEMBLY_ITEMS - 1 }).unwrap();
        assert_eq!(used, LIMITS);
    }

    #[test]
    fn a_page_pays_for_its_read_and_expansion_together() {
        let mut used = Work { bytes: ASSEMBLY_BYTES - 2, items: ASSEMBLY_ITEMS - 4 };
        let before = used;
        assert_eq!(used.page(Work { bytes: 2, items: usize::MAX }), Err(Refused::Items));
        assert_eq!(used, before);
        assert_eq!(used.page(Work { bytes: 3, items: 4 }), Err(Refused::Bytes));
        assert_eq!(used, before);
        used.page(Work { bytes: 2, items: 3 }).unwrap();
        assert_eq!(used, Work { bytes: ASSEMBLY_BYTES, items: ASSEMBLY_ITEMS });
    }

    #[test]
    fn work_exhaustion_includes_quiet_turns_and_fails_atomically() {
        let mut used = Work::default();
        used.charge(0, ASSEMBLY_ITEMS - 1).unwrap();
        used.page(Work::default()).unwrap();
        let before = used;
        assert_eq!(used.page(Work::default()), Err(Refused::Items));
        assert_eq!(used.charge(usize::MAX, 0), Err(Refused::Bytes));
        assert_eq!(used, before);
    }
}
