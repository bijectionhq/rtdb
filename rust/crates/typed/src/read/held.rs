//! The sections of one index a read holds over the places it selects.
//!
//! Every index key leads with its ordered place, so a place's entries are one contiguous key run.
//! A window enclosing two sought ranges also encloses every place and every unsought prefix between them.
//! A reader that sees every row may hold such a window: what lies between costs it work but reveals nothing.
//! Any other reader holds only windows that the scope it reads under admits whole, so a section of an excluded place or
//! an unadmitted label prefix is never opened, charged or merged, and contributes nothing to the read's admission.

use std::collections::BTreeSet;

use rtdb_index::{ranked_sections::RankedSectionsAtPlace, router::CommittedRouter, section::{IndexRead, SectionKey}};
use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place},
};

use super::{OwnerSectionSource, RankedPageSource, ReadSections, SectionSource};

/// How far a held window may reach beyond the read's sought ranges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reach {
    /// The reader sees every row of the table: one window encloses every sought range.
    Enclosing,
    /// The reader sees each selected place whole: one window per place encloses that place's sought ranges.
    Places,
    /// Each sought range holds only rows the reader sees, and nothing between two of them need: one window per range.
    Ranges,
}

/// Disjoint windows covering `ranges` within `reach`, in key order.
pub(crate) fn windows(ranges: &[KeyRange], reach: Reach) -> Vec<KeyRange> {
    let mut sorted: Vec<&KeyRange> = ranges.iter().collect();
    sorted.sort_unstable();
    let mut windows: Vec<(KeyRange, Option<Vec<u8>>)> = Vec::new();
    for (lo, hi) in sorted {
        let place = match reach {
            Reach::Places => split_ordered_place(lo).map(|(place, _)| place),
            Reach::Enclosing | Reach::Ranges => None,
        };
        let joins = |(window, at): &(KeyRange, Option<Vec<u8>>)| match reach {
            Reach::Enclosing => true,
            Reach::Places => *at == place || overlaps(window, lo),
            Reach::Ranges => overlaps(window, lo),
        };
        match windows.last_mut() {
            Some(last) if joins(last) => {
                if !last.0.1.is_empty() && (hi.is_empty() || hi > &last.0.1) { last.0.1.clone_from(hi); }
            }
            _ => windows.push(((lo.clone(), hi.clone()), place)),
        }
    }
    windows.into_iter().map(|(window, _)| window).collect()
}

/// Whether a range starting at `lo` begins inside `window`.
fn overlaps((_, hi): &KeyRange, lo: &[u8]) -> bool { hi.is_empty() || lo < hi.as_slice() }

fn contains((lo, hi): &KeyRange, range: &KeyRange) -> bool {
    lo <= &range.0 && (hi.is_empty() || (!range.1.is_empty() && range.1 <= *hi))
}

/// The part of `range` holding `place`'s entries.
fn place_window(place: &[u8], range: &KeyRange) -> Result<KeyRange> {
    let (lo, hi) = prefix_range(ordered_place(place));
    let lo = lo.max(range.0.clone());
    let hi = match (hi.is_empty(), range.1.is_empty()) {
        (true, _) => range.1.clone(),
        (false, true) => hi,
        (false, false) => hi.min(range.1.clone()),
    };
    if !hi.is_empty() && lo >= hi {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A selected place lies outside its ranked window"));
    }
    Ok((lo, hi))
}

/// Sections held over disjoint windows of one index.
pub(crate) struct Held<T> {
    windows: Vec<(KeyRange, T)>,
}

impl<T: ReadSections> Held<T> {
    /// Opens one window per [`windows`] of `ranges`.
    pub(crate) async fn open<S: SectionSource<Sections = T>>(
        captured: &S, key: &SectionKey, ranges: &[KeyRange], reach: Reach, budget: &mut S::Budget,
    ) -> Result<Self> {
        let mut held = Vec::new();
        for window in windows(ranges, reach) {
            let sections = captured.sections(key, &window, &[], budget).await?;
            held.push((window, sections));
        }
        Ok(Self { windows: held })
    }

    pub(crate) fn reads(&self) -> Reads<'_> {
        Reads { windows: self.windows.iter().map(|(window, held)| (window, held.read())).collect() }
    }
}

impl<T> Held<Vec<T>> {
    /// Opens each owner's sections over every window, as one additive set of partial reads.
    pub(crate) async fn open_owners<S: OwnerSectionSource<Sections = T>>(
        captured: &S, key: &SectionKey, ranges: &[KeyRange], reach: Reach, budget: &mut S::Budget,
    ) -> Result<Self> {
        let mut held = Vec::new();
        for window in windows(ranges, reach) {
            let owned = captured.owner_sections(key, &window, budget).await?;
            held.push((window, owned));
        }
        Ok(Self { windows: held })
    }

    /// Every owner's sections of every window. The windows are disjoint, so their reads add.
    pub(crate) fn sections(&self) -> impl Iterator<Item = &T> {
        self.windows.iter().flat_map(|(_, owned)| owned)
    }
}

static WHOLE: KeyRange = (Vec::new(), Vec::new());

/// The reads of held windows, each answering only for the ranges its window contains.
pub(crate) struct Reads<'s> {
    windows: Vec<(&'s KeyRange, IndexRead<'s>)>,
}

impl<'s> Reads<'s> {
    /// One read holding every range.
    pub(crate) fn whole(read: IndexRead<'s>) -> Self {
        Self { windows: vec![(&WHOLE, read)] }
    }

    /// The read whose window contains `range`.
    pub(crate) fn at(&self, range: &KeyRange) -> Result<&IndexRead<'s>> {
        let after = self.windows.partition_point(|(window, _)| window.0 <= range.0);
        after.checked_sub(1).map(|index| &self.windows[index])
            .filter(|(window, _)| contains(window, range))
            .map(|(_, read)| read)
            .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A sought range lies outside its held sections"))
    }
}

/// Ranked views held at each selected place.
pub(crate) struct HeldRanked<T> {
    windows: Vec<(BTreeSet<Vec<u8>>, T)>,
}

impl<T: ReadSections> HeldRanked<T> {
    /// One window over `range` at every place where the reader sees every row, otherwise one window per place.
    pub(crate) async fn open<S: RankedPageSource<Sections = T>>(
        captured: &S, key: &SectionKey, range: &KeyRange, places: &BTreeSet<Vec<u8>>, enclosing: bool,
        routers: &[CommittedRouter], budget: &mut S::Budget,
    ) -> Result<Self> {
        if enclosing {
            let sections = captured.sections(key, range, places, routers, budget).await?;
            return Ok(Self { windows: vec![(places.clone(), sections)] });
        }
        let mut windows = Vec::with_capacity(places.len());
        for place in places {
            let window = place_window(place, range)?;
            let at = BTreeSet::from([place.clone()]);
            let sections = captured.sections(key, &window, &at, routers, budget).await?;
            windows.push((at, sections));
        }
        Ok(Self { windows })
    }

    /// Each held place's views, in place order.
    pub(crate) fn sources(&self) -> Vec<RankedSectionsAtPlace<'_>> {
        self.windows.iter().flat_map(|(places, held)| {
            let sections = held.read();
            places.iter().map(move |place| RankedSectionsAtPlace { place, sections })
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_sections_still_contribute_every_selected_place_in_order() {
        struct Empty(rtdb_index::section::EraseMask);
        impl ReadSections for Empty {
            fn read(&self) -> IndexRead<'_> { IndexRead::new(&[], 0, &self.0) }
        }
        let held = HeldRanked { windows: vec![
            (BTreeSet::from([b"b".to_vec(), b"a".to_vec()]), Empty(Default::default())),
            (BTreeSet::from([b"c".to_vec()]), Empty(Default::default())),
        ] };
        let places: Vec<_> = held.sources().into_iter().map(|view| view.place).collect();
        assert_eq!(places, [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()]);
    }

    fn at(place: &[u8], suffix: &[u8]) -> KeyRange {
        let lo = [ordered_place(place).as_slice(), suffix].concat();
        let mut hi = lo.clone();
        hi.push(0xff);
        (lo, hi)
    }

    #[test]
    fn a_restricted_read_never_holds_a_window_between_its_places_or_ranges() {
        let ranges = [at(b"c", b"1"), at(b"a", b"2"), at(b"a", b"1"), at(b"c", b"3")];
        assert_eq!(windows(&ranges, Reach::Enclosing), vec![(at(b"a", b"1").0, at(b"c", b"3").1)]);
        assert_eq!(windows(&ranges, Reach::Places), vec![
            (at(b"a", b"1").0, at(b"a", b"2").1),
            (at(b"c", b"1").0, at(b"c", b"3").1),
        ]);
        assert_eq!(windows(&ranges, Reach::Ranges), vec![at(b"a", b"1"), at(b"a", b"2"), at(b"c", b"1"), at(b"c", b"3")]);
        let between = ordered_place(b"b");
        assert!(windows(&ranges, Reach::Places).iter().all(|window| !contains(window, &(between.clone(), between.clone()))));
    }

    #[test]
    fn overlapping_and_unbounded_ranges_merge_into_one_window() {
        let open = (ordered_place(b"a"), Vec::new());
        assert_eq!(windows(&[at(b"a", b"1"), open.clone()], Reach::Ranges), vec![open.clone()]);
        assert_eq!(windows(&[open.clone(), at(b"b", b"1")], Reach::Places), vec![open]);
    }

    #[test]
    fn a_place_window_is_the_part_of_the_range_holding_that_place() {
        let range = (ordered_place(b"a"), Vec::new());
        assert_eq!(place_window(b"b", &range).unwrap(), prefix_range(ordered_place(b"b")));
        let bounded = at(b"b", b"1");
        assert_eq!(place_window(b"b", &bounded).unwrap(), bounded);
        assert!(place_window(b"c", &bounded).is_err());
    }

    #[test]
    fn a_read_answers_only_for_ranges_its_window_contains() {
        let mask = rtdb_index::section::EraseMask::default();
        let read = IndexRead::new(&[], 0, &mask);
        let (first, second) = (at(b"a", b""), at(b"c", b""));
        let reads = Reads { windows: vec![(&first, read), (&second, read)] };
        assert!(reads.at(&at(b"a", b"1")).is_ok());
        assert!(reads.at(&at(b"c", b"1")).is_ok());
        assert!(reads.at(&at(b"b", b"1")).is_err());
        assert!(reads.at(&(first.0.clone(), second.1.clone())).is_err());
        assert!(Reads::whole(read).at(&(Vec::new(), Vec::new())).is_ok());
    }
}
