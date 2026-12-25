//! Which files and pages a read of keys and histories opens.
//!
//! A file or a page that is left out by mistake hides its versions from the read without a trace. So a read says once what it
//! looks for ([`Looks`]), a page says once what its metadata records ([`PageSeen`]), and [`Looks::opens`] is the only place
//! where the two are held against each other. It leaves a page out only where a recorded bound excludes every version that the
//! read looks for. A bound that is not recorded excludes nothing. The Verus area `page_choice` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_format::{iid_native::before, intervals_meet, key_bound::byte_bounds_meet, page_ids, selection_meets};
use rtdb_value::{id::Iid, timestamp::Timestamp};

use super::page_times::PageTimes;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::page_times::Held;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_format::{iid_block::{disjoint, selected}, iid_bounds::between, key_bound};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::lex;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What the metadata of a file records of one of its pages. What is None is not known.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) struct PageSeen<'p> {
    /// The least and the greatest prefix of the `_id` of its puts.
    pub(crate) keys: Option<(&'p [u8], &'p [u8])>,
    pub(crate) iids: Option<(Iid, Iid)>,
    pub(crate) times: PageTimes,
    /// The instant from which none of its versions is current, as [`current_until`] gives it.
    pub(crate) until: Option<i64>,
    /// Whether one of its versions may have an `_id`.
    pub(crate) names_keys: bool,
}

/// The rows that a read looks for.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Rows<'q> {
    /// Those with an id from the first one up to the second.
    Between(Iid, Iid),
    /// These, in increasing order.
    Each(&'q [Iid]),
    /// Those within one of these intervals, which are in increasing order and lie apart.
    Within(&'q [(Iid, Iid)]),
}

/// Only versions that are current somewhere from `floor` on.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct Standing {
    pub(crate) floor: i64,
    /// The read is at the head. At an earlier cut a version still stands that ends in the instant of the cut, where the one
    /// that closed it has a later position.
    pub(crate) head: bool,
}

/// What a read looks for on a page.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct Looks<'q> {
    /// Only versions with an `_id` in `[lo, hi)`. An empty `hi` leaves the range unbounded.
    pub(crate) keys: Option<(&'q [u8], &'q [u8])>,
    /// Only versions that have an `_id`.
    pub(crate) named: bool,
    pub(crate) rows: Rows<'q>,
    /// No version of a later system time.
    pub(crate) cut: Timestamp,
    pub(crate) standing: Option<Standing>,
    /// Only versions that are valid somewhere in `[from, to)`.
    pub(crate) valid: Option<(i64, i64)>,
    /// Only versions of this system time or a later one.
    pub(crate) since: Option<Timestamp>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// One stored version, as far as a read chooses by it.
pub(crate) ghost struct Stored {
    pub id: Seq<u8>,
    /// Its `_id`. A delete and an erase have none.
    pub key: Option<Seq<u8>>,
    pub times: Held,
    /// The earlier one of the end of its valid time and the instant at which another version closed it.
    pub until: int,
}

impl PageSeen<'_> {
    /// Whatever the page records is true of the version.
    pub(crate) open spec fn encloses(self, version: Stored) -> bool {
        &&& page_ids::admits(self.iids, version.id)
        &&& self.times.encloses(version.times)
        &&& (self.until matches Some(until) ==> version.until <= until)
        &&& (version.key matches Some(key) ==> self.names_keys
            && (self.keys matches Some(ends) ==> key_bound::encloses((ends.0@, ends.1@), key)))
    }
}

impl Rows<'_> {
    pub(crate) open spec fn has(self, id: Seq<u8>) -> bool {
        match self {
            Rows::Between(first, last) => between(first.0@, id, last.0@),
            Rows::Each(few) => exists|i: int| 0 <= i < few@.len() && (#[trigger] few@[i]).0@ == id,
            Rows::Within(spans) => exists|i: int| 0 <= i < spans@.len() && between((#[trigger] spans@[i]).0.0@, id, spans@[i].1.0@),
        }
    }

    /// The ids or the intervals that the read names are in increasing order.
    pub(crate) open spec fn ordered(self) -> bool {
        match self {
            Rows::Between(_, _) => true,
            Rows::Each(few) => selected(few@),
            Rows::Within(spans) => disjoint(spans@),
        }
    }
}

impl Standing {
    pub(crate) open spec fn admits(self, until: int) -> bool {
        if self.head { self.floor < until } else { self.floor <= until }
    }
}

impl Looks<'_> {
    pub(crate) open spec fn sound(self) -> bool { self.rows.ordered() }

    /// The read looks for the version.
    pub(crate) open spec fn wants(self, version: Stored) -> bool {
        &&& (self.named ==> version.key is Some)
        &&& (self.keys matches Some(range) ==> (version.key matches Some(key)
            && !lex::before(key, range.0@) && (range.1@.len() == 0 || lex::before(key, range.1@))))
        &&& self.rows.has(version.id)
        &&& version.times.system_from <= self.cut.0
        &&& (self.standing matches Some(standing) ==> standing.admits(version.until))
        &&& (self.valid matches Some(window) ==> window.0 < window.1 && version.times.meets(window.0, window.1))
        &&& (self.since matches Some(since) ==> since.0 <= version.times.system_from)
    }
}

/// An id is within the bounds of a file and within one of the windows of a read.
pub(crate) open spec fn sought(windows: Seq<(Iid, Iid)>, id: Seq<u8>) -> bool {
    exists|w: int| 0 <= w < windows.len() && between((#[trigger] windows[w]).0.0@, id, windows[w].1.0@)
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'q> Looks<'q> {
    /// A read at `cut` of every version of `rows`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.rows == rows, out.cut == cut,
        forall|version: Stored| rows.has(version.id) && version.times.system_from <= cut.0 ==> #[trigger] out.wants(version),
    ))]
    pub(crate) fn at(cut: Timestamp, rows: Rows<'q>) -> Self {
        Self { keys: None, named: false, rows, cut, standing: None, valid: None, since: None }
    }

    /// Whether `page` may hold a version that the read looks for.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.sound(),
        ensures !out ==> forall|version: Stored| #[trigger] page.encloses(version) ==> !self.wants(version),
    ))]
    pub(crate) fn opens(&self, page: &PageSeen<'_>) -> bool {
        if self.named && !page.names_keys { return false; }
        if let (Some((lo, hi)), Some((least, most))) = (self.keys, page.keys) {
            if !byte_bounds_meet((least, most), lo, hi) {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|version: Stored| #[trigger] page.encloses(version) implies !self.wants(version) by {
                        if self.wants(version) {
                            key_bound::a_key_in_range_keeps_its_page((least@, most@), version.key->Some_0, lo@, hi@);
                        }
                    }
                }
                return false;
            }
        }
        if !self.rows.meet(page.iids) { return false; }
        if !page.times.may_show_at(self.cut) { return false; }
        if let (Some(standing), Some(until)) = (self.standing, page.until) {
            if !standing.reaches(until) { return false; }
        }
        if let Some((from, to)) = self.valid {
            if !page.times.may_meet(from, to) { return false; }
        }
        if let Some(since) = self.since {
            if !page.times.may_reach(since) { return false; }
        }
        true
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Rows<'_> {
    /// Whether a page of `bounds` may hold one of the rows.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.ordered(),
        ensures !out ==> forall|id: Seq<u8>| #[trigger] page_ids::admits(bounds, id) ==> !self.has(id),
    ))]
    pub(crate) fn meet(&self, bounds: Option<(Iid, Iid)>) -> bool {
        match self {
            Rows::Between(first, last) => overlap(bounds, first, last),
            Rows::Each(few) => match bounds {
                Some((least, most)) => selection_meets(few, &least, &most),
                None => true,
            },
            Rows::Within(spans) => match bounds {
                Some((least, most)) => {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        assert forall|id: Seq<u8>, i: int| #[trigger] page_ids::admits(bounds, id) && 0 <= i < spans@.len()
                            && between((#[trigger] spans@[i]).0.0@, id, spans@[i].1.0@)
                            implies !lex::before(spans@[i].1.0@, least.0@) && !lex::before(most.0@, spans@[i].0.0@) by {
                            lex::chained(least.0@, id, spans@[i].1.0@);
                            lex::chained(spans@[i].0.0@, id, most.0@);
                        }
                    }
                    intervals_meet(spans, &least, &most)
                }
                None => true,
            },
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Standing {
    /// Whether a version that ends at `until` or earlier may stand for the read.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        !out ==> forall|end: int| end <= until ==> !#[trigger] self.admits(end),
    ))]
    fn reaches(&self, until: i64) -> bool { if self.head { self.floor < until } else { self.floor <= until } }
}

/// Whether `bounds` leave room for an id from `first` up to `last`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    !out ==> forall|id: Seq<u8>| #[trigger] page_ids::admits(bounds, id) ==> !between(first.0@, id, last.0@),
))]
fn overlap(bounds: Option<(Iid, Iid)>, first: &Iid, last: &Iid) -> bool {
    let Some((least, most)) = bounds else { return true; };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|id: Seq<u8>| #[trigger] page_ids::admits(bounds, id) && between(first.0@, id, last.0@)
            implies !lex::before(last.0@, least.0@) && !lex::before(most.0@, first.0@) by {
            lex::chained(least.0@, id, last.0@);
            lex::chained(first.0@, id, most.0@);
        }
    }
    !before(&last.0, &least.0) && !before(&most.0, &first.0)
}

/// The instant from which no version of a page is current: what the page records, and no later than what its file records.
/// A file that is read under a cap records nothing (`CatalogTrie::bounding_recency`), and then its page does not either: the
/// cap can hide the version that closed another one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    file is None ==> out is None,
    out matches Some(until) ==> forall|end: int|
        (file matches Some(last) ==> end <= last) && (page matches Some(last) ==> end <= last) ==> #[trigger] at_most(end, until),
))]
pub(crate) fn current_until(file: Option<i64>, page: Option<i64>) -> Option<i64> {
    match (file, page) {
        (Some(file), Some(page)) => Some(if page < file { page } else { file }),
        (Some(file), None) => Some(file),
        (None, _) => None,
    }
}

/// The instant from which no version is current on a page of two parts. What one part does not record, the page does not know.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Some(until) ==> here is Some && there is Some
        && forall|end: int| end <= here->Some_0 || end <= there->Some_0 ==> #[trigger] at_most(end, until),
))]
pub(crate) fn joined_until(here: Option<i64>, there: Option<i64>) -> Option<i64> {
    match (here, there) {
        (Some(here), Some(there)) => Some(if here < there { there } else { here }),
        _ => None,
    }
}

/// Whether a page may hold a put with a key in one of `ranges`. `bounds` are the ends of its keys, or None where they are
/// not known. An empty second end leaves a range unbounded.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    !out ==> (bounds matches Some(ends) && forall|key: Seq<u8>| #[trigger] key_bound::encloses((ends.0@, ends.1@), key)
        ==> !asked(ranges@, ranges@.len() as int, key)),
))]
pub(crate) fn keys_meet(bounds: Option<(&[u8], &[u8])>, ranges: &[(&[u8], &[u8])]) -> bool {
    let Some(ends) = bounds else { return true; };
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= ranges@.len(),
            forall|key: Seq<u8>| #[trigger] key_bound::encloses((ends.0@, ends.1@), key) ==> !asked(ranges@, at as int, key),
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        let (lo, hi) = ranges[at];
        if byte_bounds_meet(ends, lo, hi) { return true; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|key: Seq<u8>| #[trigger] key_bound::encloses((ends.0@, ends.1@), key) implies !asked(ranges@, at + 1, key) by {
                if asked(ranges@, at + 1, key) {
                    let r = choose|r: int| 0 <= r < at + 1 && in_range(#[trigger] ranges@[r], key);
                    if r < at {
                        assert(asked(ranges@, at as int, key));
                    } else {
                        key_bound::a_key_in_range_keeps_its_page((ends.0@, ends.1@), key, lo@, hi@);
                    }
                }
            }
        }
        at += 1;
    }
    false
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(crate) open spec fn in_range(range: (&[u8], &[u8]), key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && (range.1@.len() == 0 || lex::before(key, range.1@))
}

/// One of the first `count` ranges has the key.
pub(crate) open spec fn asked(ranges: Seq<(&[u8], &[u8])>, count: int, key: Seq<u8>) -> bool {
    exists|r: int| 0 <= r < count && in_range(#[trigger] ranges[r], key)
}

pub(crate) open spec fn at_most(end: int, until: i64) -> bool { end <= until }

}

/// Whether a file may hold a row within one of `windows`. `path` are the ends of its partition and `recorded` the ends of the
/// ids that it records. Each is None where it is not known.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    !out ==> forall|id: Seq<u8>| #[trigger] page_ids::admits(path, id) && page_ids::admits(recorded, id) ==> !sought(windows@, id),
))]
pub(crate) fn file_meets(path: Option<(Iid, Iid)>, recorded: Option<(Iid, Iid)>, windows: &[(Iid, Iid)]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= windows@.len(),
            forall|w: int, id: Seq<u8>| 0 <= w < at && #[trigger] page_ids::admits(path, id) && page_ids::admits(recorded, id)
                ==> !between((#[trigger] windows@[w]).0.0@, id, windows@[w].1.0@),
        decreases windows@.len() - at,
    ))]
    while at < windows.len() {
        let (first, last) = &windows[at];
        if overlap(path, first, last) && overlap(recorded, first, last) { return true; }
        at += 1;
    }
    false
}

/// The last of the numbered rows at or below `target` that a file can show, or None where it shows none. Its rows lie from
/// `first` up to `last`, and `first` is None where it is not known. A cut that hides the end of the file lowers `last`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    match out {
        Some(upper) => upper <= target && forall|row: u128| row <= last && row <= target ==> #[trigger] below(row, upper),
        None => forall|row: u128| (first matches Some(first) ==> first <= row) && row <= last ==> !#[trigger] below(row, target),
    },
))]
pub(crate) fn last_shown(target: u128, first: Option<u128>, last: u128) -> Option<u128> {
    let upper = if last < target { last } else { target };
    match first {
        Some(first) if upper < first => None,
        _ => Some(upper),
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(crate) open spec fn below(row: u128, upper: u128) -> bool { row <= upper }

}

/// What the summary of a page says of the `_id` of its versions.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum IdSummary {
    /// The page has no summary that can be read. It can hold anything.
    Unread,
    /// The page has a summary, and no put on it has an `_id` column. A writer summarizes every column that it writes.
    NoColumn,
    /// The column is summarized, with the number of its values where that is recorded.
    Column(Option<i64>),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl IdSummary {
    /// The summary is true of a page with `ids` versions that have an `_id`.
    pub(crate) open spec fn fits(self, ids: nat) -> bool {
        match self {
            IdSummary::Unread => true,
            IdSummary::NoColumn => ids == 0,
            IdSummary::Column(count) => count matches Some(count) ==> count == ids,
        }
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl IdSummary {
    /// Whether a version on the page may have an `_id`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures !out ==> forall|ids: nat| #[trigger] self.fits(ids) ==> ids == 0))]
    pub(crate) fn may_name(self) -> bool {
        match self {
            IdSummary::Unread => true,
            IdSummary::NoColumn => false,
            IdSummary::Column(Some(count)) => count != 0,
            IdSummary::Column(None) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNKNOWN: PageTimes = PageTimes { min_system_from: None, max_system_from: None, valid: None };

    fn id(n: u8) -> Iid { Iid([n; 16]) }

    fn page<'p>() -> PageSeen<'p> { PageSeen { keys: None, iids: None, times: UNKNOWN, until: None, names_keys: true } }

    #[test]
    fn a_page_that_records_nothing_is_opened_for_every_read() {
        let ids = [id(4)];
        for rows in [Rows::Between(id(3), id(5)), Rows::Each(&ids)] {
            let looks = Looks {
                keys: Some((b"a", b"b")), named: true, standing: Some(Standing { floor: i64::MAX, head: true }),
                valid: Some((1, 2)), since: Some(Timestamp::MAX), ..Looks::at(Timestamp::MIN, rows)
            };
            assert!(looks.opens(&page()));
            assert!(!looks.opens(&PageSeen { names_keys: false, ..page() }));
        }
    }

    #[test]
    fn each_recorded_bound_leaves_a_page_out_on_its_own() {
        let ids = [id(2), id(6)];
        let looks = Looks {
            keys: Some((b"d", b"g")), standing: Some(Standing { floor: 50, head: true }),
            valid: Some((10, 20)), since: Some(Timestamp(5)), ..Looks::at(Timestamp(100), Rows::Each(&ids))
        };
        let times = |oldest, newest, from, to| PageTimes {
            min_system_from: Some(Timestamp(oldest)), max_system_from: Some(Timestamp(newest)), valid: Some((Timestamp(from), Timestamp(to))),
        };
        let held = || PageSeen { keys: Some((b"a", b"d")), iids: Some((id(1), id(2))), times: times(100, 100, 19, 30), until: Some(51), names_keys: true };
        assert!(looks.opens(&held()));
        assert!(!looks.opens(&PageSeen { keys: Some((b"a", b"c")), ..held() }));
        assert!(!looks.opens(&PageSeen { iids: Some((id(3), id(5))), ..held() }));
        assert!(!looks.opens(&PageSeen { times: times(101, 101, 19, 30), ..held() }));
        assert!(!looks.opens(&PageSeen { times: times(1, 4, 19, 30), ..held() }));
        assert!(!looks.opens(&PageSeen { times: times(100, 100, 20, 30), ..held() }));
        assert!(!looks.opens(&PageSeen { until: Some(50), ..held() }));
        let earlier = Looks { standing: Some(Standing { floor: 50, head: false }), ..looks };
        assert!(earlier.opens(&PageSeen { until: Some(50), ..held() }) && !earlier.opens(&PageSeen { until: Some(49), ..held() }));
    }

    #[test]
    fn only_a_summary_that_can_be_read_says_that_a_page_names_no_key() {
        let named = [IdSummary::Unread, IdSummary::NoColumn, IdSummary::Column(None), IdSummary::Column(Some(0)), IdSummary::Column(Some(2))];
        assert_eq!(named.map(IdSummary::may_name), [true, false, true, false, true]);
    }

    #[test]
    fn a_page_is_left_out_of_a_feed_only_by_the_keys_that_it_records() {
        let ranges: [(&[u8], &[u8]); 2] = [(b"b", b"d"), (b"m", b"")];
        assert!(keys_meet(None, &ranges));
        for (least, most, meets) in [(b"a", b"a", false), (b"a", b"b", true), (b"d", b"l", false), (b"c", b"c", true), (b"e", b"z", true)] {
            assert_eq!(keys_meet(Some((least, most)), &ranges), meets, "{least:?} {most:?}");
        }
        assert!(!keys_meet(Some((b"a", b"z")), &[]));
    }

    #[test]
    fn a_page_of_two_parts_ends_with_the_later_one() {
        assert_eq!([joined_until(Some(3), Some(5)), joined_until(Some(5), Some(3)), joined_until(Some(3), None)], [Some(5), Some(5), None]);
    }

    #[test]
    fn a_file_under_a_cap_says_nothing_of_what_ended() {
        assert_eq!(current_until(None, Some(3)), None);
        assert_eq!((current_until(Some(5), Some(3)), current_until(Some(2), Some(3)), current_until(Some(5), None)), (Some(3), Some(2), Some(5)));
    }

    #[test]
    fn the_last_row_shown_lies_at_or_below_the_target_and_the_end_of_the_file() {
        assert_eq!((last_shown(9, Some(3), 7), last_shown(5, Some(3), 7), last_shown(3, Some(3), 7)), (Some(7), Some(5), Some(3)));
        assert_eq!((last_shown(2, Some(3), 7), last_shown(2, None, 7), last_shown(9, Some(8), 7)), (None, Some(2), None));
    }

    #[test]
    fn a_file_is_opened_for_a_window_that_its_known_ends_meet() {
        let windows = [(id(1), id(2)), (id(6), id(7))];
        assert!(file_meets(None, None, &windows) && !file_meets(None, None, &[]));
        assert!(file_meets(Some((id(0), id(9))), Some((id(7), id(8))), &windows));
        assert!(!file_meets(Some((id(0), id(9))), Some((id(3), id(5))), &windows));
        assert!(!file_meets(Some((id(3), id(5))), None, &windows));
    }
}
