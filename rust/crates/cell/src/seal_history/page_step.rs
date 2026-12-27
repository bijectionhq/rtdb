//! Where a page of a database's restores begins, how the seals of a page of its history follow each other, and which positions
//! of the page are asked whether a restore undid them. The Verus area `history_page` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Source { Archive, Live, Recheck }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Probe<T> { Found(T), Read(Source), Missing }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn missed<T>(source: Source) -> Probe<T> {
    match source {
        Source::Archive => Probe::Read(Source::Live),
        Source::Live => Probe::Read(Source::Recheck),
        Source::Recheck => Probe::Missing,
    }
}

}

/// A roll can publish a pack and remove its key between the archive and keeper reads.
/// A second archive miss ends the search. An error is never a miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held { Some(value) => Probe::Found(value), None => missed(source) },
))]
pub(super) fn probe<T>(source: Source, held: Option<T>) -> Probe<T> {
    match (source, held) {
        (_, Some(value)) => Probe::Found(value),
        (Source::Archive, None) => Probe::Read(Source::Live),
        (Source::Live, None) => Probe::Read(Source::Recheck),
        (Source::Recheck, None) => Probe::Missing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if page@.len() == 0 { missed(source) } else { Probe::Found(page) },
))]
pub(super) fn probe_page<T>(source: Source, page: Vec<T>) -> Probe<Vec<T>> {
    if page.is_empty() { probe(source, None) } else { probe(source, Some(page)) }
}

/// An archived opening is definitive. A different live segment can be the result of a roll.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held {
        None => missed(source),
        Some((genesis, opens)) =>
            if opens { Probe::Found(genesis) }
            else if source is Live { Probe::Read(Source::Recheck) }
            else { Probe::Missing },
    },
))]
pub(super) fn probe_genesis<T>(source: Source, held: Option<(T, bool)>) -> Probe<T> {
    match held {
        None => probe(source, None),
        Some((genesis, true)) => Probe::Found(genesis),
        Some((_, false)) => match source {
            Source::Live => Probe::Read(Source::Recheck),
            Source::Archive | Source::Recheck => Probe::Missing,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RestoreSource {
    Local,
    Retired(u64),
    Departure,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: history_page = RTDB.Serve.RestoreChain.localHistory
pub(super) open spec fn local_history(same_pool: bool, ended: Option<u64>) -> bool {
    same_pool && ended == None
}

// lean-link: history_page = RTDB.Serve.RestoreChain.headMatches
pub(super) open spec fn head_matches(marker: u64, held: Option<u64>) -> bool {
    held == Some(marker)
}

// lean-link: history_page = RTDB.Serve.RestoreChain.historyNeedsBoundary
pub(super) open spec fn needs_boundary(version: u64) -> bool {
    version > 0
}

// lean-link: history_page = RTDB.Serve.RestoreChain.historyRetired
pub(super) open spec fn history_retired(cursor: u64, floor_lsn: u64) -> bool {
    cursor < floor_lsn
}
}

/// Another pool's head requires departure evidence even if it ended there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Local <==> local_history(same_pool, ended),
    out is Departure <==> !same_pool,
    out matches RestoreSource::Retired(end) ==> same_pool && ended == Some(end),
))]
pub(super) fn restore_source(same_pool: bool, ended: Option<u64>) -> RestoreSource {
    if !same_pool { return RestoreSource::Departure; }
    match ended {
        Some(end) => RestoreSource::Retired(end),
        None => RestoreSource::Local,
    }
}

/// A different marker must be fetched through the retained index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> head_matches(marker, match held { Some((at, _)) => Some(at), None => None }),
    out matches Some(entry) ==> held == Some((marker, entry)),
))]
pub(super) fn head_restore<T>(marker: u64, held: Option<(u64, T)>) -> Option<T> {
    match held {
        Some((at, entry)) if at == marker => Some(entry),
        Some(_) | None => None,
    }
}

/// Where a page of restores begins, which is read from the newest restore back.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begin {
    At(u64),
    /// The database was never restored.
    NothingRestored,
    /// No restore stands at position zero.
    NoMarker,
    /// The caller names a marker that can still be read, and it is later than the last restore.
    Unknown,
}

/// `from` is the marker that the caller goes on from, `last` the marker of the last restore, and below `floor` the history may
/// be gone. A marker below the floor is taken, so that the caller hears of the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Begin::At(marker) ==> (from is None ==> last == Some(marker)) && (from is Some ==> from == Some(marker)),
        out matches Begin::At(marker) ==> from is None || marker < floor || (last matches Some(newest) && marker <= newest),
        out is NothingRestored <==> from is None && last is None,
        out is NoMarker <==> from == Some(0u64),
        out is Unknown ==> (from matches Some(asked) && asked >= floor && (last matches Some(newest) ==> newest < asked)),
))]
pub(super) fn begin(from: Option<u64>, floor: u64, last: Option<u64>) -> Begin {
    match (from, last) {
        (None, None) => Begin::NothingRestored,
        (None, Some(newest)) => Begin::At(newest),
        (Some(0), _) => Begin::NoMarker,
        (Some(asked), Some(newest)) => if asked < floor || asked <= newest { Begin::At(asked) } else { Begin::Unknown },
        (Some(asked), None) => if asked < floor { Begin::At(asked) } else { Begin::Unknown },
    }
}

/// The end of a batch that follows the history up to `at`. `linked` says that its seal takes up the seal before it, or the
/// genesis that the caller named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> linked && previous_last == at && last > at,
        out matches Some(end) ==> end == last,
))]
pub(super) fn follows(at: u64, linked: bool, previous_last: u64, last: u64) -> Option<u64> {
    if linked && previous_last == at && last > at { Some(last) } else { None }
}

/// A batch covering the requested end completes the page, including a batch extending beyond it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> linked && previous_last == at && last > at,
    out matches Some(step) ==> step.0 == last && (step.1 <==> through <= last),
))]
pub(super) fn advance(at: u64, through: u64, linked: bool, previous_last: u64, last: u64) -> Option<(u64, bool)> {
    match follows(at, linked, previous_last, last) {
        Some(end) => Some((end, end >= through)),
        None => None,
    }
}

/// The positions of a page that are asked whether a restore undid them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Ends {
    pub(super) first: Option<u64>,
    /// `None` where it is the first one, or where the page ends before the first frame.
    pub(super) last: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if needs_boundary(position) { Some(position) } else { None },
))]
pub(super) fn floor_version(position: u64) -> Option<u64> {
    if position > 0 { Some(position) } else { None }
}

/// The floor version identifies a frame, but retirement compares physical log positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> history_retired(at, floor_lsn),
    out matches Some(end) ==> end == floor_lsn,
))]
pub(super) fn retired_at(at: u64, floor_lsn: u64) -> Option<u64> {
    if at < floor_lsn { Some(floor_lsn) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first == Some(boundary) { genesis } else { None },
))]
pub(super) fn opening_at<T>(first: Option<u64>, boundary: u64, genesis: Option<T>) -> Option<T> {
    match first {
        Some(at) if at == boundary => genesis,
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held { Some((frame, true)) => Some(frame), _ => None },
))]
pub(super) fn named_frame<T>(held: Option<(T, bool)>) -> Option<T> {
    match held {
        Some((frame, named)) => if named { Some(frame) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held {
        Some((seal, previous, last)) => if previous < last { Some(seal) } else { None },
        None => None,
    },
))]
pub(super) fn batch_candidate<T>(held: Option<(T, u64, u64)>) -> Option<T> {
    match held {
        Some((seal, previous, last)) if nonempty(previous, last) => Some(seal),
        _ => None,
    }
}

/// The ends of a page that goes on behind `at` and stops at `through`. After a seal the caller holds, that seal's own position is
/// asked. In a segment that the caller knows by its genesis alone it is the first frame, which also has to open that segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.first matches Some(first) ==> 0 < first <= through && first == if by_genesis { at + 1 } else { at as int },
        0 < at < through ==> out.first is Some,
        through > 0 ==> out.last == Some(through) || out.first == Some(through),
        out.last matches Some(last) ==> last == through && through > 0 && out.first != Some(through),
))]
pub(super) fn ends(by_genesis: bool, at: u64, through: u64) -> Ends {
    let first = if at == 0 || at >= through { None } else if by_genesis { Some(at + 1) } else { Some(at) };
    let last = match first {
        Some(first) => if first == through { None } else { Some(through) },
        None => if through == 0 { None } else { Some(through) },
    };
    Ends { first, last }
}

/// Number of seals to request from either store before the page or its range is exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at < through && used < limit,
    out matches Some(count) ==> count > 0 && used + count == limit,
))]
pub(super) fn remaining(at: u64, through: u64, used: usize, limit: usize) -> Option<usize> {
    if at >= through || used >= limit { None } else { Some(limit - used) }
}

/// The first seal opens the named genesis only if both its identity and initial chain agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_segment && starts_chain,
))]
pub(super) fn opens(same_segment: bool, starts_chain: bool) -> bool {
    same_segment && starts_chain
}

/// A held seal and a new segment both need a sound genesis for this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && well_formed,
))]
pub(super) fn usable_genesis(same_database: bool, well_formed: bool) -> bool {
    same_database && well_formed
}

/// A genesis must open at the first requested frame, under the named segment and chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> base == first && same_segment && starts_chain,
))]
pub(super) fn opens_at(base: u64, first: u64, same_segment: bool, starts_chain: bool) -> bool {
    base == first && opens(same_segment, starts_chain)
}

/// A new segment may take over only within the same database and feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && well_formed && same_feed,
))]
pub(super) fn same_history(same_database: bool, well_formed: bool, same_feed: bool) -> bool {
    same_database && well_formed && same_feed
}

/// The first position after a seal, if the log has not exhausted its position space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> previous < u64::MAX,
    out matches Some(first) ==> first == previous + 1,
))]
pub(super) fn next_position(previous: u64) -> Option<u64> {
    if previous == u64::MAX { None } else { Some(previous + 1) }
}

/// A batch covers positions strictly after its predecessor and through its own end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (previous < last)))]
pub(super) fn nonempty(previous: u64, last: u64) -> bool {
    last > previous
}

/// An anchor at the requested end is valid even though the page is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= through)))]
pub(super) fn anchor(at: u64, through: u64) -> bool {
    at <= through
}

/// Both the next segment and its first batch must continue the same predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> predecessor == prior && previous == prior && initial_chain,
))]
pub(super) fn starts_at(prior: u64, predecessor: u64, previous: u64, initial_chain: bool) -> bool {
    predecessor == prior && previous == prior && initial_chain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_genesis && resealed)))]
pub(super) fn held_anchor(same_genesis: bool, resealed: bool) -> bool {
    same_genesis && resealed
}

/// A missing witness and a conflicting witness both break the live chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (resealed == Some(true))))]
pub(super) fn live_batch(resealed: Option<bool>) -> bool {
    matches!(resealed, Some(true))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LiveBatch<T> { Take(T), Stop, Broken }

/// A roll can shorten the retained prefix. A present batch without the requested seal is a discontinuity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match retained {
        None => LiveBatch::Stop,
        Some((frames, witness)) => if witness == Some(true) { LiveBatch::Take(frames) } else { LiveBatch::Broken },
    },
))]
pub(super) fn retained_batch<T>(retained: Option<(T, Option<bool>)>) -> LiveBatch<T> {
    match retained {
        None => LiveBatch::Stop,
        Some((frames, witness)) => if live_batch(witness) { LiveBatch::Take(frames) } else { LiveBatch::Broken },
    }
}

/// A history boundary from either source must open at the requested database position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position == boundary && same_database)))]
pub(super) fn archived_frame(position: u64, boundary: u64, same_database: bool) -> bool {
    position == boundary && same_database
}

/// Keep the verified birth itself, without treating a creation as a fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if forked { Some(birth) } else { None }))]
pub(super) fn fork_birth<T>(birth: T, forked: bool) -> Option<T> {
    if forked { Some(birth) } else { None }
}

/// Both attempts to find a genesis ask for exactly one seal through the first position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> position < u64::MAX,
    out matches Some(bounds) ==> bounds.0 == position + 1 && bounds.1 == 1,
))]
pub(super) fn genesis_limit(position: u64) -> Option<(u64, usize)> {
    match next_position(position) {
        Some(first) => Some((first, 1)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn history_resolves_a_home_version_then_retires_only_before_its_physical_boundary() {
        assert_eq!(floor_version(0), None);
        assert_eq!(floor_version(1), Some(1));
        assert_eq!(floor_version(101), Some(101));
        assert_eq!(retired_at(6, 7), Some(7));
        assert_eq!(retired_at(7, 7), None);
        assert_eq!(retired_at(8, 7), None);
        assert_eq!(retired_at(u64::MAX - 1, u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn only_a_live_local_head_supplies_its_own_restore() {
        assert!(matches!(restore_source(true, None), RestoreSource::Local));
        assert!(matches!(restore_source(true, Some(11)), RestoreSource::Retired(11)));
        assert!(matches!(restore_source(false, None), RestoreSource::Departure));
        assert!(matches!(restore_source(false, Some(11)), RestoreSource::Departure));
        assert_eq!(head_restore(7, Some((7, 42))), Some(42));
        assert_eq!(head_restore(6, Some((7, 42))), None);
        assert_eq!(head_restore::<u8>(7, None), None);
    }

    #[test]
    fn only_a_conflicting_live_genesis_rechecks_the_archive() {
        for source in [Source::Archive, Source::Live, Source::Recheck] {
            assert!(matches!(probe_genesis(source, Some((7, true))), Probe::Found(7)));
        }
        let held = Some((7, false));
        assert!(matches!(probe_genesis(Source::Archive, held), Probe::Missing));
        assert!(matches!(probe_genesis(Source::Live, held), Probe::Read(Source::Recheck)));
        assert!(matches!(probe_genesis(Source::Recheck, held), Probe::Missing));
    }

    #[test]
    fn only_a_linked_batch_completes_the_page_even_when_it_extends_past_the_end() {
        assert_eq!(advance(5, 9, true, 5, 8), Some((8, false)));
        assert_eq!(advance(5, 9, true, 5, 9), Some((9, true)));
        assert_eq!(advance(5, 9, true, 5, 10), Some((10, true)));
        assert_eq!(advance(5, 9, false, 5, 10), None);
        assert_eq!(advance(5, 9, true, 6, 10), None);
        assert!(matches!(retained_batch::<u8>(None), LiveBatch::Stop));
        assert!(matches!(retained_batch(Some((7, None))), LiveBatch::Broken));
        assert!(matches!(retained_batch(Some((7, Some(false)))), LiveBatch::Broken));
        assert!(matches!(retained_batch(Some((7, Some(true)))), LiveBatch::Take(7)));
    }

    #[test]
    fn a_roll_gets_one_archive_recheck_after_the_live_miss() {
        assert!(matches!(probe_page::<u8>(Source::Archive, vec![]), Probe::Read(Source::Live)));
        assert!(matches!(probe::<u8>(Source::Live, None), Probe::Read(Source::Recheck)));
        assert!(matches!(probe_page::<u8>(Source::Recheck, vec![]), Probe::Missing));
        for source in [Source::Archive, Source::Live, Source::Recheck] {
            assert!(matches!(probe(source, Some(7)), Probe::Found(7)));
            assert!(matches!(probe_page(source, vec![7, 8]), Probe::Found(held) if held == [7, 8]));
        }
    }

    #[test]
    fn a_final_singleton_batch_has_one_opening_without_wrapping() {
        let last = u64::MAX;
        assert!(nonempty(last - 1, last));
        assert!(!nonempty(last, last));
        assert_eq!(genesis_limit(last - 1), Some((last, 1)));
        assert_eq!(genesis_limit(last), None);
        assert!(anchor(last, last));
        assert!(!anchor(last, last - 1));
    }

    #[test]
    fn a_roll_needs_both_predecessors_and_the_new_chain() {
        assert!(starts_at(5, 5, 5, true));
        assert!(!starts_at(5, 4, 5, true));
        assert!(!starts_at(5, 5, 4, true));
        assert!(!starts_at(5, 5, 5, false));
        assert!(!held_anchor(false, true));
        assert!(!held_anchor(true, false));
        assert!(!live_batch(None));
        assert!(!live_batch(Some(false)));
        assert!(live_batch(Some(true)));
        assert!(!archived_frame(6, 5, true));
        assert!(!archived_frame(5, 5, false));
        assert_eq!(fork_birth(7, true), Some(7));
        assert_eq!(fork_birth(7, false), None);
    }
}
