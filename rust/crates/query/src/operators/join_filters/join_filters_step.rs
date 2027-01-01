//! Pure join candidate, evidence and Bloom decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn eligible(canonical: bool, len: usize) -> bool {
    len == 0 || canonical
}

pub(crate) open spec fn limit_for(rows: Option<u64>, cap: u64) -> u64 {
    match rows {
        None => cap,
        Some(n) => if n <= 2 { 1 } else if n > cap { cap } else { (n - 1) as u64 },
    }
}

pub(super) open spec fn bitmap_bound(rows: i64) -> int {
    if rows < 0 || rows * 160 + 16_384 > 1_048_576 { 1_048_576 }
    else { rows * 160 + 16_384 }
}

pub(super) open spec fn with_pending(rows: i64, storage: usize) -> usize {
    let bytes = bitmap_bound(rows) + storage as int;
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == limit),
))]
pub(crate) fn candidate_full(len: usize, limit: usize) -> bool {
    len == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 0 || power_of_two),
))]
pub(crate) fn grow_entries(len: usize, power_of_two: bool) -> bool {
    len == 0 || power_of_two
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len < limit, limit <= 1024,
    ensures out == if len == 0 { 1usize } else if len as int * 2 > limit as int { limit } else { (len * 2) as usize },
))]
pub(crate) fn candidate_capacity(len: usize, limit: usize) -> usize {
    let doubled = len * 2;
    if doubled == 0 { 1 } else if doubled > limit { limit } else { doubled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (retained as int * 3 + 256 > usize::MAX as int),
        out matches Some(n) ==> n as int == retained as int * 3 + 256,
))]
pub(crate) fn entity_bytes(retained: usize) -> Option<usize> {
    let scaled = match retained.checked_mul(3) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eligible(canonical, len)),
))]
pub(crate) fn entity_eligible(canonical: bool, len: usize) -> bool {
    canonical || len == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unresolved && entity),
))]
pub(crate) fn unresolved_empty(unresolved: bool, entity: bool) -> bool {
    unresolved && entity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if previous as int + count as int > u64::MAX as int { u64::MAX as int } else { previous as int + count as int },
))]
pub(crate) fn distinct_total(previous: u64, count: u64) -> u64 {
    previous.saturating_add(count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prior && complete),
))]
pub(crate) fn complete_evidence(prior: bool, complete: bool) -> bool {
    prior && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (name_len as int * 8 + 4096 > usize::MAX as int),
        out matches Some(n) ==> n as int == name_len as int * 8 + 4096,
))]
pub(crate) fn description_bytes(name_len: usize) -> Option<usize> {
    let scaled = match name_len.checked_mul(8) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pending as int + width as int <= usize::MAX as int,
    ensures out <==> (pending as int + width as int > capacity as int),
))]
pub(crate) fn flush_needed(pending: usize, width: usize, capacity: usize) -> bool {
    pending + width > capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retain_limit && exceeded),
))]
pub(crate) fn keep_lower_bound(retain_limit: bool, exceeded: bool) -> bool {
    retain_limit && exceeded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decimal && !extension),
))]
pub(crate) fn plain_decimal(decimal: bool, extension: bool) -> bool {
    decimal && !extension
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cap > 0,
    ensures out == limit_for(rows, cap),
))]
pub(crate) fn candidate_limit(rows: Option<u64>, cap: u64) -> u64 {
    match rows {
        None => cap,
        Some(n) => if n <= 2 { 1 } else if n - 1 > cap { cap } else { n - 1 },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (count as int * 512 + 256 > usize::MAX as int),
        out matches Some(n) ==> n as int == count as int * 512 + 256,
))]
pub(crate) fn map_bytes(count: usize) -> Option<usize> {
    let scaled = match count.checked_mul(512) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(256)
}

/// Missing statistics never establish the absence of a join key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> missing,
    out matches Some(fields) ==> fields@ == schema@,
))]
pub(super) fn summarized_fields<T>(missing: bool, schema: &[T]) -> Option<&[T]> {
    if missing { None } else { Some(schema) }
}

/// A system column synthesized during resolution has no authoritative on-disk summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_seed && !needs_resolution),
))]
pub(super) fn page_eligible(same_seed: bool, needs_resolution: bool) -> bool {
    same_seed && !needs_resolution
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PageProbe<T> {
    Absent,
    Unconstrained,
    Compare(T),
}

/// A missing column on a summarized page rules it out.
/// The persisted Bloom covers only bytes, so it cannot exclude a match in another leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match column {
        None => PageProbe::Absent,
        Some((_, None)) => PageProbe::Unconstrained,
        Some((only_bytes, Some(bytes))) => if only_bytes { PageProbe::Compare(bytes) } else { PageProbe::Unconstrained },
    },
))]
pub(super) fn page_probe<T>(column: Option<(bool, Option<T>)>) -> PageProbe<T> {
    match column {
        None => PageProbe::Absent,
        Some((true, Some(bytes))) => PageProbe::Compare(bytes),
        Some(_) => PageProbe::Unconstrained,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> len * 8 + 1_048_576 <= usize::MAX,
    out matches Some(bytes) ==> bytes == len * 8 + 1_048_576,
))]
pub(super) fn decode_bytes(len: usize) -> Option<usize> {
    match len.checked_mul(8) {
        Some(bytes) => bytes.checked_add(1_048_576),
        None => None,
    }
}

/// A persisted Bloom hashes URI spellings, whereas two URI keys compare by identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(build_uri && probe_uri),
))]
pub(super) fn bloom_compatible(build_uri: bool, probe_uri: bool) -> bool {
    !build_uri || !probe_uri
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FilterPlan<T> {
    Iids(usize),
    Sorted(T, usize),
    Dense(T, usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (seed is None && !iids),
    out == Some(FilterPlan::Iids(256)) <==> (seed is None && iids),
    seed matches Some(s) ==> out == if rows > 16_384 { Some(FilterPlan::Dense(s, with_pending(rows, dense))) }
        else { Some(FilterPlan::Sorted(s, with_pending(rows, sorted))) },
))]
pub(super) fn filter_plan<T>(seed: Option<T>, iids: bool, rows: i64, sorted: usize, dense: usize) -> Option<FilterPlan<T>> {
    match seed {
        Some(seed) if rows > 16_384 => Some(FilterPlan::Dense(seed, bitmap_bytes(rows).saturating_add(dense))),
        Some(seed) => Some(FilterPlan::Sorted(seed, bitmap_bytes(rows).saturating_add(sorted))),
        None if iids => Some(FilterPlan::Iids(256)),
        None => None,
    }
}

/// An unknown build size pays the same cap as a large build.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == bitmap_bound(rows),
))]
pub(super) fn bitmap_bytes(rows: i64) -> usize {
    if rows < 0 || rows > (1_048_576 - 16_384) / 160 { return 1_048_576; }
    (rows as usize) * 160 + 16_384
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn page_pruning_needs_complete_matching_evidence() {
    let fields = [1, 2];
    assert_eq!(summarized_fields(true, &fields), None);
    assert_eq!(summarized_fields(false, &fields), Some(&fields[..]));
    assert!(!page_eligible(false, false));
    assert!(!page_eligible(true, true));
    assert!(page_eligible(true, false));
    assert_eq!(page_probe::<u8>(None), PageProbe::Absent);
    assert_eq!(page_probe(Some((false, Some(7)))), PageProbe::Unconstrained);
    assert_eq!(page_probe::<u8>(Some((true, None))), PageProbe::Unconstrained);
    assert_eq!(page_probe(Some((true, Some(7)))), PageProbe::Compare(7));
    let last = (usize::MAX - 1_048_576) / 8;
    assert_eq!(decode_bytes(last), Some(usize::MAX - 7));
    assert_eq!(decode_bytes(last + 1), None);
    assert_eq!(decode_bytes(usize::MAX), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unseeded_filters_keep_only_iids_and_dense_builds_keep_their_seed() {
    assert!(!bloom_compatible(true, true));
    assert!(bloom_compatible(true, false));
    assert!(bloom_compatible(false, true));
    assert_eq!(filter_plan::<u8>(None, false, 17_000, 32, 64), None);
    assert_eq!(filter_plan::<u8>(None, true, 17_000, 32, 64), Some(FilterPlan::Iids(256)));
    assert_eq!(filter_plan(Some(7), true, 16_384, 32, 64), Some(FilterPlan::Sorted(7, 1_048_608)));
    assert_eq!(filter_plan(Some(7), false, 16_385, 32, 64), Some(FilterPlan::Dense(7, 1_048_640)));
    assert_eq!(filter_plan(Some(7), false, 0, usize::MAX, 64), Some(FilterPlan::Sorted(7, usize::MAX)));
    assert_eq!(bitmap_bytes(-1), 1 << 20);
    assert_eq!(bitmap_bytes(0), 16_384);
    assert_eq!(bitmap_bytes(6_451), 1_048_544);
    assert_eq!(bitmap_bytes(6_452), 1 << 20);
    assert_eq!(bitmap_bytes(i64::MAX), 1 << 20);
}

/// Disabled Bloom filters never ask for a seed. Missing probe statistics supply no substitute seed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires enabled ==> call_requires(lookup, ()),
    ensures
        !enabled ==> out is None,
        enabled ==> call_ensures(lookup, (), out),
))]
pub(super) fn probe_seed_step<T, F: FnOnce() -> Option<T>>(enabled: bool, lookup: F) -> Option<T> {
    if enabled { lookup() } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn disabled_blooms_do_not_read_seed_material() {
    assert_eq!(probe_seed_step::<u8, _>(false, || panic!()), None);
    assert_eq!(probe_seed_step::<u8, _>(true, || None), None);
    assert_eq!(probe_seed_step(true, || Some(4)), Some(4));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bloom || (iids && !exceeded)),
))]
pub(super) fn reads_rows(bloom: bool, iids: bool, exceeded: bool) -> bool {
    bloom || (iids && !exceeded)
}
