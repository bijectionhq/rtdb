//! Route reservations and replacement of changed parts of the resident catalog.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// A radix leaf introduces at most one fork. Both directions of the
// prefix/name index reserve room for partially filled persistent map nodes.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const ROUTE: usize = 2 * 2 * 3 * 112;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn capped(bytes: int) -> usize {
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}

pub(super) open spec fn routes(entries: usize, manifest: bool) -> usize {
    capped((entries as int + if manifest { 1int } else { 0int }) * ROUTE)
}

pub(super) open spec fn revised(held: usize, removed: usize, added: usize) -> Option<usize> {
    if removed > held { None } else { Some(capped(held - removed + added)) }
}

}

/// Each block or edit time has a route. A resident manifest has one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == routes(entries, manifest)))]
pub(super) fn route_bytes(entries: usize, manifest: bool) -> usize {
    let count = if manifest { entries.saturating_add(1) } else { entries };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ROUTE == 1344);
        assert((count as int) * (ROUTE as int) >= 0);
        if manifest && entries == usize::MAX {
            assert((entries as int + 1) * (ROUTE as int) > usize::MAX as int);
            assert((count as int) * (ROUTE as int) > usize::MAX as int);
        }
    }
    count.saturating_mul(ROUTE)
}

/// New charges cannot cover a shortfall in the old catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == revised(held, removed, added)))]
pub(super) fn revised_total(held: usize, removed: usize, added: usize) -> Option<usize> {
    match held.checked_sub(removed) {
        Some(kept) => Some(kept.saturating_add(added)),
        None => None,
    }
}

/// A saturated counter cannot be debited without recounting its survivors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held < usize::MAX { Some(held) } else { None },
))]
pub(super) fn exact_charge(held: usize) -> Option<usize> {
    if held == usize::MAX { None } else { Some(held) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held == usize::MAX || removed > held { None }
           else { Some(capped(held - removed + added)) },
))]
pub(super) fn catalog_delta(held: usize, removed: usize, added: usize) -> Option<usize> {
    if let Some(bytes) = exact_charge(held) {
        revised_total(bytes, removed, added)
    } else {
        None
    }
}

/// An edit time is live exactly while its version still has an event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !has_event))]
pub(super) fn orphaned_time(has_event: bool) -> bool {
    !has_event
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(header + feed + routes(times, resident)),
))]
pub(super) fn fixed_charge(header: usize, feed: usize, times: usize, resident: bool) -> usize {
    route_bytes(times, resident).saturating_add(header.saturating_add(feed))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(ROUTE + bytes),
))]
pub(super) fn routed(bytes: usize) -> usize {
    bytes.saturating_add(ROUTE)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sample { Some(bytes) => capped(fields + bytes), None => usize::MAX },
))]
pub(super) fn put_charge(fields: usize, sample: Option<usize>) -> usize {
    match sample {
        Some(bytes) => fields.saturating_add(bytes),
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == revised(held, retired, 0),
))]
pub(super) fn feed_debit(held: usize, retired: usize) -> Option<usize> {
    held.checked_sub(retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == capped(prior.0 + removed),
        out.1 == capped(prior.1 + added),
))]
pub(super) fn accumulate(prior: (usize, usize), removed: usize, added: usize) -> (usize, usize) {
    (prior.0.saturating_add(removed), prior.1.saturating_add(added))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if before { capped(prior.0 + price) } else { prior.0 },
        out.1 == if after { capped(prior.1 + price) } else { prior.1 },
))]
pub(super) fn registration_delta(prior: (usize, usize), price: usize, before: bool, after: bool) -> (usize, usize) {
    accumulate(prior, if before { price } else { 0 }, if after { price } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projected ==> call_requires(reference, ()),
    ensures
        !projected ==> out == Some(raw),
        projected ==> call_ensures(reference, (), out),
))]
pub(super) fn logical_length<F: FnOnce() -> Option<u64>>(projected: bool, raw: u64, reference: F) -> Option<u64> {
    if projected { reference() } else { Some(raw) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires puts ==> call_requires(measure, ()),
    ensures
        out is Some <==> puts,
        out matches Some(bytes) ==> call_ensures(measure, (), bytes),
))]
pub(super) fn write_charge<F: FnOnce() -> usize>(puts: bool, measure: F) -> Option<usize> {
    if puts { Some(measure()) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn raw_values_skip_reference_parsing_and_bad_commitments_exhaust_room() {
        assert_eq!(logical_length(false, 40, || unreachable!()), Some(40));
        assert_eq!(logical_length(true, 40, || Some(128)), Some(128));
        assert_eq!(put_charge(20, None), usize::MAX);
        assert_eq!(write_charge(false, || unreachable!()), None);
    }

    #[test]
    fn registration_charges_saturate_independently() {
        assert_eq!(registration_delta((3, 5), usize::MAX, true, false), (usize::MAX, 5));
        assert_eq!(registration_delta((3, 5), usize::MAX, false, true), (3, usize::MAX));
        assert_eq!(feed_debit(7, 8), None);
        assert_eq!(feed_debit(7, 7), Some(0));
    }
}
