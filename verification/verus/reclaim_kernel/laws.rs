use crate::production::{below_history_floor, certified_history_version, replacement_version};
use vstd::prelude::*;

verus! {

fn a_cap_below_the_floor_refuses_at_the_floor_cut(floor: u64, cap: i64, floor_time: i64)
    requires cap < floor_time,
{
    let refused = below_history_floor(floor, floor, Some(cap), floor_time);
    assert(refused);
}

/// Every logical cut through both the request and the committed floor is
/// covered by an admitted replacement version. The installed checkpoint
/// must itself reach that version and the raised time independently.
fn replacement_covers_exactly_the_common_prefix(
    raised: u64, at: i64, placed: bool, committed: u64, annex: Option<i64>,
    pin: Option<i64>, hold: Option<i64>, writer: u64, lease: i64, cut: u64,
) {
    let required = replacement_version(raised, at, placed, committed, annex, pin, hold);
    if let Some(position) = required {
        assert(!placed);
        assert(annex matches Some(t) && at <= t);
        assert(pin matches Some(t) ==> at <= t);
        assert(hold matches Some(t) ==> at <= t);
        assert((cut <= position) == (cut <= raised && cut <= committed));
        let refused = below_history_floor(writer, position, Some(lease), at);
        assert(!refused == ((raised <= writer || committed <= writer) && at <= lease));
        assert(!refused && cut <= raised && cut <= committed ==> cut <= writer);
    } else {
        assert(placed || annex is None || (annex matches Some(t) && t < at)
            || (pin matches Some(t) && t < at) || (hold matches Some(t) && t < at));
    }
}

/// A later physical observation cannot invalidate a settled receipt. A
/// retry at the published version cannot advance it again.
fn certification_is_monotone_and_idempotent(
    candidate: u64, previous: u64, settled: u64, bound: u64, later: u64,
) {
    let result = certified_history_version(candidate, previous, settled, bound);
    if let Some(version) = result {
        assert(previous < version && version == candidate && bound <= settled);
        if settled <= later {
            let extended = certified_history_version(candidate, previous, later, bound);
            let retry = certified_history_version(candidate, version, later, bound);
            assert(extended == result && retry is None);
        }
    } else {
        assert(candidate <= previous || settled < bound);
    }
}

}
