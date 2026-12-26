#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The instant `at` lies in the half-open `window`.
pub open spec fn holds(window: (i64, i64), at: i64) -> bool { window.0 <= at < window.1 }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= cut,
        out == if cut <= observed { observed } else { cut },
))]
pub(crate) fn query_clock(observed: i64, cut: i64) -> i64 {
    if cut <= observed { observed } else { cut }
}

/// Whether a read may stand on a cut: the cut is no later than the newest batch that the read saw, the cap no later than the
/// cut's successor, and the unbounded end is no batch's time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut <= seen && seen < i64::MAX && cap <= cut + 1)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(crate) fn addresses(cut: i64, seen: i64, cap: i64) -> bool { cut <= seen && seen < i64::MAX && cap <= cut + 1 }

/// The last instant that a statement capped at `cap` may read at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= cut,
    out == if cap is Some && cap->0 < cut { cap->0 } else { cut },
))]
pub(crate) fn limit(cut: i64, cap: Option<i64>) -> i64 {
    match cap {
        Some(cap) => if cap < cut { cap } else { cut },
        None => cut,
    }
}

/// The instants from `from` up to `to`. A reversed range holds none and stands at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == from, out.0 <= out.1,
    forall|at: i64| #[trigger] holds(out, at) <==> from <= at < to,
))]
pub(crate) fn from_to(from: i64, to: i64) -> (i64, i64) { (from, if to < from { from } else { to }) }

/// The instants from `from` through `to`. The last timestamp is the unbounded end and no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == from, out.0 <= out.1,
    forall|at: i64| #[trigger] holds(out, at) <==> from <= at <= to && at < i64::MAX,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(crate) fn between(from: i64, to: i64) -> (i64, i64) {
    if to < from { (from, from) } else if to < i64::MAX { (from, to + 1) } else { (from, to) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= hi, cut as int + 1 == cutoff as int,
    ensures
        out.0 <= out.1 <= cutoff,
        lo < hi && cut < lo ==> out == (cut, cutoff),
        lo == hi ==> out.0 == out.1,
        !(lo < hi && cut < lo) ==> out.1 == if cutoff < hi { cutoff } else { hi },
        !(lo < hi && cut < lo) ==> out.0 == if lo < out.1 { lo } else { out.1 },
))]
pub(crate) fn cap_system(cut: i64, cutoff: i64, lo: i64, hi: i64) -> (i64, i64) {
    if lo < hi && cut < lo {
        (cut, cutoff)
    } else {
        let upper = if cutoff < hi { cutoff } else { hi };
        (if lo < upper { lo } else { upper }, upper)
    }
}

/// The part of the system window from `lo` to `hi` at or after the history `floor`, or nothing where a window that holds
/// an instant lies below it entirely. What it selects then depends on the window and the floor alone, and never on a
/// version that some file still holds although it ended at or below the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= hi,
    ensures
        out is None <==> lo < hi && hi <= floor,
        out matches Some(kept) ==> kept.0 <= kept.1 && kept.1 == hi && (lo < hi <==> kept.0 < kept.1)
            && forall|at: i64| #![trigger holds(kept, at)] holds(kept, at) <==> holds((lo, hi), at) && floor <= at,
))]
pub(crate) fn from_floor(floor: i64, lo: i64, hi: i64) -> Option<(i64, i64)> {
    if lo == hi || floor <= lo {
        Some((lo, hi))
    } else if hi <= floor {
        None
    } else {
        Some((floor, hi))
    }
}
