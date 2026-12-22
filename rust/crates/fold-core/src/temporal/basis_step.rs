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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= hi, cut as int + 1 == cutoff as int,
    ensures
        out.0 <= out.1 <= cutoff,
        lo < hi && cut < lo ==> out == (cut, cutoff),
        lo == hi ==> out.0 == out.1,
        !(lo < hi && cut < lo) ==> out.1 == if cutoff < hi { cutoff } else { hi },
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
