#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
