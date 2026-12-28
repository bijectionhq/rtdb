use vstd::prelude::*;

verus! {

fn mint_closes_at_the_class_window(mint: i64, window: u64, lower: i64)
    requires window > 0,
{
    if let Some(end) = crate::earliest_end::fixed_expiry(mint, window) {
        assert(mint < end);
        assert(end - mint == window);
        assert(crate::earliest_end::finite_spec(end));
        let admitted = crate::earliest_end::earliest_end(end, &[], lower);
        assert(admitted is Some <==> lower < end);
    }
}

}
