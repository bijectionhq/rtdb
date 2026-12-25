// What a reader of a sliced run-end encoded column relies on.

use crate::run_slice::{_VERUS_VERIFIED_run_ends_within, _VERUS_VERIFIED_runs_of_rows, rising, run_ends_within, runs_of_rows, within};
use vstd::{prelude::*, slice::slice_subrange};

verus! {

/// What a run end says: the number itself.
pub open spec fn itself() -> spec_fn(usize) -> int { |end: usize| end as int }

/// Run `run` holds `row`: it ends behind the row, and the run before it does not.
pub open spec fn holds(ends: Seq<usize>, run: int, row: int) -> bool {
    0 <= run < ends.len() && (run == 0 || ends[run - 1] <= row) && row < ends[run]
}

}

/// RUN-SLICE-1: a row of a slice is held by the run that holds it in the whole column, counted from the first run of the
/// slice, and the last run of the slice ends where the slice ends.
#[verus_spec(out =>
    with Ghost(run): Ghost<int>, Ghost(row): Ghost<int>
    requires
        rising(ends@, itself()), start <= row < end, holds(ends@, run, row), end <= ends@[ends@.len() - 1],
    ensures
        out matches Some((first, kept)) && holds(kept@, run - first, row - start) && kept@[kept@.len() - 1] == end - start,
)]
fn a_slice_keeps_the_run_of_each_row(ends: &[usize], start: usize, end: usize) -> Option<(usize, Vec<usize>)> {
    let own = {
        #[verus_spec(said => ensures said == *end)]
        |end: &usize| -> usize { *end }
    };
    proof_with! { Ghost(itself()) }
    let found = runs_of_rows(ends, start, end, own);
    let runs = match found {
        Some(runs) => runs,
        None => {
            proof! { assert(itself()(ends@[ends@.len() - 1]) < end); }
            return None;
        }
    };
    proof! {
        let last = runs.end - 1;
        assert(end <= itself()(ends@[last]));
        if run < runs.start { assert(itself()(ends@[run]) <= start); }
        if last < run - 1 { assert(itself()(ends@[last]) < itself()(ends@[run - 1])); }
        if last == run - 1 { assert(end <= ends@[run - 1]); }
        assert(runs.start <= run < runs.end);
        assert forall|i: int| runs.start <= i < runs.end implies start < #[trigger] ends@[i] by {
            assert(start < itself()(ends@[i]));
        }
    }
    let (first, stop) = (runs.start, runs.end);
    let same = {
        #[verus_spec(said => ensures said == Some(end))]
        |end: usize| -> Option<usize> { Some(end) }
    };
    let own = {
        #[verus_spec(said => ensures said == *end)]
        |end: &usize| -> usize { *end }
    };
    let selected = slice_subrange(ends, first, stop);
    proof! {
        assert forall|i: int| 0 <= i < selected@.len() implies start <= itself()(#[trigger] selected@[i]) by {
            assert(selected@[i] == ends@[first + i]);
        }
    }
    proof_with! { Ghost(itself()) }
    let rebased = run_ends_within(selected, start, end, own, same);
    let kept = match rebased {
        Some(kept) => kept,
        None => {
            proof! { assert(false); }
            return None;
        }
    };
    proof! {
        assert forall|i: int| 0 <= i < kept@.len() implies
            #[trigger] kept@[i] == within(ends@[first + i] as int, start as int, end as int) by {
            assert(selected@[i] == ends@[first + i]);
            assert(call_ensures(same, (within(itself()(selected@[i]), start as int, end as int) as usize,), Some(kept@[i])));
        }
    }
    proof! {
        let here = run - first;
        assert(kept@[here] == within(ends@[run] as int, start as int, end as int));
        if here > 0 { assert(kept@[here - 1] == within(ends@[run - 1] as int, start as int, end as int)); }
        assert(kept@[kept@.len() - 1] == within(ends@[stop - 1] as int, start as int, end as int));
    }
    Some((first, kept))
}
