//! What a rebuild of the cell's fence register may rest on while a home serves.

use crate::drain_step::*;
use vstd::prelude::*;

verus! {

/// No approval is read while a rebuild runs, and one that was read before it does not count after it.
fn an_approval_from_before_a_rebuild_never_counts(drain: FenceDrain, rebuild: u128)
{
    let before = drain.read();
    if let Turned::To(closed) = drain.begun(rebuild) {
        let during = closed.read();
        assert(during is None);
        if let Turned::To(open) = closed.ended(rebuild) {
            let after = open.read();
            assert(before is Some && after is Some && after != before);
        }
    }
}

/// Another rebuild, or an end that comes late, never opens a lineage that a rebuild closed.
fn only_its_own_end_opens_a_lineage(drain: FenceDrain, rebuild: u128, other: u128)
    requires rebuild != other,
{
    if let Turned::To(closed) = drain.begun(rebuild) {
        let second = closed.begun(other);
        assert(second is Refused);
        let late = closed.ended(other);
        assert(!(late is To));
    }
}

/// A caller that lost its answer asks again, and a rebuild that ended is not begun twice by it.
fn a_repeat_changes_nothing(drain: FenceDrain, rebuild: u128)
{
    if let Turned::To(closed) = drain.begun(rebuild) {
        let begun = closed.begun(rebuild);
        assert(begun is Stands);
        if let Turned::To(open) = closed.ended(rebuild) {
            let ended = open.ended(rebuild);
            let late = open.begun(rebuild);
            assert(ended is Stands && late is Stands);
        }
    }
}

}
