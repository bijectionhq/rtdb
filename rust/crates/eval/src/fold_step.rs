//! Which nodes of an expression are evaluated at bind, and which stay as they are written.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// One value for every run and every session.
pub open spec fn fixed(immutable: bool, zoned: bool) -> bool {
    immutable && !zoned
}

/// Every operand of an unconditional node is known.
pub open spec fn all_known(unconditional: bool, literals: Seq<bool>) -> bool {
    unconditional && forall|i: int| 0 <= i < literals.len() ==> #[trigger] literals[i]
}
}

/// Whether the operator selects which operand runs, so that a fold could raise an error that no run raises.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!and && !or),
))]
pub(crate) fn selects(and: bool, or: bool) -> bool {
    and || or
}

/// Whether a scalar gives the same answer in every session zone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fixed(true, zoned),
))]
pub(crate) fn zone_free(zoned: bool) -> bool {
    !zoned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_known(unconditional, seq![literal]),
))]
pub(crate) fn evaluates_one(unconditional: bool, literal: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { assert(seq![literal][0] == literal); }
    unconditional && literal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_known(unconditional, seq![left, right]),
))]
pub(crate) fn evaluates_pair(unconditional: bool, left: bool, right: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(seq![left, right][0] == left);
        assert(seq![left, right][1] == right);
    }
    unconditional && left && right
}

/// Whether every argument up to and with this one is a literal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|seen: Seq<bool>| #[trigger] all_known(true, seen) == before ==> out == all_known(true, seen.push(literal)),
))]
pub(crate) fn still_literal(before: bool, literal: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|seen: Seq<bool>| #[trigger] all_known(true, seen.push(literal)) == (all_known(true, seen) && literal) by {
            let next = seen.push(literal);
            assert(next[seen.len() as int] == literal);
            assert(forall|i: int| 0 <= i < seen.len() ==> #[trigger] next[i] == seen[i]);
            if all_known(true, next) {
                assert forall|i: int| 0 <= i < seen.len() implies #[trigger] seen[i] by { assert(next[i]); }
            }
        }
    }
    before && literal
}

/// Whether the dispatch of a call may run before the statement does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fixed(immutable, zoned),
))]
pub(crate) fn runs_at_bind(immutable: bool, zoned: bool) -> bool {
    immutable && zone_free(zoned)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unconditional && literals && fixed(immutable, zoned)),
))]
pub(crate) fn evaluates_call(unconditional: bool, literals: bool, immutable: bool, zoned: bool) -> bool {
    unconditional && literals && runs_at_bind(immutable, zoned)
}

/// Whether a cast of a literal runs at bind. A cast that reads the session zone is not immutable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unconditional && immutable),
))]
pub(crate) fn evaluates_cast(unconditional: bool, immutable: bool) -> bool {
    unconditional && immutable
}
