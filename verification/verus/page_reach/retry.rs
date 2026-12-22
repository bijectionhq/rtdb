//! Repeated terminal admissions in the production root write.
//! The caller supplies one complete scan and the length of the
//! terminal prefix before the first other provider response.

use crate::readback;
use vstd::prelude::*;

verus! {
pub(super) open spec fn step(base: u64, next: u64) -> int {
    if base == next { 1 } else { next as int - base as int }
}

pub(super) open spec fn finish(base: u64, next: u64, observed: u64, i: int) -> int {
    if i == 0 { next as int }
    else {
        readback::restart(base, next, next, observed) + next as int - base as int +
            (i - 1) * step(base, next)
    }
}

proof fn successor(base: u64, next: u64, observed: u64, i: int, after: u64)
    requires
        base <= next, i >= 0,
        after as int == finish(base, next, observed, i),
    ensures
        finish(base, next, observed, i + 1) ==
            readback::restart(base, next, after, observed) + next as int - base as int,
{
    let s = step(base, next);
    assert(s >= 1);
    if i > 0 {
        assert((i - 1) * s >= 0) by (nonlinear_arith)
            requires i > 0, s >= 1;
        assert(i * s == (i - 1) * s + s) by (nonlinear_arith);
        assert(after >= observed);
    }
}

pub(super) enum End {
    Complete,
    Full,
    Unlisted(u64),
}

// A run of any length consists of a prefix of terminal refusals,
// followed, if reachable, by success or an ordinary hard failure.
pub(super) fn attempts(base: u64, next: u64, observed: u64, rows: u64, terminals: u64) -> (out: (u64, u64, End))
    requires base <= next <= 0x4000_0000_0000_0000u64,
    ensures
        out.0 <= terminals && out.0 <= rows,
        out.0 <= out.1 as int - next as int,
        out.0 > 0 ==> observed as int <= base as int + out.1 as int - next as int,
        next <= out.1 <= 0x4000_0000_0000_0000u64,
        out.1 as int == finish(base, next, observed, out.0 as int),
        match out.2 {
            End::Complete => out.0 == terminals,
            End::Full => out.0 < terminals &&
                finish(base, next, observed, out.0 as int + 1) > 0x4000_0000_0000_0000u64,
            End::Unlisted(id) => out.0 < terminals && out.0 == rows && id == out.0 &&
                finish(base, next, observed, out.0 as int + 1) <= 0x4000_0000_0000_0000u64,
        },
{
    let mut i = 0u64;
    let mut inventory = (observed, rows);
    let mut after = next;
    while i < terminals
        invariant
            base <= next <= after <= 0x4000_0000_0000_0000u64,
            i <= terminals, inventory.0 == observed,
            i <= after as int - next as int,
            i > 0 ==> observed as int <= base as int + after as int - next as int,
            inventory.1 as int + i as int == rows as int,
            after as int == finish(base, next, observed, i as int),
        decreases terminals - i,
    {
        proof { successor(base, next, observed, i as int, after); }
        match readback::retry(base, next, after, &mut inventory, i) {
            Ok(None) => return (i, after, End::Full),
            Err(id) => return (i, after, End::Unlisted(id)),
            Ok(Some(shift)) => {
                let current = readback::shifted(next, shift).unwrap();
                assert(current > after && current >= observed);
                let read = readback::published_shift(base, next, current);
                assert(read == Some(shift));
                after = current;
                i += 1;
            }
        }
    }
    (i, after, End::Complete)
}

// With no fresh children, n spent tops can force n shifts. One more
// refusal hits the budget unless the last shift already filled the
// namespace, when physical exhaustion has priority even at zero rows.
fn tops(base: u64, rows: u64)
    requires base as int + rows as int <= 0x4000_0000_0000_0000u64,
{
    let (n, current, end) = attempts(base, base, base, rows, rows);
    assert(end is Complete);
    assert(n == rows && current as int == base as int + rows as int);
    let (k, last, stop) = attempts(base, base, base, rows, rows + 1);
    assert(k == n && last == current);
    if current == 0x4000_0000_0000_0000u64 {
        assert(stop is Full);
    } else {
        assert(stop == End::Unlisted(rows));
    }
}
}
