//! Which entries of a sweep's page name one row. The sweep writes once for each run of them.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::obeys_eq_spec_properties,
    prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {
/// What a lawful order says of three values.
pub open spec fn three<T: Ord>(a: T, b: T, c: T) -> bool {
    &&& a.cmp_spec(&a) is Equal
    &&& (a.cmp_spec(&b) is Less) == (b.cmp_spec(&a) is Greater)
    &&& (a.cmp_spec(&b) is Greater) == (b.cmp_spec(&a) is Less)
    &&& (b.cmp_spec(&c) is Less) == (c.cmp_spec(&b) is Greater)
    &&& (b.cmp_spec(&c) is Greater) == (c.cmp_spec(&b) is Less)
    &&& (a.cmp_spec(&c) is Less) == (c.cmp_spec(&a) is Greater)
    &&& (a.cmp_spec(&c) is Greater) == (c.cmp_spec(&a) is Less)
    &&& !(a.cmp_spec(&b) is Greater) && !(b.cmp_spec(&c) is Greater) ==> !(a.cmp_spec(&c) is Greater)
        && ((a.cmp_spec(&b) is Less || b.cmp_spec(&c) is Less) ==> a.cmp_spec(&c) is Less)
}

/// A lawful order compares any three values in every arrangement.
pub proof fn a_lawful_order_compares_three<T: Ord>(a: T, b: T, c: T)
    requires obeys_cmp::<T>(),
    ensures three(a, b, c), three(c, b, a),
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)) by {}
    assert forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x.cmp_spec(&y) is Equal) by {
        assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
    }
    assert forall|x: T, y: T| (#[trigger] x.cmp_spec(&y) is Less) == (y.cmp_spec(&x) is Greater) by {
        assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
        assert(y.partial_cmp_spec(&x) == Some(y.cmp_spec(&x)));
    }
    assert forall|x: T| #[trigger] x.cmp_spec(&x) is Equal by { assert((x.cmp_spec(&x) is Less) == (x.cmp_spec(&x) is Greater)); }
    if !(a.cmp_spec(&b) is Greater) && !(b.cmp_spec(&c) is Greater) { not_after(a, b, c); }
    if !(c.cmp_spec(&b) is Greater) && !(b.cmp_spec(&a) is Greater) { not_after(c, b, a); }
}

/// What does not rank after a second value, which does not rank after a third, does not rank after the third.
proof fn not_after<T: Ord>(a: T, b: T, c: T)
    requires
        obeys_cmp::<T>(),
        forall|x: T, y: T| (#[trigger] x.cmp_spec(&y) is Less) == (y.cmp_spec(&x) is Greater),
        forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x.cmp_spec(&y) is Equal),
        forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)),
        !(a.cmp_spec(&b) is Greater), !(b.cmp_spec(&c) is Greater),
    ensures
        !(a.cmp_spec(&c) is Greater),
        a.cmp_spec(&b) is Less || b.cmp_spec(&c) is Less ==> a.cmp_spec(&c) is Less,
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)) && b.partial_cmp_spec(&a) == Some(b.cmp_spec(&a)));
    assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)) && c.partial_cmp_spec(&b) == Some(c.cmp_spec(&b)));
    assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)) && c.partial_cmp_spec(&a) == Some(c.cmp_spec(&a)));
    assert(a.eq_spec(&b) == b.eq_spec(&a) && b.eq_spec(&c) == c.eq_spec(&b) && a.eq_spec(&c) == c.eq_spec(&a));
    if a.cmp_spec(&c) is Greater {
        if a.cmp_spec(&b) is Less { assert(c.cmp_spec(&b) is Less); }
        else if b.cmp_spec(&c) is Less { assert(b.cmp_spec(&a) is Less); }
        else { assert(a.eq_spec(&b) && b.eq_spec(&c)); }
    } else if a.cmp_spec(&c) is Equal {
        if a.cmp_spec(&b) is Less && b.cmp_spec(&c) is Equal { assert(a.eq_spec(&c) && c.eq_spec(&b)); }
        if a.cmp_spec(&b) is Equal && b.cmp_spec(&c) is Less { assert(b.eq_spec(&a) && a.eq_spec(&c)); }
    }
}

/// `run` is some of the rows, and each of them compares equal to the first of these.
pub(super) open spec fn one_row<K: Ord>(rows: Seq<K>, run: (usize, usize)) -> bool {
    let first = rows[run.0 as int];
    &&& run.0 < run.1 <= rows.len()
    &&& forall|i: int| run.0 <= i < run.1 ==> same(first, #[trigger] rows[i])
}

/// The runs follow each other from the first row to `end`, and each ends where another row begins.
pub(super) open spec fn runs_to<K: Ord>(rows: Seq<K>, runs: Seq<(usize, usize)>, end: int) -> bool {
    &&& if runs.len() == 0 { end == 0 } else { runs[0].0 == 0 && runs.last().1 == end }
    &&& forall|r: int| 0 <= r < runs.len() ==> one_row(rows, #[trigger] runs[r])
    &&& forall|r: int| 0 < r < runs.len() ==> (#[trigger] runs[r]).0 == runs[r - 1].1
        && !same(rows[runs[r - 1].0 as int], rows[runs[r].0 as int])
}

/// No row comes before one that stands earlier.
#[verifier::opaque]
pub(super) open spec fn in_order<K: Ord>(rows: Seq<K>) -> bool {
    forall|i: int, j: int| #![trigger rows[i], rows[j]] 0 <= i <= j < rows.len() ==> !(rows[i].cmp_spec(&rows[j]) is Greater)
}

proof fn runs_follow<K: Ord>(rows: Seq<K>, runs: Seq<(usize, usize)>, a: int, b: int)
    requires runs_to(rows, runs, rows.len() as int), 0 <= a < b < runs.len(),
    ensures runs[a].1 <= runs[b].0,
    decreases b - a,
{
    assert(runs[b].0 == runs[b - 1].1);
    if a < b - 1 {
        runs_follow(rows, runs, a, b - 1);
        assert(one_row(rows, runs[b - 1]));
    }
}

/// On an ordered page the entries of one row all stand in one run, so the sweep judges and writes each row once.
pub(super) proof fn a_row_has_one_run<K: Ord>(rows: Seq<K>, runs: Seq<(usize, usize)>, a: int, b: int, i: int, j: int)
    requires
        obeys_cmp::<K>(), runs_to(rows, runs, rows.len() as int), in_order(rows),
        0 <= a < b < runs.len(), runs[a].0 <= i < runs[a].1, runs[b].0 <= j < runs[b].1,
    ensures !same(rows[i], rows[j]),
{
    comparison::<K>();
    reveal(in_order);
    assert(one_row(rows, runs[a]) && one_row(rows, runs[b]) && one_row(rows, runs[a + 1]));
    let (first, next) = (rows[runs[a].0 as int], rows[runs[a + 1].0 as int]);
    assert(runs[a + 1].0 == runs[a + 1 - 1].1);
    assert(!same(first, next));
    assert(!(first.cmp_spec(&next) is Greater));
    if a + 1 < b { runs_follow(rows, runs, a + 1, b); }
    assert(runs[a + 1].0 <= j);
    assert(!(next.cmp_spec(&rows[j]) is Greater));
    a_lawful_order_compares_three(first, next, rows[j]);
    assert(three(first, next, rows[j]));
    assert(!same(first, rows[j]));
    if same(rows[i], rows[j]) { assert(same(first, rows[i])); }
}

proof fn distinct_runs<K: Ord>(rows: Seq<K>, found: Seq<(usize, usize)>)
    requires obeys_cmp::<K>(), runs_to(rows, found, rows.len() as int), in_order(rows),
    ensures forall|a: int, b: int| 0 <= a < b < found.len()
        ==> !same(rows[(#[trigger] found[a]).0 as int], rows[(#[trigger] found[b]).0 as int]),
{
    assert forall|a: int, b: int| 0 <= a < b < found.len()
        implies !same(rows[(#[trigger] found[a]).0 as int], rows[(#[trigger] found[b]).0 as int]) by {
        assert(one_row(rows, found[a]) && one_row(rows, found[b]));
        a_row_has_one_run(rows, found, a, b, found[a].0 as int, found[b].0 as int);
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires obeys_cmp::<K>(), ensures out == same(*a, *b)))]
fn names_one_row<K: Ord>(a: &K, b: &K) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_cmp_ord); }
    matches!(a.cmp(b), Ordering::Equal)
}

/// The runs of entries that name one row: from where up to where. `rows` gives the row of each entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures
        runs_to(rows@, out@, rows@.len() as int),
        out@.len() <= rows@.len(),
        (out@.len() == 0) == (rows@.len() == 0),
        in_order(rows@) ==> forall|a: int, b: int| 0 <= a < b < out@.len()
            ==> !same(rows@[(#[trigger] out@[a]).0 as int], rows@[(#[trigger] out@[b]).0 as int]),
))]
pub(super) fn runs<K: Ord>(rows: &[K]) -> Vec<(usize, usize)> {
    let mut found: Vec<(usize, usize)> = Vec::new();
    let mut start: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant obeys_cmp::<K>(), found@.len() <= start <= rows@.len(), runs_to(rows@, found@, start as int),
            found@.len() > 0 && start < rows@.len() ==> !same(rows@[found@.last().0 as int], rows@[start as int]),
        decreases rows@.len() - start,
    ))]
    while start < rows.len() {
        let mut end = start + 1;
        #[cfg(verus_keep_ghost)]
        proof! { comparison::<K>(); assert(same(rows@[start as int], rows@[start as int])); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant obeys_cmp::<K>(), one_row(rows@, (start, end)),
            decreases rows@.len() - end,
        ))]
        while end < rows.len() && names_one_row(&rows[start], &rows[end]) { end += 1; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = found@; }
        found.push((start, end));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|r: int| 0 <= r < found@.len() implies one_row(rows@, #[trigger] found@[r]) by {
                if r < earlier.len() { assert(found@[r] == earlier[r]); }
            }
            assert forall|r: int| 0 < r < found@.len() implies (#[trigger] found@[r]).0 == found@[r - 1].1
                && !same(rows@[found@[r - 1].0 as int], rows@[found@[r].0 as int]) by {
                assert(found@[r - 1] == earlier[r - 1]);
                if r < earlier.len() { assert(found@[r] == earlier[r]); }
            }
            assert(found@[0] == if earlier.len() == 0 { (start, end) } else { earlier[0] });
        }
        start = end;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if in_order(rows@) {
            distinct_runs(rows@, found@);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn each_row_of_a_page_is_one_run() {
        assert_eq!(runs(&[1, 1, 2, 3, 3, 3]), [(0, 2), (2, 3), (3, 6)]);
        assert_eq!(runs(&[("a", 1), ("a", 1), ("b", 1), ("b", 2)]), [(0, 2), (2, 3), (3, 4)]);
        assert_eq!(runs(&[1, 2, 1]), [(0, 1), (1, 2), (2, 3)]);
        assert_eq!(runs::<u8>(&[]), []);
    }
}
