//! The one fold over a sequence: a total that adds one row after the other.
//!
//! The bytes a log holds, what a bound spent and the rows of a table are each a recursion over a sequence, and each owner
//! needs the same facts of it: two parts total what the whole does, and a part never exceeds the whole. An owner keeps its
//! own recursion and shows that it [`folds`] in a [`lawful`] monoid. The facts then hold for it.
//!
//! This module holds laws only. Lean `RTDB.Algebra.Fold` states them too.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A way to combine two totals, and the total of nothing.
#[verifier::reject_recursive_types(M)]
pub ghost struct Monoid<M> {
    pub unit: M,
    pub op: spec_fn(M, M) -> M,
}

pub open spec fn combined<M>(by: Monoid<M>, left: M, right: M) -> M { (by.op)(left, right) }

#[verifier::opaque]
pub open spec fn lawful<M>(by: Monoid<M>) -> bool {
    &&& forall|a: M| #[trigger] combined(by, by.unit, a) == a
    &&& forall|a: M| #[trigger] combined(by, a, by.unit) == a
    &&& forall|a: M, b: M, c: M|
        #[trigger] combined(by, combined(by, a, b), c) == combined(by, a, combined(by, b, c))
}

/// What a fold says of `total` at one sequence: nothing totals the unit, and the last row is added last.
pub open spec fn folds_at<T, M>(total: spec_fn(Seq<T>) -> M, by: Monoid<M>, of: spec_fn(T) -> M, rows: Seq<T>) -> bool {
    total(rows) == if rows.len() == 0 { by.unit } else { combined(by, total(rows.drop_last()), of(rows.last())) }
}

pub open spec fn folds<T, M>(total: spec_fn(Seq<T>) -> M, by: Monoid<M>, of: spec_fn(T) -> M) -> bool {
    forall|rows: Seq<T>| #[trigger] folds_at(total, by, of, rows)
}

/// The whole totals what its two parts total.
pub proof fn parts_join<T, M>(total: spec_fn(Seq<T>) -> M, by: Monoid<M>, of: spec_fn(T) -> M, left: Seq<T>, right: Seq<T>)
    requires lawful(by), folds(total, by, of),
    ensures total(left + right) == combined(by, total(left), total(right)),
    decreases right.len(),
{
    reveal(lawful);
    assert(folds_at(total, by, of, right));
    if right.len() == 0 {
        assert(left + right =~= left);
        assert(combined(by, total(left), by.unit) == total(left));
    } else {
        let rest = right.drop_last();
        parts_join(total, by, of, left, rest);
        assert((left + right).drop_last() =~= left + rest);
        assert((left + right).last() == right.last());
        assert(folds_at(total, by, of, left + right));
        assert(combined(by, combined(by, total(left), total(rest)), of(right.last()))
            == combined(by, total(left), combined(by, total(rest), of(right.last()))));
    }
}

/// Whole numbers under addition.
pub open spec fn adding() -> Monoid<int> { Monoid { unit: 0, op: |left: int, right: int| left + right } }

pub proof fn adding_is_lawful()
    ensures lawful(adding()),
{
    reveal(lawful);
}

/// Sequences, one after the other.
pub open spec fn joining<R>() -> Monoid<Seq<R>> {
    Monoid { unit: Seq::empty(), op: |left: Seq<R>, right: Seq<R>| left + right }
}

pub proof fn joining_is_lawful<R>()
    ensures lawful(joining::<R>()),
{
    reveal(lawful);
    let by = joining::<R>();
    assert forall|a: Seq<R>| #[trigger] combined(by, by.unit, a) == a by { assert(Seq::<R>::empty() + a =~= a); }
    assert forall|a: Seq<R>| #[trigger] combined(by, a, by.unit) == a by { assert(a + Seq::<R>::empty() =~= a); }
    assert forall|a: Seq<R>, b: Seq<R>, c: Seq<R>|
        #[trigger] combined(by, combined(by, a, b), c) == combined(by, a, combined(by, b, c)) by {
        assert((a + b) + c =~= a + (b + c));
    }
}

proof fn a_total_is_no_debt<T>(total: spec_fn(Seq<T>) -> int, of: spec_fn(T) -> int, rows: Seq<T>)
    requires folds(total, adding(), of), forall|row: T| 0 <= #[trigger] of(row),
    ensures 0 <= total(rows),
    decreases rows.len(),
{
    assert(folds_at(total, adding(), of, rows));
    if rows.len() > 0 { a_total_is_no_debt(total, of, rows.drop_last()); }
}

/// A leading part never exceeds the whole, so adding it up cannot overflow where the whole does not.
pub proof fn a_part_fits<T>(total: spec_fn(Seq<T>) -> int, of: spec_fn(T) -> int, rows: Seq<T>, count: int)
    requires
        folds(total, adding(), of), forall|row: T| 0 <= #[trigger] of(row),
        0 <= count <= rows.len(),
    ensures 0 <= total(rows.take(count)) <= total(rows),
{
    adding_is_lawful();
    parts_join(total, adding(), of, rows.take(count), rows.skip(count));
    assert(rows.take(count) + rows.skip(count) =~= rows);
    a_total_is_no_debt(total, of, rows.take(count));
    a_total_is_no_debt(total, of, rows.skip(count));
}

/// The sum of a list of amounts.
pub open spec fn sum(amounts: Seq<u64>) -> nat
    decreases amounts.len(),
{
    if amounts.len() == 0 { 0 } else { sum(amounts.drop_last()) + amounts.last() as nat }
}

pub open spec fn summing() -> spec_fn(Seq<u64>) -> int { |amounts: Seq<u64>| sum(amounts) as int }

pub open spec fn amount() -> spec_fn(u64) -> int { |amount: u64| amount as int }

pub proof fn a_sum_folds()
    ensures folds(summing(), adding(), amount()),
{
    assert forall|amounts: Seq<u64>| #[trigger] folds_at(summing(), adding(), amount(), amounts) by {}
}

pub proof fn sums_join(left: Seq<u64>, right: Seq<u64>)
    ensures sum(left + right) == sum(left) + sum(right),
{
    a_sum_folds();
    adding_is_lawful();
    parts_join(summing(), adding(), amount(), left, right);
}

pub proof fn sum_from_the_front(amounts: Seq<u64>)
    requires amounts.len() > 0,
    ensures sum(amounts) == amounts[0] + sum(amounts.skip(1)),
{
    let one = amounts.take(1);
    sums_join(one, amounts.skip(1));
    assert(one + amounts.skip(1) =~= amounts);
    assert(sum(one.drop_last()) == 0);
    assert(sum(one) == amounts[0]);
}

pub proof fn a_part_of_a_sum_fits(amounts: Seq<u64>, count: int)
    requires 0 <= count <= amounts.len(),
    ensures sum(amounts.take(count)) <= sum(amounts),
{
    a_sum_folds();
    a_part_fits(summing(), amount(), amounts, count);
}

}
