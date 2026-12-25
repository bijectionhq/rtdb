//! The sum of a maintained group's decimals, which rows of different scales join and leave.
//!
//! The scale of a sum is the finest scale that a row in it has, as it is for a fresh sum. So the scale goes back when the last
//! row of that scale leaves. The rows are counted by scale only while they have more than one, which is rare: the column of a
//! table has one scale. No row changes the total by more or less than its own number, so what a group shows does not depend on
//! the order in which its rows came. The Verus area is `decimal_sum`.

#![allow(unexpected_cfgs)]

use super::{counts::{Refusal, counted}, signed384::Signed384};
use crate::model::MAX_DECIMAL_PRECISION;
#[cfg(verus_keep_ghost)]
use super::signed384::tens_add;
#[cfg(verus_keep_ghost)]
use rtdb_value::tens::{tens, tens_rise};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exact incremental decimal sum with signed retractions.
///
/// Used in fixed-scale mode by `Reduction::DecimalSum` and `MeasureFold::DecimalSum`
/// (via [`Self::change`]), and in dynamically widening/contracting scale mode by
/// `Reduction::Sum` / `Reduction::Average` (via [`Self::change_widening`]).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct DecimalAccumulator {
    scale: u8,
    contributors: i64,
    total: Signed384,
    /// The rows of each scale from zero to `scale`, or nothing where all rows count at `scale`.
    rows: Vec<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The rows of all scales together.
pub open spec fn together(rows: Seq<i64>) -> int
    decreases rows.len(),
{
    if rows.len() == 0 { 0 } else { together(rows.drop_last()) + rows.last() }
}

/// The rows of the scale `at`, where `rows` counts them by scale or is empty.
pub open spec fn rows_in(rows: Seq<i64>, scale: u8, contributors: i64, at: int) -> int {
    if rows.len() == 0 {
        if at == scale { contributors as int } else { 0 }
    } else if 0 <= at < rows.len() {
        rows[at] as int
    } else {
        0
    }
}

/// `number` of the last places of `scale`, counted in the last places of the finest scale that a `u8` names.
pub open spec fn in_finest(number: int, scale: u8) -> int { number * tens((u8::MAX - scale) as nat) }

impl DecimalAccumulator {
    pub closed spec fn at_scale(self) -> u8 { self.scale }

    pub closed spec fn held(self) -> int { self.contributors as int }

    /// The sum itself, in the last places of the finest scale.
    pub closed spec fn sum(self) -> int { in_finest(self.total.number(), self.scale) }

    pub closed spec fn total_number(self) -> int { self.total.number() }

    pub closed spec fn rows_at(self, at: int) -> int { rows_in(self.rows@, self.scale, self.contributors, at) }

    pub closed spec fn extra(self) -> int { (8 * self.rows@.len()) as int }

    /// The most bytes beside the state itself after a row of `scale` came or left.
    pub closed spec fn room(self, scale: u8) -> int {
        if self.rows@.len() == 0 && (scale == self.scale || self.contributors == 0) {
            0
        } else {
            8 * (1 + if scale > self.scale { scale as int } else { self.scale as int })
        }
    }

    #[verifier::type_invariant]
    closed spec fn always(self) -> bool { self.stands() }

    closed spec fn stands(self) -> bool {
        &&& self.contributors >= 0
        &&& self.contributors == 0 ==> self.total.number() == 0
        &&& self.rows@.len() > 0 ==> {
            &&& self.rows@.len() == self.scale + 1
            &&& self.rows@[self.scale as int] > 0
            &&& self.contributors > 0
            &&& together(self.rows@) == self.contributors
            &&& forall|i: int| 0 <= i < self.rows@.len() ==> #[trigger] self.rows@[i] >= 0
        }
    }

    closed spec fn table(self, len: nat) -> Seq<i64> { Seq::new(len, |at: int| self.rows_at(at) as i64) }

    /// The table of `len` scales with `next` rows at `scale`.
    closed spec fn after(self, len: nat, scale: u8, next: i64) -> Seq<i64> { self.table(len).update(scale as int, next) }
}

proof fn one_changes(rows: Seq<i64>, at: int, next: i64)
    requires 0 <= at < rows.len(),
    ensures together(rows.update(at, next)) == together(rows) - rows[at] + next,
    decreases rows.len(),
{
    let changed = rows.update(at, next);
    if at == rows.len() - 1 {
        assert(changed.drop_last() =~= rows.drop_last());
    } else {
        one_changes(rows.drop_last(), at, next);
        assert(changed.drop_last() =~= rows.drop_last().update(at, next));
    }
}

proof fn nothing_together_is_nothing_apart(rows: Seq<i64>)
    requires forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] >= 0,
    ensures
        together(rows) >= 0,
        together(rows) == 0 <==> forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] == 0,
    decreases rows.len(),
{
    if rows.len() > 0 {
        let short = rows.drop_last();
        let last = rows.len() - 1;
        assert(rows[last] >= 0);
        assert forall|i: int| 0 <= i < short.len() implies #[trigger] short[i] >= 0 by { assert(rows[i] >= 0); }
        nothing_together_is_nothing_apart(short);
        if together(rows) == 0 {
            assert forall|i: int| 0 <= i < rows.len() implies #[trigger] rows[i] == 0 by {
                if i < last { assert(short[i] == 0); }
            }
        }
        if forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] == 0 {
            assert forall|i: int| 0 <= i < short.len() implies #[trigger] short[i] == 0 by { assert(rows[i] == 0); }
            assert(rows[last] == 0);
        }
    }
}

proof fn nothing_above(rows: Seq<i64>, len: int)
    requires 0 <= len <= rows.len(), forall|i: int| len <= i < rows.len() ==> #[trigger] rows[i] == 0,
    ensures together(rows.take(len)) == together(rows),
    decreases rows.len(),
{
    if len < rows.len() {
        let short = rows.drop_last();
        assert(rows[rows.len() - 1] == 0);
        assert forall|i: int| len <= i < short.len() implies #[trigger] short[i] == 0 by { assert(rows[i] == 0); }
        nothing_above(short, len);
        assert(short.take(len) =~= rows.take(len));
    } else {
        assert(rows.take(len) =~= rows);
    }
}

proof fn one_scale_holds_all(rows: Seq<i64>, at: int)
    requires
        0 <= at < rows.len(),
        rows[at] == together(rows),
        forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] >= 0,
    ensures forall|i: int| 0 <= i < rows.len() && i != at ==> #[trigger] rows[i] == 0,
{
    let rest = rows.update(at, 0);
    one_changes(rows, at, 0);
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] >= 0 by { assert(rows[i] >= 0); }
    nothing_together_is_nothing_apart(rest);
    assert forall|i: int| 0 <= i < rows.len() && i != at implies #[trigger] rows[i] == 0 by { assert(rest[i] == 0); }
}

/// The table of a state holds its rows, also where the state counts them at one scale.
proof fn the_table_holds_the_rows(state: DecimalAccumulator, len: nat)
    requires state.stands(), len > state.scale,
    ensures
        state.table(len).len() == len,
        together(state.table(len)) == state.contributors,
        forall|i: int| 0 <= i < len ==> #[trigger] state.table(len)[i] >= 0 && state.table(len)[i] == state.rows_at(i),
{
    let table = state.table(len);
    let top = state.scale as int;
    if state.rows@.len() == 0 {
        let rest = table.update(top, 0);
        one_changes(table, top, 0);
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == 0 by {}
        nothing_together_is_nothing_apart(rest);
    } else {
        assert(table.take(top + 1) =~= state.rows@);
        nothing_above(table, top + 1);
    }
}

/// The rows after a change: `contributors` together, `next` of them at `scale`, all others as before.
proof fn the_table_after_a_change(state: DecimalAccumulator, len: nat, scale: u8, next: i64, contributors: i64)
    requires
        state.stands(),
        len > state.scale,
        len > scale,
        next >= 0,
        next == state.rows_at(scale as int) + contributors - state.contributors,
    ensures
        state.after(len, scale, next).len() == len,
        together(state.after(len, scale, next)) == contributors,
        forall|i: int| 0 <= i < len ==> #[trigger] state.after(len, scale, next)[i] >= 0
            && state.after(len, scale, next)[i] == if i == scale { next as int } else { state.rows_at(i) },
{
    the_table_holds_the_rows(state, len);
    let table = state.table(len);
    assert(table[scale as int] == state.rows_at(scale as int));
    one_changes(table, scale as int, next);
    let after = state.after(len, scale, next);
    assert forall|i: int| 0 <= i < len implies #[trigger] after[i] >= 0
        && after[i] == if i == scale { next as int } else { state.rows_at(i) } by {
        assert(table[i] >= 0);
    }
}

/// The new state stands, and has the rows of the old one with the change.
proof fn the_new_rows_stand(
    state: DecimalAccumulator, scale: u8, next: i64, work: u8, contributors: i64, top: u8, rows: Seq<i64>,
)
    requires
        state.stands(),
        state.contributors > 0,
        contributors > 0,
        next >= 0,
        next == state.rows_at(scale as int) + contributors - state.contributors,
        work == if scale > state.scale { scale } else { state.scale },
        next > 0 ==> top == work,
        next == 0 ==> {
            &&& scale <= state.scale
            &&& top <= state.scale
            &&& forall|at: int| top < at && at != scale ==> #[trigger] state.rows_at(at) == 0
            &&& (top != scale && state.rows_at(top as int) > 0)
                || forall|at: int| at != scale ==> #[trigger] state.rows_at(at) == 0
        },
        ({
            let at_top = if top == scale { next as int } else { state.rows_at(top as int) };
            if at_top == contributors {
                rows.len() == 0
            } else {
                rows.len() == top + 1 && forall|at: int| 0 <= at <= top ==>
                    #[trigger] rows[at] == if at == scale { next as int } else { state.rows_at(at) }
            }
        }),
    ensures
        rows.len() > 0 ==> {
            &&& rows.len() == top + 1
            &&& rows[top as int] > 0
            &&& together(rows) == contributors
            &&& forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] >= 0
        },
        forall|at: int| #[trigger] rows_in(rows, top, contributors, at)
            == state.rows_at(at) + if at == scale { contributors - state.contributors } else { 0 },
{
    let len = (work + 1) as nat;
    let after = state.after(len, scale, next);
    the_table_after_a_change(state, len, scale, next, contributors);
    assert(state.rows_at(state.scale as int) > 0);
    assert(after[top as int] >= 0);
    if after[top as int] == 0 {
        assert forall|i: int| 0 <= i < after.len() implies #[trigger] after[i] == 0 by {
            if i != scale { assert(state.rows_at(i) == 0); }
        }
        nothing_together_is_nothing_apart(after);
    }
    assert forall|i: int| top < i < after.len() implies #[trigger] after[i] == 0 by {
        if i != scale { assert(state.rows_at(i) == 0); }
    }
    if rows.len() == 0 {
        one_scale_holds_all(after, top as int);
    } else {
        assert(rows =~= after.take(top + 1));
        nothing_above(after, top + 1);
        assert forall|i: int| 0 <= i < rows.len() implies #[trigger] rows[i] >= 0 by { assert(after[i] >= 0); }
    }
    assert forall|at: int| #[trigger] rows_in(rows, top, contributors, at)
        == state.rows_at(at) + if at == scale { contributors - state.contributors } else { 0 } by {
        if 0 <= at < after.len() { assert(after[at] == if at == scale { next as int } else { state.rows_at(at) }); }
    }
}

/// A sum that no row is left in has no row of any scale.
proof fn nobody_is_left(state: DecimalAccumulator, scale: u8, next: i64, work: u8)
    requires
        state.stands(),
        next >= 0,
        next == state.rows_at(scale as int) - state.contributors,
        work >= scale,
        work >= state.scale,
    ensures
        forall|at: int| #[trigger] state.rows_at(at) == if at == scale { state.contributors as int } else { 0 },
{
    let len = (work + 1) as nat;
    let after = state.after(len, scale, next);
    the_table_after_a_change(state, len, scale, next, 0);
    nothing_together_is_nothing_apart(after);
    assert forall|at: int| #[trigger] state.rows_at(at) == if at == scale { state.contributors as int } else { 0 } by {
        if 0 <= at < after.len() { assert(after[at] == 0); }
    }
}

/// Rows that neither come nor leave add nothing.
proof fn nothing_changes(state: DecimalAccumulator, unscaled: int, delta: i64, scale: u8)
    requires state.stands(),
    ensures
        delta == 0 ==> in_finest(unscaled * delta, scale) == 0,
        state.held() == 0 ==> state.sum() == 0,
{
    assert(0 * tens((u8::MAX - scale) as nat) == 0);
    assert(0 * tens((u8::MAX - state.scale) as nat) == 0);
    if delta == 0 { assert(unscaled * delta == 0) by (nonlinear_arith) requires delta == 0; }
}

/// A number brought up by `a` places and then by `b`.
proof fn brought_up_twice(number: int, a: nat, b: nat)
    ensures (number * tens(a)) * tens(b) == number * tens(a + b),
{
    tens_add(a, b);
    assert((number * tens(a)) * tens(b) == number * (tens(a) * tens(b))) by (nonlinear_arith);
}

/// The total of a change, told at the scale `top`, is the old total and the term, whatever scale they were added at.
proof fn the_term_is_added(number: int, from: u8, term: int, scale: u8, work: u8, sum: int, total: int, top: u8)
    requires
        from <= work,
        scale <= work,
        top <= work,
        sum == number * tens((work - from) as nat) + term * tens((work - scale) as nat),
        sum == total * tens((work - top) as nat),
    ensures in_finest(total, top) == in_finest(number, from) + in_finest(term, scale),
{
    let rest = (u8::MAX - work) as nat;
    brought_up_twice(number, (work - from) as nat, rest);
    brought_up_twice(term, (work - scale) as nat, rest);
    brought_up_twice(total, (work - top) as nat, rest);
    let (held, brought) = (number * tens((work - from) as nat), term * tens((work - scale) as nat));
    assert((held + brought) * tens(rest) == held * tens(rest) + brought * tens(rest)) by (nonlinear_arith);
    assert((work - from) as nat + rest == (u8::MAX - from) as nat);
    assert((work - scale) as nat + rest == (u8::MAX - scale) as nat);
    assert((work - top) as nat + rest == (u8::MAX - top) as nat);
}

/// Two states with the same rows and the same sum show the same number at the same scale.
pub(super) proof fn the_rows_decide_the_answer(tracked one: &DecimalAccumulator, tracked other: &DecimalAccumulator)
    requires
        one.held() > 0,
        other.held() > 0,
        one.sum() == other.sum(),
        forall|at: int| #[trigger] one.rows_at(at) == other.rows_at(at),
    ensures
        one.at_scale() == other.at_scale(),
        one.total_number() == other.total_number(),
{
    use_type_invariant(one);
    use_type_invariant(other);
    assert(one.rows_at(one.scale as int) == other.rows_at(one.scale as int));
    assert(one.rows_at(other.scale as int) == other.rows_at(other.scale as int));
    let (a, b, unit) = (one.total.number(), other.total.number(), tens((u8::MAX - one.scale) as nat));
    tens_rise(0, (u8::MAX - one.scale) as nat);
    assert(a == b) by (nonlinear_arith) requires a * unit == b * unit, unit >= 1;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalAccumulator {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.at_scale() == scale, out.held() == 0, out.sum() == 0, out.extra() == 0, out.room(scale) == 0,
        forall|at: int| #[trigger] out.rows_at(at) == 0,
    ))]
    pub(crate) fn new(scale: u8) -> Self {
        let total = Signed384::zero();
        #[cfg(verus_keep_ghost)]
        proof! { assert(0 * tens((u8::MAX - scale) as nat) == 0); }
        Self { scale, contributors: 0, total, rows: Vec::new() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.held(), out >= 0, out == 0 ==> forall|at: int| #[trigger] self.rows_at(at) == 0,
    ))]
    pub(crate) fn contributors(&self) -> i64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        self.contributors
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at_scale()))]
    pub(super) fn scale(&self) -> u8 { self.scale }

    /// The sum in the last places of its scale.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.number() == self.total_number(), in_finest(out.number(), self.at_scale()) == self.sum(),
    ))]
    pub(super) fn total(&self) -> Signed384 { self.total }

    /// The bytes that the state holds beside itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.extra()))]
    pub(super) fn extra_bytes(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        self.rows.len() as u64 * 8
    }

    /// The bytes that a row of `scale` can add. A budget admits them before the row is taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.extra() + out == self.room(scale)))]
    pub(super) fn growth(&self, scale: u8) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        if self.rows.is_empty() {
            if scale == self.scale || self.contributors == 0 { 0 }
            else if scale > self.scale { (scale as u64 + 1) * 8 }
            else { (self.scale as u64 + 1) * 8 }
        } else if scale > self.scale {
            (scale - self.scale) as u64 * 8
        } else {
            0
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.rows_at(scale as int)))]
    fn rows_of(&self, scale: u8) -> i64 {
        if self.rows.is_empty() {
            if scale == self.scale { self.contributors } else { 0 }
        } else if (scale as usize) < self.rows.len() {
            self.rows[scale as usize]
        } else {
            0
        }
    }

    /// The finest scale beside `scale` that a row has, or zero without one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= self.at_scale(),
        forall|at: int| out < at && at != scale ==> #[trigger] self.rows_at(at) == 0,
        (out != scale && self.rows_at(out as int) > 0) || forall|at: int| at != scale ==> #[trigger] self.rows_at(at) == 0,
    ))]
    fn finest_beside(&self, scale: u8) -> u8 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        let mut top = self.scale;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.stands(),
                top <= self.scale,
                forall|at: int| top < at && at != scale ==> #[trigger] self.rows_at(at) == 0,
            decreases top,
        ))]
        while top > 0 {
            if top != scale && self.rows_of(top) > 0 {
                return top;
            }
            top -= 1;
        }
        top
    }

    /// The rows by scale up to `top` with `next` rows at `scale`, or nothing where `top` has all `contributors`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let at_top = if top == scale { next as int } else { self.rows_at(top as int) };
        if at_top == contributors {
            out@.len() == 0
        } else {
            out@.len() == top + 1 && forall|at: int| 0 <= at <= top ==>
                #[trigger] out@[at] == if at == scale { next as int } else { self.rows_at(at) }
        }
    })))]
    fn by_scale(&self, scale: u8, next: i64, top: u8, contributors: i64) -> Vec<i64> {
        let at_top = if top == scale { next } else { self.rows_of(top) };
        if at_top == contributors {
            return Vec::new();
        }
        let len = top as usize + 1;
        let mut rows: Vec<i64> = Vec::with_capacity(len);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                len == top + 1,
                rows@.len() <= len,
                forall|at: int| 0 <= at < rows@.len() ==>
                    #[trigger] rows@[at] == if at == scale { next as int } else { self.rows_at(at) },
            decreases len - rows@.len(),
        ))]
        while rows.len() < len {
            let at = rows.len() as u8;
            let held = if at == scale { next } else { self.rows_of(at) };
            rows.push(held);
        }
        rows
    }

    /// Takes a row into a sum of a fixed scale, which is no coarser than the row's. A refused change leaves the sum as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Err ==> *final(self) == *old(self),
        final(self).at_scale() == old(self).at_scale(),
        out is Ok ==> final(self).held() == old(self).held() + delta,
        out is Ok && final(self).held() > 0 ==> final(self).sum() == old(self).sum() + in_finest(unscaled * delta, scale),
        out is Ok && final(self).held() == 0 ==> final(self).sum() == 0,
    ))]
    pub(crate) fn change(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(&*self);
            nothing_changes(*self, unscaled as int, delta, scale);
        }
        if delta == 0 {
            return Ok(());
        }
        if scale > self.scale || self.scale > MAX_DECIMAL_PRECISION || !self.rows.is_empty() {
            return Err(Refusal::InvalidMeasure);
        }
        let contributors = counted(self.contributors, delta)?;
        let total = if contributors == 0 {
            Signed384::zero()
        } else {
            self.total.plus_term(0, unscaled, delta, self.scale - scale).ok_or(Refusal::Overflow)?
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if contributors > 0 {
                assert(total.number() * tens(0) == total.number());
                the_term_is_added(self.total.number(), self.scale, unscaled * delta, scale, self.scale, total.number(),
                    total.number(), self.scale);
            } else {
                assert(0 * tens((u8::MAX - self.scale) as nat) == 0);
            }
        }
        *self = Self { scale: self.scale, contributors, total, rows: Vec::new() };
        Ok(())
    }

    /// Takes a row of any scale, and tells the sum at the finest scale that a row has afterwards. A refused change leaves the sum
    /// as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Err ==> *final(self) == *old(self),
        out is Ok ==> final(self).held() == old(self).held() + delta,
        out is Ok ==> forall|at: int| #[trigger] final(self).rows_at(at)
            == old(self).rows_at(at) + if at == scale { delta as int } else { 0 },
        out is Ok && final(self).held() > 0 ==> final(self).sum() == old(self).sum() + in_finest(unscaled * delta, scale),
        out is Ok && delta != 0 ==> final(self).extra() <= old(self).room(scale),
        out is Ok && delta < 0 ==> final(self).extra() <= old(self).extra(),
        delta != 0 && scale > MAX_DECIMAL_PRECISION ==> out is Err,
    ))]
    pub(crate) fn change_widening(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(&*self);
            nothing_changes(*self, unscaled as int, delta, scale);
        }
        if delta == 0 {
            return Ok(());
        }
        if scale > MAX_DECIMAL_PRECISION {
            return Err(Refusal::InvalidMeasure);
        }
        let contributors = counted(self.contributors, delta)?;
        if self.rows.is_empty() && (scale == self.scale || self.contributors == 0) {
            let total = if contributors == 0 {
                Signed384::zero()
            } else {
                self.total.plus_term(0, unscaled, delta, 0).ok_or(Refusal::Overflow)?
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                if contributors > 0 {
                    assert(total.number() * tens(0) == total.number());
                    if self.contributors == 0 {
                        assert(0 * tens((u8::MAX - self.scale) as nat) == 0);
                        assert(0 * tens((u8::MAX - scale) as nat) == 0);
                    }
                    the_term_is_added(self.total.number(), scale, unscaled * delta, scale, scale, total.number(),
                        total.number(), scale);
                }
            }
            *self = Self { scale, contributors, total, rows: Vec::new() };
            return Ok(());
        }
        let next = counted(self.rows_of(scale), delta)?;
        let work = if scale > self.scale { scale } else { self.scale };
        let sum = self.total.plus_term(work - self.scale, unscaled, delta, work - scale).ok_or(Refusal::Overflow)?;
        if contributors == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { nobody_is_left(*self, scale, next, work); }
            *self = Self::new(0);
            return Ok(());
        }
        let top = if next > 0 { work } else { self.finest_beside(scale) };
        let total = if top < work { sum.over_ten_to(work - top).ok_or(Refusal::Overflow)? } else { sum };
        let rows = self.by_scale(scale, next, top, contributors);
        #[cfg(verus_keep_ghost)]
        proof! {
            the_new_rows_stand(*self, scale, next, work, contributors, top, rows@);
            assert(sum.number() * tens(0) == sum.number());
            the_term_is_added(self.total.number(), self.scale, unscaled * delta, scale, work, sum.number(), total.number(), top);
        }
        *self = Self { scale: top, contributors, total, rows };
        Ok(())
    }
}
