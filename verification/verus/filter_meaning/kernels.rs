//! The specification that stands for `filter/kernels.rs`: what each kernel answers for one row of a page. The proof takes
//! from production that a kernel compares, tests and combines the columns of the page row by row, in the canonical order,
//! or refuses.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::filter::{Column, Compare};
use crate::leaf::{order, prefixed};
use crate::meaning::{contained, null};
use crate::model::Value;
use crate::term::admits;

verus! {

pub struct Refused;

pub type Result<T> = core::result::Result<T, Refused>;

pub struct Page<'a> { pub held: &'a u64 }

#[verifier::external_body]
pub struct Mask { held: Vec<bool> }

impl Mask {
    pub uninterp spec fn bits(&self) -> Seq<bool>;
}

pub uninterp spec fn rows(page: Page) -> nat;

/// The columns of row `i`.
pub uninterp spec fn row(page: Page, i: int) -> spec_fn(Column) -> Value;

#[verifier::external_body]
pub fn unsupported() -> Refused { unimplemented!() }

#[verifier::external_body]
pub fn filled(page: &Page<'_>, value: bool) -> (out: Mask)
    ensures out.bits() == Seq::new(rows(*page), |i: int| value),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn both(left: &Mask, right: &Mask) -> (out: Mask)
    requires left.bits().len() == right.bits().len(),
    ensures out.bits() == Seq::new(left.bits().len(), |i: int| left.bits()[i] && right.bits()[i]),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn either(left: &Mask, right: &Mask) -> (out: Mask)
    requires left.bits().len() == right.bits().len(),
    ensures out.bits() == Seq::new(left.bits().len(), |i: int| left.bits()[i] || right.bits()[i]),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn flipped(mask: &Mask) -> (out: Mask)
    ensures out.bits() == Seq::new(mask.bits().len(), |i: int| !mask.bits()[i]),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn settled(mask: &Mask, value: bool) -> (out: bool)
    ensures out == (forall|i: int| 0 <= i < mask.bits().len() ==> #[trigger] mask.bits()[i] == value),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn present(page: &Page<'_>, column: &Column) -> (out: Mask)
    ensures out.bits() == Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column))),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn compare(page: &Page<'_>, column: &Column, op: Compare, value: &Value) -> (out: Result<Mask>)
    requires !null(*value),
    ensures out matches Ok(mask) ==> mask.bits() == Seq::new(rows(*page), |i: int|
        !null(row(*page, i)(*column)) && admits(op, order(row(*page, i)(*column), *value))),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn starts_with(page: &Page<'_>, column: &Column, prefix: &Value, want: bool) -> (out: Result<Mask>)
    ensures out matches Ok(mask) ==> !null(*prefix) && mask.bits() == Seq::new(rows(*page), |i: int|
        !null(row(*page, i)(*column)) && prefixed(row(*page, i)(*column), *prefix) == want),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn contains(page: &Page<'_>, column: &Column, value: &Value, want: bool) -> (out: Result<Mask>)
    ensures out matches Ok(mask) ==> mask.bits() == Seq::new(rows(*page), |i: int|
        contained(row(*page, i)(*column), *value) == Some(want)),
{
    unimplemented!()
}

}
