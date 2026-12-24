//! The rows of a columnar page that a filter selects.
//!
//! [`masked`] answers for each row of a page what `meaning::decided` answers for the row alone: whether the filter's
//! truth over it is known to be the value asked for. So a page that is filtered in columns keeps the rows that
//! `Filter::matches` keeps. The kernels over Arrow arrays are in `kernels.rs`, which the Verus area `filter_meaning`
//! replaces with a specification of what each answers for one row.

#![allow(unexpected_cfgs)]

use crate::filter::{Column, Compare, Filter};
use crate::model::Value;
use crate::seek::term::negated;
use super::meaning::{any_null, is_null};
use super::kernels::{self, Mask, Page, Result};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::leaf;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::meaning::{connectives, each_is, holds_null, holds_value, null, one_is, one_more, truth};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::truth::membership;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The mask selects the rows of `page` over which the truth of `filter` is `want`.
pub open spec fn selects(mask: Mask, page: Page, filter: Filter, want: bool) -> bool {
    &&& mask.bits().len() == kernels::rows(page)
    &&& forall|i: int| 0 <= i < kernels::rows(page)
        ==> #[trigger] mask.bits()[i] == (truth(filter, kernels::row(page, i)) == Some(want))
}

pub open spec fn listed(values: Seq<Value>, value: Value, n: int) -> bool {
    exists|k: int| 0 <= k < n && leaf::order(#[trigger] values[k], value) == Ordering::Equal
}

proof fn one_more_value(values: Seq<Value>, value: Value, n: int)
    requires 0 <= n < values.len(),
    ensures listed(values, value, n + 1) == (listed(values, value, n) || leaf::order(values[n], value) == Ordering::Equal),
{
    if listed(values, value, n) {
        let k = choose|k: int| 0 <= k < n && leaf::order(#[trigger] values[k], value) == Ordering::Equal;
        assert(leaf::order(values[k], value) == Ordering::Equal);
    }
    if listed(values, value, n + 1) && leaf::order(values[n], value) != Ordering::Equal {
        let k = choose|k: int| 0 <= k < n + 1 && leaf::order(#[trigger] values[k], value) == Ordering::Equal;
        assert(k != n);
        assert(leaf::order(values[k], value) == Ordering::Equal);
    }
}

}

/// The rows whose membership in `values` is known to be `want`. A null in the list ties with no value.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Ok(mask) ==> {
        &&& mask.bits().len() == kernels::rows(*page)
        &&& forall|i: int| 0 <= i < kernels::rows(*page) ==> #[trigger] mask.bits()[i] == (membership(
            holds_null(values@), !null(kernels::row(*page, i)(*column)), holds_value(values@, kernels::row(*page, i)(*column)),
        ) == Some(want))
    },
))]
fn within(page: &Page<'_>, column: &Column, values: &[Value], want: bool) -> Result<Mask> {
    // Beside a null member no value is known to be outside the list.
    if !want && any_null(values) { return Ok(kernels::filled(page, false)); }
    let mut acc = if want { kernels::filled(page, false) } else { kernels::present(page, column) };
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= values@.len(),
            acc.bits().len() == kernels::rows(*page),
            forall|i: int| 0 <= i < kernels::rows(*page) ==> #[trigger] acc.bits()[i] == (!null(kernels::row(*page, i)(*column))
                && listed(values@, kernels::row(*page, i)(*column), at as int) == want),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| 0 <= i < kernels::rows(*page) implies
                #[trigger] listed(values@, kernels::row(*page, i)(*column), at + 1)
                    == (listed(values@, kernels::row(*page, i)(*column), at as int)
                        || leaf::order(values@[at as int], kernels::row(*page, i)(*column)) == Ordering::Equal) by {
                one_more_value(values@, kernels::row(*page, i)(*column), at as int);
            }
            assert forall|i: int| 0 <= i < kernels::rows(*page) implies {
                let own = #[trigger] kernels::row(*page, i)(*column);
                let value = values@[at as int];
                &&& (leaf::order(value, own) == Ordering::Equal) == (leaf::order(own, value) == Ordering::Equal)
                &&& leaf::order(value, own) == Ordering::Equal ==> null(value) == null(own)
            } by {
                leaf::ties(values@[at as int], kernels::row(*page, i)(*column));
            }
        }
        if !is_null(&values[at]) {
            let next = kernels::compare(page, column, if want { Compare::Eq } else { Compare::Ne }, &values[at])?;
            acc = if want { kernels::either(&acc, &next) } else { kernels::both(&acc, &next) };
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| 0 <= i < kernels::rows(*page) implies #[trigger] acc.bits()[i]
                == (!null(kernels::row(*page, i)(*column)) && listed(values@, kernels::row(*page, i)(*column), at + 1) == want) by {
                assert(listed(values@, kernels::row(*page, i)(*column), at + 1)
                    == (listed(values@, kernels::row(*page, i)(*column), at as int)
                        || leaf::order(values@[at as int], kernels::row(*page, i)(*column)) == Ordering::Equal));
            }
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|i: int| 0 <= i < kernels::rows(*page) implies
            listed(values@, #[trigger] kernels::row(*page, i)(*column), values@.len() as int)
                == holds_value(values@, kernels::row(*page, i)(*column)) by {}
    }
    Ok(acc)
}

/// The rows over which every term is known to be `want`, or over which some term is. It stops where no later term can
/// change a row.
// The contract speaks of the vector, whose terms are smaller than the vector itself.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Ok(mask) ==> {
        &&& mask.bits().len() == kernels::rows(*page)
        &&& forall|i: int| 0 <= i < kernels::rows(*page) ==> #[trigger] mask.bits()[i] == if every {
            each_is(terms@, kernels::row(*page, i), terms@.len(), want)
        } else {
            one_is(terms@, kernels::row(*page, i), terms@.len(), want)
        }
    },
    decreases *terms, 1nat,
))]
fn joined(page: &Page<'_>, terms: &Vec<Filter>, want: bool, every: bool) -> Result<Mask> {
    let mut acc = kernels::filled(page, every);
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= terms@.len(),
            acc.bits().len() == kernels::rows(*page),
            forall|i: int| 0 <= i < kernels::rows(*page) ==> #[trigger] acc.bits()[i] == if every {
                each_is(terms@, kernels::row(*page, i), at as nat, want)
            } else {
                one_is(terms@, kernels::row(*page, i), at as nat, want)
            },
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        let next = masked(page, &terms[at], want)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost was = acc; }
        acc = if every { kernels::both(&acc, &next) } else { kernels::either(&acc, &next) };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| 0 <= i < kernels::rows(*page) implies #[trigger] acc.bits()[i] == if every {
                each_is(terms@, kernels::row(*page, i), (at + 1) as nat, want)
            } else {
                one_is(terms@, kernels::row(*page, i), (at + 1) as nat, want)
            } by {
                one_more(terms@, kernels::row(*page, i), (at + 1) as nat, want);
                assert(was.bits()[i] == if every {
                    each_is(terms@, kernels::row(*page, i), at as nat, want)
                } else {
                    one_is(terms@, kernels::row(*page, i), at as nat, want)
                });
                assert(next.bits()[i] == (truth(terms@[at as int], kernels::row(*page, i)) == Some(want)));
            }
        }
        at += 1;
        if kernels::settled(&acc, !every) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| 0 <= i < kernels::rows(*page) implies #[trigger] acc.bits()[i] == if every {
                    each_is(terms@, kernels::row(*page, i), terms@.len(), want)
                } else {
                    one_is(terms@, kernels::row(*page, i), terms@.len(), want)
                } by {
                    let row = kernels::row(*page, i);
                    assert(acc.bits().len() == kernels::rows(*page));
                    assert(acc.bits()[i] == !every);
                    if every {
                        if each_is(terms@, row, terms@.len(), want) { assert(each_is(terms@, row, at as nat, want)); }
                    } else {
                        assert(acc.bits()[i]);
                        assert(one_is(terms@, row, at as nat, want));
                        let k = choose|k: int| 0 <= k < at && truth(#[trigger] terms@[k], row) == Some(want);
                        assert(truth(terms@[k], row) == Some(want));
                    }
                }
            }
            return Ok(acc);
        }
    }
    Ok(acc)
}

/// The rows of `page` over which the truth of `filter` is known to be `want`, as `meaning::decided` answers one row. An
/// unknown truth is neither, so `Not` asks its term for the other value.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Ok(mask) ==> selects(mask, *page, *filter, want),
    decreases *filter, 0nat,
))]
pub(crate) fn masked(page: &Page<'_>, filter: &Filter, want: bool) -> Result<Mask> {
    match filter {
        Filter::Compare { column, op, value } => {
            if is_null(value) { return Ok(kernels::filled(page, false)); }
            kernels::compare(page, column, if want { *op } else { negated(*op) }, value)
        }
        Filter::In { column, values } => within(page, column, values.as_slice(), want),
        Filter::Prefix { column, prefix } => kernels::starts_with(page, column, prefix, want),
        Filter::IsNull(column) => {
            let present = kernels::present(page, column);
            Ok(if want { kernels::flipped(&present) } else { present })
        }
        Filter::Contains { column, value } => kernels::contains(page, column, value, want),
        Filter::Not(term) => masked(page, term, !want),
        // A conjunction is true where every term is and false where any term is. A disjunction is its dual.
        Filter::And(terms) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| 0 <= i < kernels::rows(*page) implies
                    (truth(*filter, #[trigger] kernels::row(*page, i)) == Some(want)) == if want {
                        each_is(terms@, kernels::row(*page, i), terms@.len(), true)
                    } else {
                        one_is(terms@, kernels::row(*page, i), terms@.len(), false)
                    } by { connectives(*terms, kernels::row(*page, i), terms@.len()); }
            }
            joined(page, terms, want, want)
        }
        Filter::Or(terms) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| 0 <= i < kernels::rows(*page) implies
                    (truth(*filter, #[trigger] kernels::row(*page, i)) == Some(want)) == if want {
                        one_is(terms@, kernels::row(*page, i), terms@.len(), true)
                    } else {
                        each_is(terms@, kernels::row(*page, i), terms@.len(), false)
                    } by { connectives(*terms, kernels::row(*page, i), terms@.len()); }
            }
            joined(page, terms, want, !want)
        }
        Filter::Keyset { .. } | Filter::PlaceSet { .. } | Filter::PlaceSetUnion { .. } => Err(kernels::unsupported()),
    }
}
