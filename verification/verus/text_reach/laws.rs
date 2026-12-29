// What a ranked text read promises: no row joins its answer without an entry in one of its ranges.

use crate::expr::{Expr, meant, within};
use crate::reach::{among, candidates};
use vstd::prelude::*;

verus! {

/// A posting of the row lies in a range of a pattern or of a term. `held` has the ranges that hold an entry of the row.
pub open spec fn posted<R>(held: Set<R>, dictionary: Seq<R>, terms: Seq<Vec<R>>) -> bool {
    ||| exists|i: int| 0 <= i < dictionary.len() && held.contains(#[trigger] dictionary[i])
    ||| exists|term: int, i: int| 0 <= term < terms.len() && 0 <= i < terms[term]@.len() && held.contains(#[trigger] terms[term]@[i])
}

pub open spec fn seen<R>(held: Set<R>, ranges: Seq<&R>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && held.contains(*(#[trigger] ranges[i]))
}

/// A query tells two documents apart only by their operands.
proof fn operands_decide(expr: Expr, frequencies: Seq<u32>, found: Seq<bool>, none: Seq<u32>, unfound: Seq<bool>)
    requires
        within(expr, frequencies.len(), found.len()),
        within(expr, none.len(), unfound.len()),
        forall|i: int| 0 <= i < frequencies.len() ==> #[trigger] frequencies[i] == 0,
        forall|i: int| 0 <= i < none.len() ==> #[trigger] none[i] == 0,
        forall|i: int| 0 <= i < found.len() ==> !#[trigger] found[i],
        forall|i: int| 0 <= i < unfound.len() ==> !#[trigger] unfound[i],
    ensures meant(expr, frequencies, found) == meant(expr, none, unfound),
    decreases expr,
{
    reveal(within);
    reveal(meant);
    match expr {
        Expr::And(left, right) | Expr::Or(left, right) => {
            operands_decide(*left, frequencies, found, none, unfound);
            operands_decide(*right, frequencies, found, none, unfound);
        }
        Expr::Not(operand) => operands_decide(*operand, frequencies, found, none, unfound),
        Expr::Term(_) | Expr::Phrase(_) => {}
    }
}

/// A row that the query takes has an entry in a candidate range. `frequencies` and `found` are what the row holds. A term
/// that it holds is posted in the ranges of that term or under the prefix of a pattern, also when no row held it before.
pub(crate) fn a_row_that_joins_is_a_candidate<R>(
    expr: &Expr, frequencies: &[u32], found: &[bool], none: &[u32], unfound: &[bool],
    dictionary: &[R], documents: &[R], terms: &[Vec<R>], Ghost(held): Ghost<Set<R>>,
)
    requires
        within(*expr, frequencies@.len(), found@.len()),
        within(*expr, none@.len(), unfound@.len()),
        forall|i: int| 0 <= i < none@.len() ==> #[trigger] none@[i] == 0,
        forall|i: int| 0 <= i < unfound@.len() ==> !#[trigger] unfound@[i],
        forall|p: int| 0 <= p < found@.len() && #[trigger] found@[p]
            ==> exists|t: int| 0 <= t < frequencies@.len() && #[trigger] frequencies@[t] != 0,
        forall|t: int| 0 <= t < frequencies@.len() && #[trigger] frequencies@[t] != 0 ==> posted(held, dictionary@, terms@),
        exists|i: int| 0 <= i < documents@.len() && held.contains(#[trigger] documents@[i]),
{
    let joins = expr.matches(frequencies, found);
    let every_document = expr.matches(none, unfound);
    let out = candidates(dictionary, documents, every_document, terms);
    proof {
        if joins {
            if posted(held, dictionary@, terms@) {
                if exists|i: int| 0 <= i < dictionary@.len() && held.contains(#[trigger] dictionary@[i]) {
                    let i = choose|i: int| 0 <= i < dictionary@.len() && held.contains(#[trigger] dictionary@[i]);
                    assert(among(out@, dictionary@[i]));
                } else {
                    let (t, i) = choose|t: int, i: int|
                        0 <= t < terms@.len() && 0 <= i < terms@[t]@.len() && held.contains(#[trigger] terms@[t]@[i]);
                    assert(among(out@, terms@[t]@[i]));
                }
            } else {
                operands_decide(*expr, frequencies@, found@, none@, unfound@);
                let i = choose|i: int| 0 <= i < documents@.len() && held.contains(#[trigger] documents@[i]);
                assert(among(out@, documents@[i]));
            }
            assert(seen(held, out@));
        }
    }
    assert(joins ==> seen(held, out@));
}

}
