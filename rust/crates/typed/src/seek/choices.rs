//! The ways to take one value for each of several columns.
//!
//! A seek reads one range of an index for each way. A way that is missing loses its rows, and one that comes twice gives them
//! twice. The Verus area is `seek_choices`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `choice` names a value of each column by its number, where column `c` has `counts[c]` values.
pub open spec fn picks(choice: Seq<usize>, counts: Seq<usize>) -> bool {
    choice.len() == counts.len() && forall|c: int| 0 <= c < counts.len() ==> #[trigger] choice[c] < counts[c]
}

pub open spec fn lists(choices: Seq<Vec<usize>>, choice: Seq<usize>) -> bool {
    exists|j: int| 0 <= j < choices.len() && (#[trigger] choices[j])@ == choice
}

pub open spec fn distinct(choices: Seq<Vec<usize>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < choices.len() ==> (#[trigger] choices[i])@ != (#[trigger] choices[j])@
}

/// `choice` is one of `from` with a value below `width` behind it, and that comes before value `value` behind number `at`.
pub open spec fn made(choice: Seq<usize>, from: Seq<Vec<usize>>, width: usize, at: int, value: int) -> bool {
    exists|q: int, u: usize| 0 <= q < from.len() && u < width && (q < at || q == at && u < value)
        && choice == #[trigger] from[q]@.push(u)
}

proof fn a_later_choice_is_new(from: Seq<Vec<usize>>, width: usize, at: int, value: usize, choice: Seq<usize>)
    requires distinct(from), 0 <= at < from.len(), made(choice, from, width, at, value as int),
    ensures choice != from[at]@.push(value),
{
    let (q, u) = choose|q: int, u: usize| 0 <= q < from.len() && u < width && (q < at || q == at && u < value)
        && choice == #[trigger] from[q]@.push(u);
    if choice == from[at]@.push(value) {
        assert(from[q]@ =~= choice.drop_last());
        assert(from[at]@ =~= choice.drop_last());
        assert(choice.last() == u && choice.last() == value);
        assert(q == at);
    }
}

proof fn made_stays(choice: Seq<usize>, from: Seq<Vec<usize>>, width: usize, at: int, value: int, next_at: int, next_value: int)
    requires made(choice, from, width, at, value), at < next_at || at == next_at && value <= next_value,
    ensures made(choice, from, width, next_at, next_value),
{
    let (q, u) = choose|q: int, u: usize| 0 <= q < from.len() && u < width && (q < at || q == at && u < value)
        && choice == #[trigger] from[q]@.push(u);
    assert(choice == from[q]@.push(u));
}

}

/// Every choice of `from` with each of `width` values behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires distinct(from@),
    ensures
        forall|q: int, u: usize| 0 <= q < from@.len() && u < width ==> lists(out@, #[trigger] from@[q]@.push(u)),
        forall|j: int| 0 <= j < out@.len() ==> made((#[trigger] out@[j])@, from@, width, from@.len() as int, 0),
        distinct(out@),
))]
fn extended(from: &[Vec<usize>], width: usize) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= from@.len(),
            distinct(from@),
            forall|q: int, u: usize| 0 <= q < at && u < width ==> lists(out@, #[trigger] from@[q]@.push(u)),
            forall|j: int| 0 <= j < out@.len() ==> made((#[trigger] out@[j])@, from@, width, at as int, 0),
            distinct(out@),
        decreases from@.len() - at,
    ))]
    while at < from.len() {
        let mut value = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < from@.len(),
                value <= width,
                distinct(from@),
                forall|q: int, u: usize| 0 <= q < from@.len() && u < width && (q < at || q == at && u < value)
                    ==> lists(out@, #[trigger] from@[q]@.push(u)),
                forall|j: int| 0 <= j < out@.len() ==> made((#[trigger] out@[j])@, from@, width, at as int, value as int),
                distinct(out@),
            decreases width - value,
        ))]
        while value < width {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost earlier = out@; }
            let mut choice: Vec<usize> = Vec::with_capacity(from[at].len().saturating_add(1));
            choice.extend_from_slice(&from[at]);
            choice.push(value);
            #[cfg(verus_keep_ghost)]
            proof! { assert(choice@ =~= from@[at as int]@.push(value)); }
            out.push(choice);
            #[cfg(verus_keep_ghost)]
            proof! {
                let new = from@[at as int]@.push(value);
                assert(out@[earlier.len() as int]@ == new);
                assert forall|q: int, u: usize| 0 <= q < from@.len() && u < width && (q < at || q == at && u < value + 1)
                    implies lists(out@, #[trigger] from@[q]@.push(u)) by {
                    if q < at || u < value {
                        assert(lists(earlier, from@[q]@.push(u)));
                        let j = choose|j: int| 0 <= j < earlier.len() && (#[trigger] earlier[j])@ == from@[q]@.push(u);
                        assert(out@[j] == earlier[j]);
                    }
                }
                assert forall|j: int| 0 <= j < out@.len() implies
                    made((#[trigger] out@[j])@, from@, width, at as int, value + 1) by {
                    if j < earlier.len() {
                        assert(out@[j] == earlier[j]);
                        made_stays(earlier[j]@, from@, width, at as int, value as int, at as int, value + 1);
                    }
                }
                assert forall|i: int, j: int| 0 <= i < j < out@.len() implies (#[trigger] out@[i])@ != (#[trigger] out@[j])@ by {
                    assert(out@[i] == earlier[i]);
                    if j < earlier.len() {
                        assert(out@[j] == earlier[j]);
                    } else {
                        a_later_choice_is_new(from@, width, at as int, value, earlier[i]@);
                    }
                }
            }
            value += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|j: int| 0 <= j < out@.len() implies made((#[trigger] out@[j])@, from@, width, at + 1, 0) by {
                made_stays(out@[j]@, from@, width, at as int, value as int, at + 1, 0);
            }
        }
        at += 1;
    }
    out
}

/// Every way to take one of `counts[c]` values for each column `c`, each way once. No column has one way, and a column without
/// a value leaves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|choice: Seq<usize>| picks(choice, counts@) ==> #[trigger] lists(out@, choice),
        forall|j: int| 0 <= j < out@.len() ==> picks((#[trigger] out@[j])@, counts@),
        distinct(out@),
))]
#[allow(clippy::vec_init_then_push, reason = "Verus reads no `vec!`.")]
pub(super) fn choices(counts: &[usize]) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = Vec::new();
    out.push(Vec::new());
    let mut column = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|choice: Seq<usize>| picks(choice, counts@.take(0)) implies #[trigger] lists(out@, choice) by {
            assert(out@[0]@ =~= choice);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            column <= counts@.len(),
            forall|choice: Seq<usize>| picks(choice, counts@.take(column as int)) ==> #[trigger] lists(out@, choice),
            forall|j: int| 0 <= j < out@.len() ==> picks((#[trigger] out@[j])@, counts@.take(column as int)),
            distinct(out@),
        decreases counts@.len() - column,
    ))]
    while column < counts.len() {
        let next = extended(&out, counts[column]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let width = counts@[column as int];
            let held = counts@.take(column as int);
            let more = counts@.take(column + 1);
            assert(more =~= held.push(width));
            assert forall|choice: Seq<usize>| picks(choice, more) implies #[trigger] lists(next@, choice) by {
                let first = choice.drop_last();
                assert forall|c: int| 0 <= c < held.len() implies #[trigger] first[c] < held[c] by {
                    assert(choice[c] < more[c]);
                }
                assert(lists(out@, first));
                let q = choose|q: int| 0 <= q < out@.len() && (#[trigger] out@[q])@ == first;
                assert(choice[column as int] < more[column as int]);
                assert(choice =~= out@[q]@.push(choice.last()));
            }
            assert forall|j: int| 0 <= j < next@.len() implies picks((#[trigger] next@[j])@, more) by {
                let choice = next@[j]@;
                let (q, u) = choose|q: int, u: usize| 0 <= q < out@.len() && u < width
                    && (q < out@.len() || q == out@.len() && u < 0) && choice == #[trigger] out@[q]@.push(u);
                assert(picks(out@[q]@, held));
                assert forall|c: int| 0 <= c < more.len() implies #[trigger] choice[c] < more[c] by {
                    if c < held.len() { assert(out@[q]@[c] < held[c]); }
                }
            }
        }
        out = next;
        column += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(counts@.take(column as int) =~= counts@); }
    out
}

#[cfg(test)]
mod tests {
    use super::choices;

    #[test]
    fn each_way_comes_once_and_in_the_order_of_its_columns() {
        assert_eq!(choices(&[]), [Vec::<usize>::new()]);
        assert_eq!(choices(&[2, 0]), Vec::<Vec<usize>>::new());
        assert_eq!(choices(&[2, 3]), [[0, 0], [0, 1], [0, 2], [1, 0], [1, 1], [1, 2]]);
    }
}
