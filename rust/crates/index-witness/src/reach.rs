//! The entries by which a text read learns of a row that can join its answer.
//!
//! A row can bring a term that no row held before, so the terms that a read found do not say which rows can join. The Verus
//! area is `text_reach`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn among<R>(ranges: Seq<&R>, range: R) -> bool {
    exists|i: int| 0 <= i < ranges.len() && *(#[trigger] ranges[i]) == range
}

}

/// `out` with each range of `from` after it.
#[cfg_attr(verus_keep_ghost, verus_spec(all =>
    ensures
        forall|range: R| #[trigger] among(out@, range) ==> among(all@, range),
        forall|i: int| 0 <= i < from@.len() ==> among(all@, #[trigger] from@[i]),
))]
fn append<'a, R>(out: Vec<&'a R>, from: &'a [R]) -> Vec<&'a R> {
    let mut all = out;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = all@; }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= from@.len(),
            before == out@,
            all@.len() == before.len() + next,
            forall|i: int| 0 <= i < before.len() ==> #[trigger] all@[i] == before[i],
            forall|i: int| 0 <= i < next ==> *(#[trigger] all@[before.len() + i]) == from@[i],
        decreases from@.len() - next,
    ))]
    while next < from.len() {
        all.push(&from[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|range: R| #[trigger] among(before, range) implies among(all@, range) by {
            let i = choose|i: int| 0 <= i < before.len() && *(#[trigger] before[i]) == range;
            assert(*all@[i] == range);
        }
        assert forall|i: int| 0 <= i < from@.len() implies among(all@, #[trigger] from@[i]) by {
            assert(*all@[before.len() + i] == from@[i]);
        }
    }
    all
}

/// The ranges in which each row that can join the answer has an entry. `dictionary` holds every term that a pattern of the
/// query can match, found or not. `every_document` says that the query takes a document that holds none of its operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|i: int| 0 <= i < dictionary@.len() ==> among(out@, #[trigger] dictionary@[i]),
        every_document ==> forall|i: int| 0 <= i < documents@.len() ==> among(out@, #[trigger] documents@[i]),
        forall|term: int, i: int| 0 <= term < terms@.len() && 0 <= i < terms@[term]@.len()
            ==> among(out@, #[trigger] terms@[term]@[i]),
))]
pub(crate) fn candidates<'a, R>(
    dictionary: &'a [R], documents: &'a [R], every_document: bool, terms: &'a [Vec<R>],
) -> Vec<&'a R> {
    let mut out = append(Vec::new(), dictionary);
    if every_document { out = append(out, documents); }
    let mut term = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            term <= terms@.len(),
            forall|i: int| 0 <= i < dictionary@.len() ==> among(out@, #[trigger] dictionary@[i]),
            every_document ==> forall|i: int| 0 <= i < documents@.len() ==> among(out@, #[trigger] documents@[i]),
            forall|t: int, i: int| 0 <= t < term && 0 <= i < terms@[t]@.len() ==> among(out@, #[trigger] terms@[t]@[i]),
        decreases terms@.len() - term,
    ))]
    while term < terms.len() {
        out = append(out, terms[term].as_slice());
        term += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documents_are_candidates_only_where_a_document_without_operands_matches() {
        assert_eq!(candidates(&[1], &[2], false, &[vec![3], vec![], vec![4, 5]]), [&1, &3, &4, &5]);
        assert_eq!(candidates(&[1], &[2], true, &[]), [&1, &2]);
        assert!(candidates::<u8>(&[], &[2], false, &[]).is_empty());
    }
}
