use crate::production::{Posting, posting_of, terms_met};
use vstd::prelude::*;

verus! {

/// Whether one of the first `n` postings of a version is of the term at `term`.
spec fn shown(offsets: Seq<usize>, n: int, term: int) -> bool {
    exists|i: int| 0 <= i < n && #[trigger] offsets[i] == term
}

/// A read visits the postings term after term.
spec fn in_term_order(offsets: Seq<usize>) -> bool {
    forall|i: int, j: int| 0 <= i < j < offsets.len() ==> #[trigger] offsets[i] <= #[trigger] offsets[j]
}

/// LAW: a version meets all `width` terms exactly where each one has a posting of it, whatever the number of its slices.
fn no_version_with_every_term_is_passed_over(offsets: &[usize], width: usize) -> (met: Option<usize>)
    requires
        0 < width < usize::MAX,
        in_term_order(offsets@),
        forall|i: int| 0 <= i < offsets@.len() ==> #[trigger] offsets@[i] < width,
    ensures
        met == Some(width) <==> forall|term: int| 0 <= term < width ==> #[trigger] shown(offsets@, offsets@.len() as int, term),
{
    let mut met: Option<usize> = None;
    let mut next = 0usize;
    let ghost mut count: int = 0;
    while next < offsets.len()
        invariant
            next <= offsets@.len(),
            0 <= count <= width < usize::MAX,
            in_term_order(offsets@),
            forall|i: int| 0 <= i < offsets@.len() ==> #[trigger] offsets@[i] < width,
            met == (if count == 0 { None::<usize> } else { Some(count as usize) }),
            forall|term: int| 0 <= term < count ==> #[trigger] shown(offsets@, next as int, term),
            !shown(offsets@, next as int, count),
        decreases offsets@.len() - next,
    {
        let offset = offsets[next];
        let ghost before = count;
        met = terms_met(met, offset);
        proof {
            if offset == count { count = count + 1; }
            assert forall|term: int| 0 <= term < count implies #[trigger] shown(offsets@, next + 1, term) by {
                if term < before {
                    assert(shown(offsets@, next as int, term));
                    let i = choose|i: int| 0 <= i < next && #[trigger] offsets@[i] == term;
                    assert(offsets@[i] == term);
                } else {
                    assert(offsets@[next as int] == term);
                }
            }
            if shown(offsets@, next + 1, count) {
                let i = choose|i: int| 0 <= i < next + 1 && #[trigger] offsets@[i] == count;
                if i < next {
                    if count == before { assert(shown(offsets@, next as int, count)); }
                    else { assert(offsets@[i] <= offsets@[next as int]); }
                }
                assert(false);
            }
        }
        next += 1;
    }
    proof {
        if count < width { assert(!shown(offsets@, offsets@.len() as int, count)); }
    }
    met
}

/// LAW: each term of a version adds to its score once, in the order of the terms, and none that has a posting is left out.
fn each_term_adds_once(offsets: &[usize], frequencies: &[u32], length: u32) -> (added: Vec<usize>)
    requires
        0 < offsets@.len() == frequencies@.len(),
        in_term_order(offsets@),
        forall|i: int, j: int| 0 <= i < j < offsets@.len() && offsets@[i] == offsets@[j]
            ==> #[trigger] frequencies@[i] == #[trigger] frequencies@[j],
    ensures
        forall|i: int, j: int| 0 <= i < j < added@.len() ==> #[trigger] added@[i] < #[trigger] added@[j],
        forall|i: int| 0 <= i < offsets@.len() ==> added@.contains(#[trigger] offsets@[i]),
{
    let mut added: Vec<usize> = Vec::new();
    added.push(offsets[0]);
    let mut next = 1usize;
    assert(added@[0] == offsets@[0]);
    while next < offsets.len()
        invariant
            1 <= next <= offsets@.len() == frequencies@.len(),
            in_term_order(offsets@),
            forall|i: int, j: int| 0 <= i < j < offsets@.len() && offsets@[i] == offsets@[j]
                ==> #[trigger] frequencies@[i] == #[trigger] frequencies@[j],
            0 < added@.len(),
            added@[added@.len() - 1] == offsets@[next - 1],
            forall|i: int, j: int| 0 <= i < j < added@.len() ==> #[trigger] added@[i] < #[trigger] added@[j],
            forall|i: int| 0 <= i < next ==> added@.contains(#[trigger] offsets@[i]),
        decreases offsets@.len() - next,
    {
        let ghost before = added@;
        let offset = offsets[next];
        let posting = posting_of(offsets[next - 1], frequencies[next - 1], length, offset, frequencies[next], length);
        assert(offsets@[next - 1] <= offsets@[next as int]);
        assert(offsets@[next - 1] == offsets@[next as int] ==> frequencies@[next - 1] == frequencies@[next as int]);
        assert(!(posting is Inconsistent));
        if let Posting::New = posting {
            added.push(offset);
            proof {
                assert forall|i: int, j: int| 0 <= i < j < added@.len() implies #[trigger] added@[i] < #[trigger] added@[j] by {
                    assert(added@[i] == before[i]);
                    if j < before.len() { assert(added@[j] == before[j]); }
                    else if i < before.len() - 1 { assert(before[i] < before[before.len() - 1]); }
                }
            }
        }
        proof {
            assert forall|i: int| 0 <= i < next + 1 implies added@.contains(#[trigger] offsets@[i]) by {
                if i < next {
                    assert(before.contains(offsets@[i]));
                    let k = choose|k: int| 0 <= k < before.len() && before[k] == offsets@[i];
                    assert(added@[k] == before[k]);
                } else {
                    assert(added@[added@.len() - 1] == offset);
                }
            }
        }
        next += 1;
    }
    added
}

}
