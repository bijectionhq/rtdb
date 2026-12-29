//! Worst-case storage for a finite family of distinguishable states.
//! Inputs are arbitrary byte strings, including variable-length words.

use vstd::prelude::*;
use vstd::set_lib::{lemma_int_range, lemma_len_subset, lemma_map_size, set_int_range};

verus! {

// Rank every byte string, including the empty string. No prefix
// condition is needed in this argument.
#[verifier::opaque]
spec fn rank(raw: Seq<u8>) -> int
    decreases raw.len(),
{
    if raw.len() == 0 { 0 } else { 1 + raw[0] + 256 * rank(raw.drop_first()) }
}

#[verifier::opaque]
pub(super) open spec fn shorter(n: nat) -> int
    decreases n,
{
    if n == 0 { 0 } else { 1 + 256 * shorter((n - 1) as nat) }
}

proof fn rank_bound(raw: Seq<u8>, n: nat)
    requires raw.len() < n,
    ensures 0 <= rank(raw) < shorter(n),
    decreases n,
{
    reveal(rank);
    reveal(shorter);
    if raw.len() > 0 {
        rank_bound(raw.drop_first(), (n - 1) as nat);
    } else if n > 1 {
        rank_bound(raw, (n - 1) as nat);
    } else {
        assert(shorter(0) == 0);
    }
}

proof fn faithful(a: Seq<u8>, b: Seq<u8>, n: nat)
    requires a.len() < n, b.len() < n, rank(a) == rank(b),
    ensures a == b,
    decreases n,
{
    reveal(rank);
    if a.len() > 0 { rank_bound(a.drop_first(), (n - 1) as nat); }
    if b.len() > 0 { rank_bound(b.drop_first(), (n - 1) as nat); }
    if a.len() > 0 {
        assert(b.len() > 0 && a[0] == b[0]);
        faithful(a.drop_first(), b.drop_first(), (n - 1) as nat);
        assert(a =~= seq![a[0]] + a.drop_first());
        assert(b =~= seq![b[0]] + b.drop_first());
    } else {
        assert(a =~= b);
    }
}

/// No decoder can identify more than the population of shorter strings
/// if the encoder stays strictly below the threshold on the full family.
pub(super) proof fn lower_bound(population: int, n: nat, encode: spec_fn(int) -> Seq<u8>)
    requires
        0 < shorter(n) < population,
        forall|i: int, j: int| 0 <= i < population && 0 <= j < population
            && #[trigger] encode(i) == #[trigger] encode(j) ==> i == j,
    ensures exists|i: int| 0 <= i < population && #[trigger] encode(i).len() >= n,
{
    if forall|i: int| 0 <= i < population ==> #[trigger] encode(i).len() < n {
        let full = set_int_range(0, population);
        let short = set_int_range(0, shorter(n));
        let f = |i: int| rank(encode(i));
        lemma_int_range(0, population);
        lemma_int_range(0, shorter(n));
        assert forall|i: int, j: int| full.to_iset().contains(i) && full.to_iset().contains(j)
            && #[trigger] f(i) == #[trigger] f(j) implies i == j by {
            assert(full.contains(i) && full.contains(j));
            faithful(encode(i), encode(j), n);
        }
        assert(full.injective_on(f));
        lemma_map_size(full, full.map(f), f);
        assert forall|k: int| #[trigger] full.map(f).contains(k) implies short.contains(k) by {
            full.lemma_map_contains(f, k);
            let i = choose|i: int| full.contains(i) && k == f(i);
            rank_bound(encode(i), n);
        }
        assert(full.map(f).subset_of(short));
        lemma_len_subset(full.map(f), short);
        assert(false);
    }
}

} // verus!
