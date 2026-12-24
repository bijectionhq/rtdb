//! What a capability admits, however many links its chain has.

use vstd::prelude::*;

use crate::{
    key_range::{KeyRange, a_spanned_key_is_held}, lex,
    narrowing::{Extent, Passed, access_kept, covered, narrowed, one_holds, one_spans}, rights::Right,
};

verus! {

proof fn spans_chain(outer: KeyRange, middle: KeyRange, inner: KeyRange)
    requires outer.spans(middle), middle.spans(inner),
    ensures outer.spans(inner),
{
    lex::chained(outer.low(), middle.low(), inner.low());
    if let (Some(last), Some(mid), Some(first)) = (outer.high(), middle.high(), inner.high()) {
        lex::chained(first, mid, last);
    }
}

pub(crate) proof fn covering_chains(outer: Extent<'_>, middle: Extent<'_>, inner: Extent<'_>)
    requires covered(outer, middle), covered(middle, inner),
    ensures covered(outer, inner),
{
    match (outer, middle, inner) {
        (Extent::Ranges(wide), Extent::Ranges(mid), Extent::Ranges(narrow)) => {
            assert forall|n: int| 0 <= n < narrow@.len() implies one_spans(wide@, #[trigger] narrow@[n]) by {
                let j = choose|j: int| 0 <= j < mid@.len() && (#[trigger] mid@[j]).spans(narrow@[n]);
                assert(one_spans(wide@, mid@[j]));
                let i = choose|i: int| 0 <= i < wide@.len() && (#[trigger] wide@[i]).spans(mid@[j]);
                spans_chain(wide@[i], mid@[j], narrow@[n]);
            }
        }
        (Extent::Ranges(wide), Extent::Ranges(mid), Extent::Database { birth_key, .. }) => {
            let j = choose|j: int| 0 <= j < mid@.len() && (#[trigger] mid@[j]).holds(birth_key@);
            assert(one_spans(wide@, mid@[j]));
            let i = choose|i: int| 0 <= i < wide@.len() && (#[trigger] wide@[i]).spans(mid@[j]);
            a_spanned_key_is_held(wide@[i], mid@[j], birth_key@);
            assert(one_holds(wide@, birth_key@));
        }
        _ => {}
    }
}

/// CAPABILITY-1: an extent that another covers reaches no database and no birth key that the other does not.
pub(crate) proof fn a_covered_extent_reaches_no_more(outer: Extent<'_>, inner: Extent<'_>, id: Seq<u8>, key: Seq<u8>)
    requires covered(outer, inner),
    ensures
        inner.reaches_database(id, key) ==> outer.reaches_database(id, key),
        inner.reaches_key(key) ==> outer.reaches_key(key),
{
    if let (Extent::Ranges(wide), Extent::Ranges(narrow)) = (outer, inner) {
        if one_holds(narrow@, key) {
            let n = choose|n: int| 0 <= n < narrow@.len() && (#[trigger] narrow@[n]).holds(key);
            assert(one_spans(wide@, narrow@[n]));
            let i = choose|i: int| 0 <= i < wide@.len() && (#[trigger] wide@[i]).spans(narrow@[n]);
            a_spanned_key_is_held(wide@[i], narrow@[n], key);
        }
    }
}

/// CAPABILITY-2: what the leaf of a chain admits, its root and each link between them admit.
proof fn no_leaf_admits_what_a_link_above_does_not<'a>(chain: Seq<Extent<'a>>, at: int, target: Extent<'a>)
    requires
        forall|i: int| 0 <= i < chain.len() - 1 ==> covered(#[trigger] chain[i], chain[i + 1]),
        0 <= at < chain.len(),
        covered(chain.last(), target),
    ensures covered(chain[at], target),
    decreases chain.len() - at,
{
    if at < chain.len() - 1 {
        no_leaf_admits_what_a_link_above_does_not(chain, at + 1, target);
        covering_chains(chain[at], chain[at + 1], target);
    }
}

/// CAPABILITY-3: the leaf of a chain holds no right and no access bit that a link above it lacks, and ends no later.
/// The root, first in `chain`, has no access.
proof fn no_leaf_holds_what_a_link_above_does_not(assigned: bool, chain: Seq<Passed>, at: int, right: Right)
    requires
        forall|i: int| 0 <= i < chain.len() - 1 ==> narrowed(assigned, #[trigger] chain[i], chain[i + 1]),
        0 <= at < chain.len(),
        chain[0].access is None,
    ensures
        chain.last().rights.holds(right) ==> chain[at].rights.holds(right),
        chain.last().expires_at <= chain[at].expires_at,
        chain[at].access matches Some(above) ==> {
            &&& chain.last().access is Some
            &&& above & chain.last().access->0 == chain.last().access->0
        },
    decreases chain.len() - at,
{
    if at < chain.len() - 1 {
        no_leaf_holds_what_a_link_above_does_not(assigned, chain, at + 1, right);
        assert(narrowed(assigned, chain[at], chain[at + 1]));
        if let Some(above) = chain[at].access {
            assert(at > 0);
            assert(narrowed(assigned, chain[at - 1], chain[at - 1 + 1]));
            assert(access_kept(assigned, chain[at].access, chain[at + 1].access));
            let link = chain[at + 1].access->0;
            let leaf = chain.last().access->0;
            assert(above & leaf == leaf) by (bit_vector)
                requires above & link == link, link & leaf == leaf;
        }
    } else if let Some(above) = chain[at].access {
        assert(above & above == above) by (bit_vector);
    }
}

}
