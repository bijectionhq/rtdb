//! What a query knows of its operands and phrases: which operands are plain words, how often a phrase needs one, and
//! whether the tokens that were read last are a phrase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many places of a phrase hold this operand.
#[verifier::opaque]
pub open spec fn count_of(phrase: Seq<usize>, index: usize) -> nat
    decreases phrase.len(),
{
    if phrase.len() == 0 {
        0
    } else {
        count_of(phrase.drop_last(), index) + (if phrase.last() == index { 1nat } else { 0nat })
    }
}

/// The last tokens are the words of the phrase, in its order.
pub open spec fn ends(tokens: Seq<Option<usize>>, phrase: Seq<usize>) -> bool {
    &&& phrase.len() <= tokens.len()
    &&& forall|i: int| 0 <= i < phrase.len() ==> tokens[tokens.len() - phrase.len() + i] == Some(#[trigger] phrase[i])
}

/// No pattern in the parsed query names this term slot.
pub open spec fn plain_slot<P>(patterns: Seq<(usize, P)>, index: usize) -> bool {
    forall|i: int| 0 <= i < patterns.len() ==> (#[trigger] patterns[i]).0 != index
}

}

/// The same test selects the literal stream and the slots for exact lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plain_slot(patterns@, index)))]
pub(super) fn is_literal<P>(patterns: &[(usize, P)], index: usize) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= patterns@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] patterns@[i]).0 != index,
        decreases patterns@.len() - at,
    ))]
    while at < patterns.len() {
        if patterns[at].0 == index {
            #[cfg(verus_keep_ghost)]
            proof! { assert(patterns@[at as int].0 == index); }
            return false;
        }
        at += 1;
    }
    true
}

/// The operands that are words and no patterns, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] < terms && plain_slot(patterns@, out@[i]),
        forall|index: usize| index < terms && #[trigger] plain_slot(patterns@, index) ==> out@.contains(index),
        forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] < #[trigger] out@[j],
))]
pub(super) fn plain_operands<P>(terms: usize, patterns: &[(usize, P)]) -> Vec<usize> {
    let mut plain: Vec<usize> = Vec::new();
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= terms,
            forall|i: int| 0 <= i < plain@.len() ==> #[trigger] plain@[i] < index && plain_slot(patterns@, plain@[i]),
            forall|seen: usize| seen < index && #[trigger] plain_slot(patterns@, seen) ==> plain@.contains(seen),
            forall|i: int, j: int| 0 <= i < j < plain@.len() ==> #[trigger] plain@[i] < #[trigger] plain@[j],
        decreases terms - index,
    ))]
    while index < terms {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = plain@; }
        if is_literal(patterns, index) {
            plain.push(index);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(plain@[before.len() as int] == index);
                assert forall|i: int, j: int| 0 <= i < j < plain@.len() implies
                    #[trigger] plain@[i] < #[trigger] plain@[j] by {
                    assert(plain@[i] == before[i]);
                    if j < before.len() { assert(plain@[j] == before[j]); }
                }
                assert forall|seen: usize| #[trigger] before.contains(seen) implies plain@.contains(seen) by {
                    let i = choose|i: int| 0 <= i < before.len() && before[i] == seen;
                    assert(plain@[i] == seen);
                }
            }
        }
        index += 1;
    }
    plain
}

/// How often a phrase needs an operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == count_of(phrase@, index), out <= phrase@.len()))]
fn occurrences(phrase: &[usize], index: usize) -> usize {
    let mut found: usize = 0;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(count_of(phrase@.take(0), index) == 0) by { reveal(count_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= phrase@.len(),
            found <= at,
            found == count_of(phrase@.take(at as int), index),
        decreases phrase@.len() - at,
    ))]
    while at < phrase.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(phrase@.take(at + 1).drop_last() =~= phrase@.take(at as int));
            assert(phrase@.take(at + 1).last() == phrase@[at as int]);
            assert(count_of(phrase@.take(at + 1), index) == found + (if phrase@[at as int] == index { 1nat } else { 0nat }))
                by { reveal(count_of); }
        }
        if phrase[at] == index {
            found += 1;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(phrase@.take(at as int) =~= phrase@); }
    found
}

/// How often the phrase that needs an operand most needs it. No phrase needs it more often.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|i: int| 0 <= i < phrases@.len() ==> count_of((#[trigger] phrases@[i])@, index) <= out,
        out == 0 || exists|i: int| 0 <= i < phrases@.len() && count_of((#[trigger] phrases@[i])@, index) == out,
))]
pub(super) fn most_occurrences(phrases: &[Vec<usize>], index: usize) -> usize {
    let mut most = 0;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= phrases@.len(),
            forall|i: int| 0 <= i < at ==> count_of((#[trigger] phrases@[i])@, index) <= most,
            most == 0 || exists|i: int| 0 <= i < at && count_of((#[trigger] phrases@[i])@, index) == most,
        decreases phrases@.len() - at,
    ))]
    while at < phrases.len() {
        let found = occurrences(phrases[at].as_slice(), index);
        if found > most {
            most = found;
            #[cfg(verus_keep_ghost)]
            proof! { assert(count_of(phrases@[at as int]@, index) == most); }
        }
        at += 1;
    }
    most
}

/// The places that a document must have for an operand: one, or as many as its phrase needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        1 <= most <= u32::MAX ==> out == most,
        most > u32::MAX ==> out == u32::MAX,
        most == 0 ==> out == 1,
))]
pub(super) fn needed_places(most: usize) -> u32 {
    if most == 0 {
        1
    } else if most > u32::MAX as usize {
        u32::MAX
    } else {
        most as u32
    }
}

/// The length of the longest phrase, or zero without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|i: int| 0 <= i < phrases@.len() ==> (#[trigger] phrases@[i])@.len() <= out,
        out == 0 || exists|i: int| 0 <= i < phrases@.len() && (#[trigger] phrases@[i])@.len() == out,
))]
pub(super) fn longest(phrases: &[Vec<usize>]) -> usize {
    let mut most = 0;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= phrases@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] phrases@[i])@.len() <= most,
            most == 0 || exists|i: int| 0 <= i < at && (#[trigger] phrases@[i])@.len() == most,
        decreases phrases@.len() - at,
    ))]
    while at < phrases.len() {
        let length = phrases[at].len();
        if length > most {
            most = length;
            #[cfg(verus_keep_ghost)]
            proof! { assert(phrases@[at as int]@.len() == most); }
        }
        at += 1;
    }
    most
}

/// Whether the tokens of a window, which lie in two parts, end with a phrase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ends(front@ + back@, phrase@)))]
pub(super) fn ends_with(front: &[Option<usize>], back: &[Option<usize>], phrase: &[usize]) -> bool {
    if phrase.len() > back.len() && phrase.len() - back.len() > front.len() {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= phrase@.len(),
            phrase@.len() <= front@.len() + back@.len(),
            forall|i: int| 0 <= i < at ==>
                (front@ + back@)[front@.len() + back@.len() - phrase@.len() + i] == Some(#[trigger] phrase@[i]),
        decreases phrase@.len() - at,
    ))]
    while at < phrase.len() {
        let left = phrase.len() - at;
        let token = if left <= back.len() { back[back.len() - left] } else { front[front.len() - (left - back.len())] };
        #[cfg(verus_keep_ghost)]
        proof! { assert(token == (front@ + back@)[front@.len() + back@.len() - phrase@.len() + at]); }
        let same = match token {
            Some(term) => term == phrase[at],
            None => false,
        };
        if !same {
            #[cfg(verus_keep_ghost)]
            proof! { assert(token != Some(phrase@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether every phrase was found, so that no further token can matter to one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < found@.len() ==> #[trigger] found@[i],
))]
pub(super) fn all_found(found: &[bool]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= found@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] found@[i],
        decreases found@.len() - at,
    ))]
    while at < found.len() {
        if !found[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the oldest token leaves the window before the next one enters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held < longest))]
pub(super) fn is_full(held: usize, longest: usize) -> bool {
    held >= longest
}

/// The count of a term after one more token. It stays at the last number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if frequency == u32::MAX { frequency as int } else { frequency + 1 }),
))]
pub(super) fn counted(frequency: u32) -> u32 {
    if frequency < u32::MAX { frequency + 1 } else { frequency }
}

/// What the patterns that a token matches say of its score, with one more of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(found == Some(true) || scores)))]
pub(super) fn joined(found: Option<bool>, scores: bool) -> Option<bool> {
    match found {
        Some(before) => Some(before || scores),
        None => Some(scores),
    }
}

/// Whether the postings of all terms together answer the query: it has no pattern, and its expression, if any, needs each term.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!patterns && needs_all != Some(false)),
))]
pub(super) fn intersects(patterns: bool, needs_all: Option<bool>) -> bool {
    match needs_all {
        Some(needs_all) => needs_all && !patterns,
        None => !patterns,
    }
}
