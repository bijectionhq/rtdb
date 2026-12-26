//! When the facts of a refusal are read: only where each part of one is told. And how a key that travels as text is read.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The value of an ASCII `0..9` or `a..f`. No other spelling has one.
pub(super) open spec fn digit(byte: u8) -> Option<u8> {
    if 48 <= byte <= 57 { Some((byte - 48) as u8) } else if 97 <= byte <= 102 { Some((byte - 87) as u8) } else { None }
}

/// The byte that two digits spell, the high one first.
pub(super) open spec fn pair(high: u8, low: u8) -> Option<u8> {
    match (digit(high), digit(low)) {
        (Some(high), Some(low)) => Some((high * 16 + low) as u8),
        _ => None,
    }
}

/// What the digits of byte `i` spell.
pub(super) open spec fn pair_at(text: Seq<u8>, i: int) -> Option<u8> { pair(text[2 * i], text[2 * i + 1]) }

/// `text` spells `bytes`, two digits for each.
pub(super) open spec fn spells(text: Seq<u8>, bytes: Seq<u8>) -> bool {
    &&& text.len() == 2 * bytes.len()
    &&& forall|i: int| 0 <= i < bytes.len() ==> pair_at(text, i) == Some(#[trigger] bytes[i])
}

}

/// The position that is told of a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> fence is None,
        fence matches Some(cut) ==> out == Some(cut.0),
))]
pub(super) fn fence_position(fence: Option<(u64, Option<i64>)>) -> Option<u64> {
    match fence { Some((position, _)) => Some(position), None => None }
}

/// The time that is told of a fence. A fence without one says so, which is another answer than no fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> fence is None,
        fence matches Some(cut) ==> out == Some(cut.1),
))]
pub(super) fn fence_time(fence: Option<(u64, Option<i64>)>) -> Option<Option<i64>> {
    match fence { Some((_, time)) => Some(time), None => None }
}

/// The fence that is read. Its position makes it one, also where it has no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> position is None,
        out matches Some(cut) ==> Some(cut.0) == position && cut.1 == time,
))]
pub(super) fn fence_of(position: Option<u64>, time: Option<i64>) -> Option<(u64, Option<i64>)> {
    match position { Some(position) => Some((position, time)), None => None }
}

/// Two parts of one fact, where both are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> first is None || second is None,
        out matches Some(told) ==> Some(told.0) == first && Some(told.1) == second,
))]
pub(super) fn both<A, B>(first: Option<A>, second: Option<B>) -> Option<(A, B)> {
    match (first, second) {
        (Some(first), Some(second)) => Some((first, second)),
        _ => None,
    }
}

/// Three parts of one fact, where all are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> first is None || second is None || third is None,
        out matches Some(told) ==> Some(told.0) == first && Some(told.1) == second && Some(told.2) == third,
))]
pub(super) fn all_of_three<A, B, C>(first: Option<A>, second: Option<B>, third: Option<C>) -> Option<(A, B, C)> {
    match (first, second, third) {
        (Some(first), Some(second), Some(third)) => Some((first, second, third)),
        _ => None,
    }
}

/// Four parts of one fact, where all are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> first is None || second is None || third is None || fourth is None,
        out matches Some(told) ==> Some(told.0) == first && Some(told.1) == second && Some(told.2) == third
            && Some(told.3) == fourth,
))]
pub(super) fn all_of_four<A, B, C, D>(
    first: Option<A>, second: Option<B>, third: Option<C>, fourth: Option<D>,
) -> Option<(A, B, C, D)> {
    match (first, second, third, fourth) {
        (Some(first), Some(second), Some(third), Some(fourth)) => Some((first, second, third, fourth)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == digit(byte),
        out matches Some(value) ==> value < 16,
))]
pub(super) fn digit_value(byte: u8) -> Option<u8> {
    if 48 <= byte && byte <= 57 {
        Some(byte - 48)
    } else if 97 <= byte && byte <= 102 {
        Some(byte - 87)
    } else {
        None
    }
}

/// The byte that two digits spell, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pair(high, low)))]
pub(super) fn pair_value(high: u8, low: u8) -> Option<u8> {
    match (digit_value(high), digit_value(low)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// The bytes that `text` spells. A capital digit, another sign or a digit without its partner is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> spells(text@, bytes@),
        out is None ==> text@.len() % 2 != 0
            || (exists|i: int| 0 <= i < text@.len() / 2 && (#[trigger] pair_at(text@, i)) is None),
))]
pub(super) fn key_bytes(text: &[u8]) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let count = text.len() / 2;
    let mut bytes: Vec<u8> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= count, text@.len() == 2 * count, bytes@.len() == next,
            forall|i: int| 0 <= i < next ==> pair_at(text@, i) == Some(#[trigger] bytes@[i]),
        decreases count - next,
    ))]
    while next < count {
        match pair_value(text[2 * next], text[2 * next + 1]) {
            Some(byte) => bytes.push(byte),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(pair_at(text@, next as int) is None); }
                return None;
            }
        }
        next += 1;
    }
    Some(bytes)
}
