//! What the metadata commands list: how a LIKE pattern moves over a name, which rows the filters leave, and the numbers of
//! the `SqlInfo` union.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a LIKE pattern asks for next.
#[derive(Clone, Copy)]
pub(super) enum LikeToken {
    /// `%`: any run of characters.
    Star,
    /// `_`: any one character.
    One,
    /// This character, written plainly or behind `\`.
    Literal(char),
    /// Nothing: the pattern is over.
    End,
}

/// How a match goes on at one character of the value.
#[derive(Clone, Copy)]
pub(super) enum LikeMove {
    /// Remember this place, where a star takes no character yet.
    Star,
    /// Go on behind the character and behind the token.
    Both,
    /// Go back to the last star, which takes one character more.
    Again,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The token takes this character of the value, and only it.
pub(super) open spec fn takes(token: LikeToken, character: char) -> bool {
    match token {
        LikeToken::One => true,
        LikeToken::Literal(asked) => asked == character,
        _ => false,
    }
}

/// A filter that the command left out lets every name through.
pub open spec fn passes(matched: Option<bool>) -> bool { matched != Some(false) }

/// The place of a value in the union: the strings are its first child and the bitmasks its fourth.
pub open spec fn slot(text: bool) -> i8 { if text { 0i8 } else { 3i8 } }

}

/// Whether a character makes the next one of the pattern a literal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == Some('\\')))]
pub(super) fn escapes(first: Option<char>) -> bool {
    match first {
        Some(first) => first == '\\',
        None => false,
    }
}

/// The token that a pattern begins with. `second` is the character that an escape takes. An escape at the end stands for
/// itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first is None ==> out is End,
        first == Some('%') ==> out is Star,
        first == Some('_') ==> out is One,
        first == Some('\\') && second is Some ==> out == LikeToken::Literal(second->0),
        first == Some('\\') && second is None ==> out == LikeToken::Literal('\\'),
        first is Some && first->0 != '%' && first->0 != '_' && first->0 != '\\' ==> out == LikeToken::Literal(first->0),
))]
pub(super) fn like_token(first: Option<char>, second: Option<char>) -> LikeToken {
    let Some(first) = first else { return LikeToken::End };
    if first == '%' {
        LikeToken::Star
    } else if first == '_' {
        LikeToken::One
    } else if first == '\\' {
        match second {
            Some(second) => LikeToken::Literal(second),
            None => LikeToken::Literal('\\'),
        }
    } else {
        LikeToken::Literal(first)
    }
}

/// How the match goes on at `character`, where `star` says that a star stands before this place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Star <==> token is Star,
        out is Both <==> takes(token, character),
        out is Again <==> (!(token is Star) && !takes(token, character) && star),
        out is Refused <==> (!(token is Star) && !takes(token, character) && !star),
))]
pub(super) fn like_move(token: LikeToken, character: char, star: bool) -> LikeMove {
    let taken = match token {
        LikeToken::Star => return LikeMove::Star,
        LikeToken::One => true,
        LikeToken::Literal(asked) => asked == character,
        LikeToken::End => false,
    };
    if taken {
        LikeMove::Both
    } else if star {
        LikeMove::Again
    } else {
        LikeMove::Refused
    }
}

/// Whether what is left of a pattern matches the empty rest of a value: it is nothing but stars (`%` is 37).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < pattern@.len() ==> #[trigger] pattern@[i] == 37u8,
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn only_stars(pattern: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pattern@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] pattern@[i] == 37u8,
        decreases pattern@.len() - at,
    ))]
    while at < pattern.len() {
        if pattern[at] != 37 {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a filter leaves a name in. `matched` is none where the command has no such filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passes(matched)))]
pub(super) fn admits(matched: Option<bool>) -> bool {
    match matched {
        Some(matched) => matched,
        None => true,
    }
}

/// Whether the schema of a table was not listed yet. The tables come in the order of their schemas, so only the last schema
/// can be the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_as_last != Some(true)))]
pub(super) fn is_new_schema(same_as_last: Option<bool>) -> bool {
    match same_as_last {
        Some(same) => !same,
        None => true,
    }
}

/// Whether a command asks for base tables, the only kind there is: it names no kind, or this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kinds == 0 || named)))]
pub(super) fn wants_tables(kinds: usize, named: bool) -> bool {
    kinds == 0 || named
}

/// Whether a command asks for one piece of information: it names none, or this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (asked > 0 ==> named)))]
pub(super) fn info_asked(asked: usize, named: bool) -> bool {
    if asked == 0 { true } else { named }
}

/// A timeout in the milliseconds of an `Int32`. A longer one is told as the longest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        millis <= i32::MAX ==> out == millis,
        millis > i32::MAX ==> out == i32::MAX,
))]
pub(super) fn timeout_millis(millis: u128) -> i32 {
    if millis <= i32::MAX as u128 { millis as i32 } else { i32::MAX }
}

/// The offset of the next value in its child of the union, if an `Int32` holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> taken <= i32::MAX,
        out is Some ==> out->0 == taken,
))]
pub(super) fn union_offset(taken: usize) -> Option<i32> {
    if taken <= i32::MAX as usize { Some(taken as i32) } else { None }
}

/// The type id of a value in the union.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot(text)))]
pub(super) fn union_slot(text: bool) -> i8 {
    if text { 0 } else { 3 }
}
