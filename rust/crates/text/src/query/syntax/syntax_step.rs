//! How a query's words are bounded, and how a wildcard and a fuzzy term take the characters of a token.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kind of a lexeme.
#[derive(Clone, Copy)]
pub(super) enum Kind {
    Word,
    Phrase,
    And,
    Or,
    Not,
    Open,
    Close,
}

/// The columns of an edit-distance row that can still lead to an admitted match.
#[derive(Clone, Copy)]
pub(super) struct Band {
    pub(super) start: usize,
    pub(super) end: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The states with those that a star among them reaches without a character. No two stars are adjacent.
pub(super) open spec fn closed(states: u128, stars: u128) -> u128 { states | ((states & stars) << 1u128) }

/// The states after one character, before any star is passed over.
pub(super) open spec fn stepped(states: u128, stars: u128, taken: u128) -> u128 {
    (states & stars) | ((states & taken) << 1u128)
}

pub(super) open spec fn lesser(left: int, right: int) -> int { if left <= right { left } else { right } }

pub(super) open spec fn apart(left: int, right: int) -> int { if left <= right { right - left } else { left - right } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= most))]
pub(super) fn within(count: usize, most: usize) -> bool {
    count <= most
}

/// Whether one more of a thing fits beside `count` others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count + 1 <= most))]
pub(super) fn has_room(count: usize, most: usize) -> bool {
    count < most
}

/// Whether a character ends the word before it: a space, a parenthesis or a quotation mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> space || letter == 40 || letter == 41 || letter == 34))]
pub(super) fn ends_word(letter: u32, space: bool) -> bool {
    space || letter == 40 || letter == 41 || letter == 34
}

/// Whether an operand can start with a lexeme. Two operands side by side are joined as by `AND`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kind is And || kind is Or || kind is Close))]
pub(super) fn starts_operand(kind: Kind) -> bool {
    match kind {
        Kind::Word | Kind::Phrase | Kind::Not | Kind::Open => true,
        Kind::And | Kind::Or | Kind::Close => false,
    }
}

/// The edit distance that the text after `~` asks for: one if it is empty, and at most two.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        suffix@.len() == 0 ==> out == Some(1usize),
        suffix@.len() == 1 && suffix@[0] == 49 ==> out == Some(1usize),
        suffix@.len() == 1 && suffix@[0] == 50 ==> out == Some(2usize),
        suffix@.len() == 1 && suffix@[0] != 49 && suffix@[0] != 50 ==> out is None,
        suffix@.len() > 1 ==> out is None,
))]
pub(super) fn edit_distance(suffix: &[u8]) -> Option<usize> {
    if suffix.len() > 1 {
        None
    } else if suffix.len() == 1 {
        if suffix[0] == 49 { Some(1) } else if suffix[0] == 50 { Some(2) } else { None }
    } else {
        Some(1)
    }
}

/// Whether a fuzzy word is longer than its distance, so that no token matches it without a character of it, and not too long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> distance + 1 <= letters && letters <= most))]
pub(super) fn fuzzy_fits(letters: usize, distance: usize, most: usize) -> bool {
    distance < letters && letters <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> literal && symbols <= most))]
pub(super) fn wildcard_fits(literal: bool, symbols: usize, most: usize) -> bool {
    literal && symbols <= most
}

/// Whether an operator says more than the pattern before it. A star behind a star does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> star && behind_star))]
pub(super) fn keeps_operator(star: bool, behind_star: bool) -> bool {
    !star || !behind_star
}

/// The states of a wildcard before the first character.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed(1u128, stars)))]
pub(super) fn first_states(stars: u128) -> u128 {
    1u128 | ((1u128 & stars) << 1u128)
}

/// The states after one more character. `taken` holds the positions that take exactly this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed(stepped(states, stars, taken), stars)))]
pub(super) fn next_states(states: u128, stars: u128, taken: u128) -> u128 {
    let next = (states & stars) | ((states & taken) << 1u128);
    next | ((next & stars) << 1u128)
}

/// Whether a token has more bytes than any word within `distance` of one of `letters` letters, each of at most four bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 4 * (letters + distance) <= usize::MAX,
    ensures out <==> bytes > 4 * (letters + distance),
))]
pub(super) fn bytes_beyond(bytes: usize, letters: usize, distance: usize) -> bool {
    bytes > (letters + distance) * 4
}

/// The columns of row `row` within `distance` of its diagonal, or `None` where the row lies behind all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row + distance <= usize::MAX, letters + distance <= usize::MAX,
    ensures
        out is None <==> row > letters + distance,
        out is Some ==> out->Some_0.start == if row <= distance { 0 } else { row - distance },
        out is Some ==> out->Some_0.end == lesser(row + distance, letters as int),
        out is Some ==> out->Some_0.start <= out->Some_0.end,
))]
pub(super) fn band_of(row: usize, letters: usize, distance: usize) -> Option<Band> {
    if row > letters + distance {
        return None;
    }
    let start = if row <= distance { 0 } else { row - distance };
    let end = if row + distance <= letters { row + distance } else { letters };
    Some(Band { start, end })
}

/// The least number of edits that leads to a cell from the three beside it. The one on the diagonal is free for equal letters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires above < usize::MAX, before < usize::MAX, diagonal < usize::MAX,
    ensures out == lesser(lesser(above + 1, before + 1), if differs { diagonal + 1 } else { diagonal as int }),
))]
pub(super) fn cheapest(above: usize, before: usize, diagonal: usize, differs: bool) -> usize {
    let one = if above <= before { above + 1 } else { before + 1 };
    let kept = if differs { diagonal + 1 } else { diagonal };
    if one <= kept { one } else { kept }
}

/// Whether a token of `length` letters that `edits` edits turn into a word of `letters` letters is within `distance` of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> apart(length as int, letters as int) <= distance && edits <= distance,
))]
pub(super) fn is_near(length: usize, letters: usize, edits: usize, distance: usize) -> bool {
    let between = if length <= letters { letters - length } else { length - letters };
    between <= distance && edits <= distance
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Operator { And, Or, Not, Open, Close }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is And <==> op is And,
    out is Or <==> op is Or,
    out is Not <==> op is Not,
    out is Open <==> op is Open,
    out is Close <==> op is Close,
))]
pub(super) fn operator_kind(op: Operator) -> Kind {
    match op {
        Operator::And => Kind::And,
        Operator::Or => Kind::Or,
        Operator::Not => Kind::Not,
        Operator::Open => Kind::Open,
        Operator::Close => Kind::Close,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    found is None ==> out == length,
    found matches Some(at) ==> out == at,
))]
pub(super) fn fragment_end(found: Option<usize>, length: usize) -> usize {
    match found { Some(at) => at, None => length }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= length,
    ensures
        start == 0 ==> out == (0usize, length),
        start > 0 ==> out.0 + 1 == start && out.1 == outside,
))]
pub(super) fn left_edge(start: usize, length: usize, outside: usize) -> (usize, usize) {
    if start == 0 { (0, length) } else { (start - 1, outside) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires term < old(scoring)@.len(),
    ensures final(scoring)@ == old(scoring)@.update(term as int, old(scoring)@[term as int] || positive),
))]
pub(super) fn scoring_term(scoring: &mut [bool], term: usize, positive: bool) {
    let marked = scoring[term];
    scoring[term] = marked || positive;
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires edge < old(row)@.len(),
    ensures final(row)@ == old(row)@.update(edge as int, value),
))]
pub(super) fn set_edge(row: &mut [usize], edge: usize, value: usize) {
    row[edge] = value;
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if last == inner { Some(last) } else { None },
))]
pub(super) fn stable_letter(last: char, inner: char) -> Option<char> {
    if last == inner { Some(last) } else { None }
}
