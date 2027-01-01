//! Pure verified decision steps and state machines for `lang::functions::string`.
//!
//! Covers binary trim/substring range clamping, overlay start/length clamping and SQL
//! validation, split_part zero-index refusal, 1-based match position adjustment, list
//! formatting reservation bounds and cancellation stride, FORMAT specifier/null dispatch,
//! binary LIKE eligibility, LIKE escape validation, and STRING_TO_ARRAY mode dispatch.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Format conversion specifier parsed after `%` in `FORMAT`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FormatSpecifier {
    LiteralPercent,
    String,
    Ident,
    Literal,
    Invalid,
}

/// Output action for one `FORMAT` argument given its specifier and nullability.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FormatNullAction {
    EmitNullKeyword,
    EmitEmpty,
    FormatValue,
}

/// Splitting strategy selected by `STRING_TO_ARRAY`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitArrayMode {
    Chars,
    EmptyList,
    WholeText,
    SplitByDelim,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn removed(trim: Seq<u8>, byte: u8) -> bool {
    exists|i: int| 0 <= i < trim.len() && #[trigger] trim[i] == byte
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == removed(trim@, byte)))]
fn trim_member(trim: &[u8], byte: u8) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= trim@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] trim@[i] != byte,
        decreases trim@.len() - at,
    ))]
    while at < trim.len() {
        #[allow(clippy::indexing_slicing, reason = "The loop stays below the length.")]
        let current = trim[at];
        if current == byte { return true; }
        at += 1;
    }
    false
}

/// Length of the longest prefix consisting only of bytes from the trim set.
#[cfg_attr(verus_keep_ghost, verus_spec(start => ensures
    start <= bytes@.len(),
    forall|i: int| 0 <= i < start ==> removed(trim@, #[trigger] bytes@[i]),
    start < bytes@.len() ==> !removed(trim@, bytes@[start as int]),
))]
pub(crate) fn trim_byte_start(bytes: &[u8], trim: &[u8]) -> usize {
    let mut start = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= bytes@.len(),
            forall|i: int| 0 <= i < start ==> removed(trim@, #[trigger] bytes@[i]),
        decreases bytes@.len() - start,
    ))]
    while start < bytes.len() {
        #[allow(clippy::indexing_slicing, reason = "The loop stays below the length.")]
        let byte = bytes[start];
        if !trim_member(trim, byte) { return start; }
        start += 1;
    }
    start
}

/// Start of the longest suffix consisting only of bytes from the trim set.
#[cfg_attr(verus_keep_ghost, verus_spec(end => ensures
    end <= bytes@.len(),
    forall|i: int| end <= i < bytes@.len() ==> removed(trim@, #[trigger] bytes@[i]),
    end > 0 ==> !removed(trim@, bytes@[end - 1]),
))]
pub(crate) fn trim_byte_end(bytes: &[u8], trim: &[u8]) -> usize {
    let mut end = bytes.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            end <= bytes@.len(),
            forall|i: int| end <= i < bytes@.len() ==> removed(trim@, #[trigger] bytes@[i]),
        decreases end,
    ))]
    while end > 0 {
        #[allow(clippy::indexing_slicing, reason = "The index precedes the positive exclusive end.")]
        let byte = bytes[end - 1];
        if !trim_member(trim, byte) { return end; }
        end -= 1;
    }
    end
}

/// The retained slice excludes only trim bytes and has no trim byte at either edge.
#[cfg_attr(verus_keep_ghost, verus_spec(bounds => ensures
    bounds.0 <= bounds.1 <= bytes@.len(),
    forall|i: int| 0 <= i < bytes@.len() && (i < bounds.0 || bounds.1 <= i)
        ==> removed(trim@, #[trigger] bytes@[i]),
    bounds.0 < bounds.1 ==> !removed(trim@, bytes@[bounds.0 as int]),
    bounds.0 < bounds.1 ==> !removed(trim@, bytes@[bounds.1 - 1]),
))]
pub(crate) fn binary_trim_bounds(bytes: &[u8], trim: &[u8]) -> (usize, usize) {
    let start = trim_byte_start(bytes, trim);
    let end = trim_byte_end(bytes, trim);
    (start, binary_trim_end_clamped(start, end))
}

/// Clamps the right trim offset so `end >= start`.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    ensures
        end >= start,
        end >= raw_end,
        (raw_end >= start) ==> (end == raw_end),
        (raw_end < start) ==> (end == start),
))]
pub(crate) fn binary_trim_end_clamped(start: usize, raw_end: usize) -> usize {
    if raw_end >= start {
        raw_end
    } else {
        start
    }
}

/// Clamps binary substring `(skip, take)` into valid slice bounds `(from, to)` within `0..=len`.
#[cfg_attr(verus_keep_ghost, verus_spec(bounds =>
    ensures
        bounds.0 <= bounds.1,
        bounds.1 <= len,
        bounds.0 == if skip <= len { skip } else { len },
        bounds.1 as int == if bounds.0 as int + take as int <= len as int {
            bounds.0 as int + take as int
        } else {
            len as int
        },
))]
pub(crate) fn binary_substring_bounds(len: usize, skip: usize, take: usize) -> (usize, usize) {
    let from = if skip <= len { skip } else { len };
    let end = match from.checked_add(take) {
        Some(v) => v,
        None => usize::MAX,
    };
    let to = if end <= len { end } else { len };
    (from, to)
}

/// Clamps XTQL `OVERLAY` start position up to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1i128,
        (start >= 1i128) ==> (out == start),
        (start < 1i128) ==> (out == 1i128),
))]
pub(crate) fn overlay_effective_start(start: i128) -> i128 {
    if start >= 1 {
        start
    } else {
        1
    }
}

/// Clamps XTQL `OVERLAY` removal length up to at least `0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0i128,
        (len >= 0i128) ==> (out == len),
        (len < 0i128) ==> (out == 0i128),
))]
pub(crate) fn overlay_effective_remove_len(len: i128) -> i128 {
    if len >= 0 {
        len
    } else {
        0
    }
}

/// Whether a SQL `OVERLAY` start position is valid (`>= 1`).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (start >= 1i128),
))]
pub(crate) fn sql_overlay_start_valid(start: i128) -> bool {
    start >= 1
}

/// Whether a `SPLIT_PART` 1-based field index is non-zero.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (n != 0i128),
))]
pub(crate) fn split_part_index_valid(n: i128) -> bool {
    n != 0
}

/// Converts a 0-based match offset (`None` if absent) into SQL 1-based position (`0` if absent).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (found is None) ==> (out == Some(0usize)),
        found matches Some(idx) ==> (idx < usize::MAX ==> (out == Some((idx + 1) as usize))),
        found matches Some(idx) ==> (idx == usize::MAX ==> (out is None)),
))]
pub(crate) fn position_one_based(found: Option<usize>) -> Option<usize> {
    match found {
        None => Some(0),
        Some(idx) => idx.checked_add(1),
    }
}

/// Computes `ascii_bound + 10` bytes reserved for `#xt/uri "..."` list rendering.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == ascii_bound as int + 10),
        out is None ==> (ascii_bound as int + 10 > usize::MAX as int),
))]
pub(crate) fn str_list_uri_reserve_bytes(ascii_bound: usize) -> Option<usize> {
    ascii_bound.checked_add(10)
}

/// Computes `text_len * 6 + 2` worst-case escaped bytes for UTF-8 list rendering.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == text_len as int * 6 + 2),
        out is None ==> (text_len as int * 6 + 2 > usize::MAX as int),
))]
pub(crate) fn str_list_utf8_reserve_bytes(text_len: usize) -> Option<usize> {
    let escaped = match text_len.checked_mul(6) {
        Some(v) => v,
        None => return None,
    };
    escaped.checked_add(2)
}

/// Whether list formatting should check cancellation on element `index` (every 1024 items).
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due <==> (index % 1024usize == 0usize),
))]
pub(crate) fn str_list_cancel_check_due(index: usize) -> bool {
    index % 1024 == 0
}

/// Classifies the character following `%` in a `FORMAT` template.
#[cfg_attr(verus_keep_ghost, verus_spec(spec =>
    ensures
        (ch == Some('%')) ==> (spec is LiteralPercent),
        (ch == Some('s')) ==> (spec is String),
        (ch == Some('I')) ==> (spec is Ident),
        (ch == Some('L')) ==> (spec is Literal),
        (ch != Some('%') && ch != Some('s') && ch != Some('I') && ch != Some('L')) ==> (spec is Invalid),
))]
pub(crate) fn format_specifier_action(ch: Option<char>) -> FormatSpecifier {
    match ch {
        Some('%') => FormatSpecifier::LiteralPercent,
        Some('s') => FormatSpecifier::String,
        Some('I') => FormatSpecifier::Ident,
        Some('L') => FormatSpecifier::Literal,
        _ => FormatSpecifier::Invalid,
    }
}

/// Determines how `FORMAT` handles a null vs non-null argument for a given specifier.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (!is_null) ==> (action is FormatValue),
        (is_null && (spec is Literal)) ==> (action is EmitNullKeyword),
        (is_null && !(spec is Literal)) ==> (action is EmitEmpty),
))]
pub(crate) fn format_null_action(spec: FormatSpecifier, is_null: bool) -> FormatNullAction {
    if !is_null {
        FormatNullAction::FormatValue
    } else if matches!(spec, FormatSpecifier::Literal) {
        FormatNullAction::EmitNullKeyword
    } else {
        FormatNullAction::EmitEmpty
    }
}

/// Whether `LIKE` dispatches to the binary pattern matcher (`!case_insensitive` and binary operands).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (both_binary && !case_insensitive),
))]
pub(crate) fn binary_like_eligible(both_binary: bool, case_insensitive: bool) -> bool {
    both_binary && !case_insensitive
}

/// Whether a `LIKE` escape string is valid (at most one character, so no second character).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> !has_second_char,
))]
pub(crate) fn like_escape_valid(has_second_char: bool) -> bool {
    !has_second_char
}

/// Selects the splitting mode for `STRING_TO_ARRAY` from delimiter nullness and emptiness flags.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        delim_is_null ==> (mode is Chars),
        (!delim_is_null && text_empty) ==> (mode is EmptyList),
        (!delim_is_null && !text_empty && delim_empty) ==> (mode is WholeText),
        (!delim_is_null && !text_empty && !delim_empty) ==> (mode is SplitByDelim),
))]
pub(crate) fn string_to_array_mode(
    delim_is_null: bool,
    text_empty: bool,
    delim_empty: bool,
) -> SplitArrayMode {
    if delim_is_null {
        SplitArrayMode::Chars
    } else if text_empty {
        SplitArrayMode::EmptyList
    } else if delim_empty {
        SplitArrayMode::WholeText
    } else {
        SplitArrayMode::SplitByDelim
    }
}

#[cfg(test)]
#[test]
fn binary_trim_keeps_interior_members_and_handles_an_empty_remainder() {
    for (bytes, trim, start, end) in [
        (&b""[..], &b"x"[..], 0, 0),
        (b"xyx", b"", 0, 3),
        (b"xyx", b"xx", 1, 2),
        (b"xyx", b"yx", 3, 0),
        (b"\x00\xffa\x00b\xff", b"\xff\x00", 2, 5),
    ] {
        assert_eq!(trim_byte_start(bytes, trim), start);
        assert_eq!(trim_byte_end(bytes, trim), end);
        assert_eq!(binary_trim_bounds(bytes, trim), (start, end.max(start)));
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Escape { Plain, Slash, Unicode }

#[cfg_attr(verus_keep_ghost, verus_spec(action => ensures
    action is Slash <==> (code == 34 || code == 92),
    action is Unicode <==> code < 32,
    action is Plain <==> (code >= 32 && code != 34 && code != 92),
))]
pub(crate) fn list_escape(code: u32) -> Escape {
    match code {
        34 | 92 => Escape::Slash,
        0..=31 => Escape::Unicode,
        _ => Escape::Plain,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn list_escape_distinguishes_control_characters_and_string_delimiters() {
    assert_eq!(list_escape(31), Escape::Unicode);
    assert_eq!(list_escape(32), Escape::Plain);
    assert_eq!(list_escape(34), Escape::Slash);
    assert_eq!(list_escape(92), Escape::Slash);
    assert_eq!(list_escape(0x10ffff), Escape::Plain);
}
