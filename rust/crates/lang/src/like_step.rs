//! LIKE run boundaries, literal matching and single-pattern cache decisions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A percent ends the first run even if it is empty.
/// A later empty run means two adjacent percent signs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> completed == 0,
    out.1 <==> places == 0,
))]
pub(crate) fn run_flags(completed: usize, places: usize) -> (bool, bool) {
    (completed == 0, places == 0)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CaseMode { Literal, FoldedI, Unicode }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn i_form(ch: char) -> bool {
    ch == 'I' || ch == 'i' || ch == 'İ' || ch == 'ı'
}

pub(crate) open spec fn mode(ch: char, insensitive: bool) -> CaseMode {
    if !insensitive { CaseMode::Literal }
    else if i_form(ch) { CaseMode::FoldedI }
    else { CaseMode::Unicode }
}
}

/// ILIKE groups dotted and dotless I together in both the pattern and the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> i_form(ch)))]
pub(crate) fn i_variant(ch: char) -> bool {
    matches!(ch, 'I' | 'i' | 'İ' | 'ı')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mode(ch, insensitive)))]
pub(crate) fn case_mode(ch: char, insensitive: bool) -> CaseMode {
    if !insensitive { return CaseMode::Literal; }
    if i_variant(ch) { CaseMode::FoldedI } else { CaseMode::Unicode }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count >= 2))]
pub(crate) fn needs_class(count: usize) -> bool {
    count > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wanted == ch))]
pub(crate) fn admits_literal(wanted: char, ch: char) -> bool {
    wanted == ch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cases@.contains(ch)))]
pub(crate) fn in_class(cases: &[char], ch: char) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= cases@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] cases@[i] != ch,
        decreases cases@.len() - at,
    ))]
    while at < cases.len() {
        #[allow(clippy::indexing_slicing, reason = "The loop guard bounds the case index.")]
        if cases[at] == ch {
            #[cfg(verus_keep_ghost)]
            proof! { assert(cases@[at as int] == ch); }
            return true;
        }
        at += 1;
    }
    false
}

/// A place and a run each take up to 32 bytes in doubling lists and a letter can keep several cases.
/// Adding the cached pattern with checked arithmetic still refuses every unaddressable total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if 1024 + 256 * bytes > usize::MAX { usize::MAX as int } else { 1024 + 256 * bytes },
    out + bytes > usize::MAX <==> 1024 + 257 * bytes > usize::MAX,
))]
pub(crate) fn retained_size(bytes: usize) -> usize {
    bytes.saturating_mul(256).saturating_add(1024)
}

/// Reuse a program only for exactly the same sequence of UTF-8 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match cached {
    None => true,
    Some(previous) => previous@ != pattern@,
}))]
#[allow(clippy::indexing_slicing, reason = "The equal lengths and the loop guard bound both byte indices.")]
pub(crate) fn compile_needed(cached: Option<&[u8]>, pattern: &[u8]) -> bool {
    let Some(previous) = cached else { return true };
    if previous.len() != pattern.len() { return true; }
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= pattern@.len(),
            cached == Some(previous),
            previous@.len() == pattern@.len(),
            forall|i: int| 0 <= i < index ==> #[trigger] previous@[i] == pattern@[i],
        decreases pattern@.len() - index,
    ))]
    while index < pattern.len() {
        if previous[index] != pattern[index] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(previous@[index as int] != pattern@[index as int]); }
            return true;
        }
        index += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(previous@ =~= pattern@); }
    false
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn leading_empty_runs_and_case_folding_remain_distinct() {
        assert_eq!(run_flags(0, 0), (true, true));
        assert_eq!(run_flags(1, 0), (false, true));
        assert_eq!(run_flags(0, 1), (true, false));
        assert!(!needs_class(1));
        assert!(needs_class(2));
        assert!(matches!(case_mode('ı', false), CaseMode::Literal));
        assert!(matches!(case_mode('ı', true), CaseMode::FoldedI));
        assert!(matches!(case_mode('k', true), CaseMode::Unicode));
    }

    #[test]
    fn the_cache_key_includes_every_byte_and_the_empty_pattern() {
        assert!(compile_needed(None, b""));
        assert!(!compile_needed(Some(b""), b""));
        assert!(compile_needed(Some(b"%"), b"%%"));
        assert!(compile_needed(Some("é".as_bytes()), "ê".as_bytes()));
        assert!(!compile_needed(Some("é".as_bytes()), "é".as_bytes()));
    }

    #[test]
    fn the_pattern_is_charged_on_top_of_the_retained_program() {
        let last = (usize::MAX - 1024) / 257;
        assert_eq!(retained_size(0), 1024);
        assert_eq!(retained_size(last).checked_add(last), Some(1024 + last * 257));
        assert_eq!(retained_size(last + 1).checked_add(last + 1), None);
        assert_eq!(retained_size(usize::MAX), usize::MAX);
    }
}
