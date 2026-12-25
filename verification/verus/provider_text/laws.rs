//! A provider's text is refused, or read as exactly what it says.

use super::{provider_text::*, read_back::answers_range};
use vstd::prelude::*;

verus! {

/// TEXT-1: a partial response counts as the answer to a request only if its header says that it holds the asked bytes, and
/// a header that says so is not refused.
fn a_part_is_taken_for_what_it_says(text: &[u8], start: u64, end: u64) -> (taken: bool)
    ensures
        taken ==> exists|range: StatedRange| #[trigger] says(text@, range) && range.first == start && range.last + 1 == end,
        !taken ==> forall|range: StatedRange| #[trigger] says(text@, range) ==>
            !(start < end && range.first == start && range.last + 1 == end && (range.total matches Some(total) ==> end <= total)),
{
    match stated_range(text) {
        None => false,
        Some(range) => {
            proof { one_reading(text@, range); }
            answers_range(start, end, range.first, range.last, range.total)
        }
    }
}

/// TEXT-2: one header says one range.
proof fn one_reading(text: Seq<u8>, range: StatedRange)
    requires
        says(text, range),
    ensures
        forall|other: StatedRange| #[trigger] says(text, other) ==> other == range,
{
    let (hyphen, slash) = choose|hyphen: int, slash: int| says_at(text, range, hyphen, slash);
    assert forall|other: StatedRange| #[trigger] says(text, other) implies other == range by {
        let (h, s) = choose|h: int, s: int| says_at(text, other, h, s);
        if h < hyphen { assert(is_digit(text[h])); }
        if hyphen < h { assert(is_digit(text[hyphen])); }
        if s < slash { assert(is_digit(text[s])); }
        if slash < s { assert(is_digit(text[slash])); }
        assert(!is_digit(42u8));
        match (range.total, other.total) {
            (None, Some(_)) => { assert(is_digit(text[slash + 1])); }
            (Some(_), None) => { assert(is_digit(text[slash + 1])); }
            _ => {}
        }
    }
}

/// TEXT-3: over a whole page, an object whose name is not told is counted, or the page says that names are missing. A page
/// that says neither told every one of them.
fn a_silent_page_told_every_name(entries: &[Entry], limit: usize) -> (out: (Unsaid, usize))
    ensures
        !out.0.missing && out.0.unreadable == 0 ==> out.1 == entries.len() && entries.len() <= limit,
{
    let mut unsaid = Unsaid { unreadable: 0, missing: false };
    let mut told: usize = 0;
    let mut at: usize = 0;
    while at < entries.len()
        invariant
            at <= entries.len(), told <= at,
            !unsaid.missing && unsaid.unreadable == 0 ==> told == at && at <= limit,
        decreases entries.len() - at,
    {
        if unsaid.object(entries[at], at >= limit) {
            told += 1;
        }
        at += 1;
    }
    (unsaid, told)
}

/// TEXT-4: a page forgets nothing that it owes, whichever entry comes next.
fn a_debt_of_a_page_stays(before: Unsaid, entry: Entry, beyond: bool, directory: bool)
    requires
        before.missing || before.unreadable > 0,
{
    let mut page = before;
    if directory { page.directory(entry, beyond); } else { page.object(entry, beyond); }
    assert(page.missing || page.unreadable > 0);
}

/// TEXT-5: a list of codings that names no coding, or names another one last, does not say where the body ends.
fn an_open_body_is_not_taken_as_whole(codings: &[u8]) -> (whole: bool)
    ensures
        codings@.len() < 7 ==> !whole,
        whole ==> exists|at: int| 0 <= at && at + 7 <= codings@.len() && is_letter(#[trigger] codings@[at], 99)
            && all_blank(codings@, at + 7, codings@.len() as int),
{
    let whole = is_chunked(codings);
    proof {
        if whole {
            let (start, at) = choose|start: int, at: int| chunked_at(codings@, start, at);
            assert(is_letter(codings@[at], 99));
        }
    }
    whole
}

}
