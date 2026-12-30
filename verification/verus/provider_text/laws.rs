//! What a provider's page of children leaves unsaid.

use super::provider_text::*;
use vstd::prelude::*;

verus! {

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

}
