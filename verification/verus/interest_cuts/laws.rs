use crate::interest_cuts_step::{directory_version, directory_word, inline_visible, rewind_due, trim_batch};
use vstd::prelude::*;

verus! {

/// A scan starting at the requested version includes the same versions as the inline check.
/// A checkpoint exactly at that version is visible and incurs no rewind debt.
fn directory_lookup(version: u64, at: u64) -> (decoded: u64)
    ensures decoded == version,
{
    let start = directory_word(at);
    let word = directory_word(version);
    let visible = inline_visible(version, at);
    let owed = rewind_due(Some(version), at);
    assert(visible == (start <= word));
    assert(owed == (start < word));
    directory_version(word)
}

/// Filling the batch stops the visit but leaves the next batch outstanding.
fn full_trim_batch(limit: usize) -> (complete: Option<bool>)
    requires limit > 0,
    ensures complete == Some(false),
{
    trim_batch(limit, limit)
}

}
