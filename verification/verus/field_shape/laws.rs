use vstd::prelude::*;

use crate::shape_step::{at_most, one_to, pair, token, Bound};

verus! {

/// A size that passes stays passed under every larger limit, and nothing past its limit passes.
pub fn a_limit_only_grows(size: usize, most: usize, larger: usize)
    requires most <= larger,
{
    let narrow = at_most(size, most);
    let wide = at_most(size, larger);
    assert(narrow ==> wide);
    assert(size > most ==> !narrow);
}

/// An empty token is not an absent one.
pub fn an_empty_token_is_refused(most: usize) {
    let empty = token(Some(0), most);
    let absent = token(None, most);
    assert(!empty && absent);
}

/// The longest token that the server issues comes back.
pub fn the_longest_token_is_admitted(most: usize)
    requires most > 0,
{
    let out = token(Some(most), most);
    assert(out);
}

/// Two fields that exclude each other are never both present, whichever is named first.
pub fn exclusion_is_symmetric(first: bool, second: bool) {
    let out = pair(first, Bound::Excludes, second);
    let swapped = pair(second, Bound::Excludes, first);
    assert(out == swapped);
    assert(out ==> !(first && second));
}

/// A field that needs another never comes alone.
pub fn a_needed_field_is_present(first: bool, second: bool) {
    let out = pair(first, Bound::Needs, second);
    assert(out && first ==> second);
}

/// A list that needs one entry is refused when it is empty.
pub fn an_empty_list_is_refused(most: usize) {
    let out = one_to(0, most);
    assert(!out);
}

}
