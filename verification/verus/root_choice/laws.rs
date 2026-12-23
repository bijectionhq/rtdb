use crate::root_choice::{opened, RootSearch, Standing};
use vstd::prelude::*;

verus! {

/// Once an object was passed over, a root whose files can be gone stays closed, whatever is offered or passed over later.
pub fn a_damaged_search_opens_no_superseded_root<K, I, E>(
    search: &mut RootSearch<K, I, E>, error: E, later: E, key: K, image: I, sealed: bool, supplies: bool,
) {
    search.pass_damaged(error);
    search.offer(key, image, sealed);
    search.pass_damaged(later);
    let opens = search.opens(Some(Standing::of(false, supplies)));
    assert(!opens);
}

/// What opens below a damaged object opens without one.
pub proof fn damage_opens_nothing_new(standing: Option<Standing>)
    ensures opened(standing, true) ==> opened(standing, false),
{
}

/// A search that passed over an object never presents its answer as the whole of what is stored.
pub fn a_damaged_search_is_never_whole<K, I, E>(search: RootSearch<K, I, E>, error: E, key: K, image: I, sealed: bool) {
    let mut search = search;
    search.pass_damaged(error);
    search.offer(key, image, sealed);
    let whole = search.found().undamaged();
    assert(whole is Err);
}

}
