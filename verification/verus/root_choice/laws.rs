use crate::root_choice::{opened, Found, RootSearch, Standing};
use vstd::prelude::*;

verus! {

/// Once an object was passed over, a root whose files can be gone stays closed, whatever is passed over later.
pub(crate) fn a_damaged_search_opens_no_superseded_root<E>(search: &mut RootSearch<E>, error: E, later: E, supplies: bool) {
    search.pass_damaged(error);
    search.pass_damaged(later);
    let opens = search.opens(Some(Standing::of(false, supplies)));
    assert(!opens);
}

/// What opens below a damaged object opens without one.
pub(crate) proof fn damage_opens_nothing_new(standing: Option<Standing>)
    ensures opened(standing, true) ==> opened(standing, false),
{
}

/// A search that passed over an object never presents its answer as the whole of what is stored.
pub(crate) fn a_damaged_search_is_never_whole<I, E>(search: RootSearch<E>, error: E, image: I) {
    let mut search = search;
    search.pass_damaged(error);
    let whole = search.answer(image).undamaged();
    assert(whole is Err);
}

/// What the caller of a search reads of one listed object.
#[derive(Clone, Copy)]
pub(crate) enum Read {
    /// It does not open.
    Damaged,
    /// It opens, and is not the one that the caller looks for.
    Other,
    Wanted,
}

/// One listed object.
#[derive(Clone, Copy)]
pub(crate) struct Listed {
    pub at: u64,
    pub standing: Option<Standing>,
    /// A birth root whose files a published root can have let go.
    pub birth_with_files: bool,
    pub read: Read,
}

/// The listing goes from the newest position down.
pub(crate) open spec fn newest_first(listing: Seq<Listed>) -> bool {
    forall|i: int, j: int| 0 <= i < j < listing.len() ==> (#[trigger] listing[j]).at <= (#[trigger] listing[i]).at
}

/// A kept root that opens. It answers whatever else is damaged.
pub(crate) open spec fn kept(object: Listed) -> bool {
    object.read is Wanted && opened(object.standing, true) && !object.birth_with_files
}

/// The position of the object that a search takes, below every position if it takes none.
pub(crate) open spec fn answer_at(listing: Seq<Listed>, taken: Option<usize>) -> int {
    match taken { Some(taken) => listing[taken as int].at as int, None => -1 }
}

/// ROOT-CHOICE-1. The search takes a root at or above every kept root that opens, whichever of the others are damaged. The
/// one it takes was looked for and not released, and if an object above it did not open, the search says so.
pub(crate) fn searched(listing: &[Listed]) -> (out: Found<usize, usize>)
    requires newest_first(listing@),
    ensures
        forall|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]) ==>
            listing@[j].at <= answer_at(listing@, out.image()),
        out.image() matches Some(taken) ==> {
            &&& taken < listing@.len()
            &&& listing@[taken as int].read is Wanted
            &&& opened(listing@[taken as int].standing, false)
            &&& forall|j: int| 0 <= j < taken && (#[trigger] listing@[j]).read is Damaged
                && opened(listing@[j].standing, false) ==> out.damage() is Some
        },
        out.image() is None ==> forall|j: int| 0 <= j < listing@.len() && (#[trigger] listing@[j]).read is Damaged
            && opened(listing@[j].standing, false) ==> out.damage() is Some,
{
    let mut search: RootSearch<usize> = RootSearch::new();
    let mut i: usize = 0;
    while i < listing.len()
        invariant
            i <= listing@.len(),
            newest_first(listing@),
            forall|j: int| 0 <= j < i ==> !kept(#[trigger] listing@[j]),
            forall|j: int| 0 <= j < i && (#[trigger] listing@[j]).read is Damaged
                && opened(listing@[j].standing, false) ==> search.damage() is Some,
        decreases listing@.len() - i,
    {
        let object = listing[i];
        assert(object == listing@[i as int]);
        if search.opens(object.standing) {
            match object.read {
                Read::Damaged => search.pass_damaged(i),
                Read::Other => {},
                Read::Wanted => {
                    if !search.needs_empty_birth(object.birth_with_files, true) { return search.answer(i); }
                },
            }
        }
        i += 1;
    }
    search.exhausted()
}

/// ROOT-CHOICE-2, for whoever trims a log. A log may begin at `floor` if every kept root holds the records under it: then
/// whichever kept root still opens, the one taken holds them too. To compare with the newest kept root alone is not enough,
/// because a damaged one leaves the answer to an older one.
pub(crate) fn a_floor_under_every_kept_root_leaves_no_gap(listing: &[Listed], floor: u64) -> (out: Found<usize, usize>)
    requires
        newest_first(listing@),
        exists|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]),
        forall|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]) ==> floor <= listing@[j].at + 1,
    ensures
        out.image() is Some,
        floor <= answer_at(listing@, out.image()) + 1,
{
    let out = searched(listing);
    assert(out.image() is Some) by {
        let j = choose|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]);
        assert(listing@[j].at <= answer_at(listing@, out.image()));
    }
    proof {
        let taken = out.image().unwrap() as int;
        // The root taken is kept, or lies at or above one that is.
        let j = choose|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]);
        assert(floor <= listing@[j].at + 1);
        assert(listing@[j].at <= listing@[taken].at);
    }
    out
}

}
