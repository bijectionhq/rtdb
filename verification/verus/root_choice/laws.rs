use crate::root_choice::{opened, RootSearch, Standing};
use vstd::prelude::*;

verus! {

/// Once an object was passed over, a root whose files can be gone stays closed, whatever is offered or passed over later.
pub(crate) fn a_damaged_search_opens_no_superseded_root<K, I, E>(
    search: &mut RootSearch<K, I, E>, error: E, later: E, key: K, image: I, sealed: bool, supplies: bool,
) {
    search.pass_damaged(error);
    search.offer(key, image, sealed);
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
pub(crate) fn a_damaged_search_is_never_whole<K, I, E>(search: RootSearch<K, I, E>, error: E, key: K, image: I, sealed: bool) {
    let mut search = search;
    search.pass_damaged(error);
    search.offer(key, image, sealed);
    let whole = search.found().undamaged();
    assert(whole is Err);
}

/// What the caller of a search reads of one listed object.
#[derive(Clone, Copy)]
pub(crate) enum Read {
    /// It does not open.
    Damaged,
    /// It opens, and is not the one that the caller looks for.
    Other,
    Wanted { sealed: bool },
}

/// One listed object. Those of one publication lie at one position.
#[derive(Clone, Copy)]
pub(crate) struct Listed {
    pub at: u64,
    pub publication: u64,
    pub standing: Option<Standing>,
    /// A birth root whose files a published root can have let go.
    pub birth_with_files: bool,
    pub read: Read,
}

/// The listing goes from the newest position down.
pub(crate) open spec fn newest_first(listing: Seq<Listed>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < listing.len() ==> (#[trigger] listing[j]).at <= (#[trigger] listing[i]).at
    &&& forall|i: int, j: int| 0 <= i < listing.len() && 0 <= j < listing.len()
        && (#[trigger] listing[i]).publication == (#[trigger] listing[j]).publication ==> listing[i].at == listing[j].at
}

/// A kept root that opens. It answers whatever else is damaged.
pub(crate) open spec fn kept(object: Listed) -> bool {
    object.read is Wanted && opened(object.standing, true) && !object.birth_with_files
}

/// The position of the object that a search takes, below every position while it has none.
pub(crate) open spec fn answer_at(listing: Seq<Listed>, best: Option<(usize, usize)>) -> int {
    match best { Some(best) => listing[best.1 as int].at as int, None => -1 }
}

/// ROOT-CHOICE-1. The search takes a root at or above every kept root that opens, whichever of the others are damaged. The
/// one it takes was looked for and not released, and if an object above it did not open, the search says so.
pub(crate) fn searched(listing: &[Listed]) -> (out: RootSearch<usize, usize, usize>)
    requires newest_first(listing@),
    ensures
        forall|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]) ==>
            listing@[j].at <= answer_at(listing@, out.best()),
        out.best() matches Some(best) ==> {
            &&& best.1 < listing@.len()
            &&& listing@[best.1 as int].read is Wanted
            &&& opened(listing@[best.1 as int].standing, false)
            &&& forall|j: int| 0 <= j < best.1 && (#[trigger] listing@[j]).read is Damaged
                && opened(listing@[j].standing, false) ==> out.damage() is Some
        },
        out.best() is None ==> forall|j: int| 0 <= j < listing@.len() && (#[trigger] listing@[j]).read is Damaged
            && opened(listing@[j].standing, false) ==> out.damage() is Some,
{
    let mut search: RootSearch<usize, usize, usize> = RootSearch::new();
    let mut i: usize = 0;
    while i < listing.len()
        invariant
            i <= listing@.len(),
            newest_first(listing@),
            forall|j: int| 0 <= j < i && kept(#[trigger] listing@[j]) ==>
                listing@[j].at <= answer_at(listing@, search.best()),
            forall|j: int| 0 <= j < i && (#[trigger] listing@[j]).read is Damaged
                && opened(listing@[j].standing, false) ==> search.damage() is Some,
            search.best() matches Some(best) ==> best.0 == best.1 && best.1 < i
                && listing@[best.1 as int].read is Wanted && opened(listing@[best.1 as int].standing, false),
        decreases listing@.len() - i,
    {
        let object = listing[i];
        assert(object == listing@[i as int]);
        let left = match search.best_key() {
            Some(best) => listing[*best].publication != object.publication,
            None => false,
        };
        if left { return search; }
        if search.opens(object.standing) {
            match object.read {
                Read::Damaged => search.pass_damaged(i),
                Read::Other => {},
                Read::Wanted { sealed } => {
                    if !search.needs_empty_birth(object.birth_with_files, true) {
                        if search.offer(i, i, sealed) { return search; }
                    }
                },
            }
        }
        i += 1;
    }
    search
}

/// ROOT-CHOICE-2, for whoever trims a log. A log may begin at `floor` if every kept root holds the records under it: then
/// whichever kept root still opens, the one taken holds them too. To compare with the newest kept root alone is not enough,
/// because a damaged one leaves the answer to an older one.
pub(crate) fn a_floor_under_every_kept_root_leaves_no_gap(listing: &[Listed], floor: u64) -> (out: RootSearch<usize, usize, usize>)
    requires
        newest_first(listing@),
        exists|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]),
        forall|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]) ==> floor <= listing@[j].at + 1,
    ensures
        out.best() is Some,
        floor <= answer_at(listing@, out.best()) + 1,
{
    let out = searched(listing);
    assert(out.best() is Some) by {
        let j = choose|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]);
        assert(listing@[j].at <= answer_at(listing@, out.best()));
    }
    proof {
        let best = out.best().unwrap().1 as int;
        // The root taken is kept, or lies at or above one that is.
        let j = choose|j: int| 0 <= j < listing@.len() && kept(#[trigger] listing@[j]);
        assert(floor <= listing@[j].at + 1);
        assert(listing@[j].at <= listing@[best].at);
    }
    out
}

}
