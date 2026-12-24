use crate::posting_step::{Posting, decided_here, under_erase};
use vstd::prelude::*;

verus! {

/// The posting of `version` is hidden: the erase reaches the versions up to its own.
pub(crate) open spec fn hides(posting: Posting, erased_at: u64, version: u64) -> bool {
    posting is Hidden && version <= erased_at
}

// LAW: for a member that resolves an erase, a version whose posting is hidden is named by an entry. So the member names each
// version of a closed unit that stands in its history and that no entry names. The premise is about an erase that was decided
// in the reader's own history: its entry, or one before it, names every version that stood there. Nothing is said of an erase
// in another history, whatever the two share.
pub(crate) fn a_hidden_posting_has_its_version_named(
    shared: Option<u64>, erased_at: u64, version: u64, Ghost(named): Ghost<spec_fn(u64) -> bool>,
)
    requires
        decided_here(shared, erased_at) && version <= erased_at ==> named(version),
{
    let posting = under_erase(true, shared, erased_at);
    assert(hides(posting, erased_at, version) ==> named(version));
}

// LAW: the issuer wrote a row at 3 and at 7, the member was forked at 8, and a restore in place took the issuer back to 5. Its
// erase at 12 names version 3 alone. The member finds version 7.
pub(crate) fn a_version_that_a_restore_undid_in_the_issuer_is_found() {
    let posting = under_erase(true, Some(8), 12);
    assert(!hides(posting, 12, 7));
}

// LAW: a read that resolves nothing takes an erased posting for gone.
pub(crate) fn an_ordinary_read_finds_no_erased_posting(shared: Option<u64>, erased_at: u64, version: u64)
    requires
        version <= erased_at,
{
    let posting = under_erase(false, shared, erased_at);
    assert(hides(posting, erased_at, version));
}

}
