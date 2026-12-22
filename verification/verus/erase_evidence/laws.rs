// What a client may conclude from the custody dependency of a page. The caller, `evidence::edep::admit`, hands every form
// that the wire can hold to `observed`, with the page's own cut.
use crate::observation::{Flaw, Sent, observed};
use vstd::prelude::*;

verus! {

/// A page that sends no dependency is refused. It is never taken for a page that observed none.
pub fn a_page_that_says_nothing_is_refused(cut: u64) {
    let nothing = observed(Sent::Nothing, cut);
    assert(nothing is Err);
    let unnamed = observed(Sent::Unnamed, cut);
    assert(unnamed is Err);
}

/// A client that waits for no erase was told so for the whole of its page.
pub fn no_version_holds_for_the_whole_page(sent: Sent, cut: u64) {
    if let Ok(None) = observed(sent, cut) {
        assert(sent matches Sent::NoneThrough(looked) && cut <= looked);
    }
}

/// A version that the server observed reaches the client, also where it is zero.
pub fn an_observed_version_is_never_lost(version: u64, cut: u64) {
    let out = observed(Sent::Version(version), cut);
    assert(out == Ok::<Option<u64>, Flaw>(Some(version)));
}

}
