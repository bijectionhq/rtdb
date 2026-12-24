use crate::production::{Correction, Said, Unheld, forgets, unheld_correction};
use vstd::prelude::*;

verus! {

/// LAW: a replay forgets this build's name exactly where an author of this build forgot it. Such an author moves and corrects
/// only what it still holds, and it holds nothing under a name that it forgot.
pub(crate) fn a_replay_forgets_what_its_author_forgot(left_behind: bool, said: Said)
    requires left_behind ==> !said.moves && !said.corrects,
{
    let author = forgets(left_behind, Said { moves: false, corrects: false });
    let replay = forgets(left_behind, said);
    assert(author == replay);
}

/// LAW: a replay keeps the counts that a record goes on with, whichever build wrote it.
pub(crate) fn a_name_that_goes_on_is_kept(left_behind: bool, said: Said)
    requires said.moves || said.corrects,
{
    let forgotten = forgets(left_behind, said);
    assert(!forgotten);
}

/// LAW: a missing count under this build's name is accepted only where the index is counted under another, and those counts stay.
pub(crate) fn a_missing_own_count_needs_another_name(other_counts: bool) {
    let correction = unheld_correction(Unheld::Own, other_counts);
    assert(correction is Refuse || (other_counts && correction is LeaveOut));
}

}
