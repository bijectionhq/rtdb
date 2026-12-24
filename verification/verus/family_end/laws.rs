// FAMILY-END-1..3: the lineage key of a family goes only after everything that could still need it.
//
// The times are true times. A keeper round that began at `asked` and had answered at `answered` gives bounds with
// `asked <= upper` and `lower <= answered` (`rtdb_log::Witnessed`). That premise is Logkeeper's law about its rounds.
use crate::{Observed, ReadSince, coord::DatabaseId, family_end::*, timestamp::Timestamp};
use vstd::prelude::*;

/// FAMILY-END-1. An import that went on had recorded its birth before the disposal began the list that condemns the key.
/// So a list that names no other member proves that no import went on. That the clock was asked after the record is no
/// premise: the import shows it by the places of the two (`recorded`, `began`), and places follow the true order.
#[verus_spec(requires
    began.place() > recorded.place() ==> born@ <= asked@, asked@ <= import_upper.0,
    pass_lower.0 <= answered@, answered@ <= listed@,
)]
fn an_import_that_went_on_is_on_the_list(
    window: ImportWindow, recorded: Observed, began: ReadSince, import_lower: Timestamp, import_upper: Timestamp, pass_lower: Timestamp, pass_upper: Timestamp,
    born: Ghost<int>, asked: Ghost<int>, answered: Ghost<int>, listed: Ghost<int>,
) {
    let went_on = window.admits(recorded, began, import_lower, import_upper);
    let ended = window.has_ended(pass_lower, pass_upper);
    assert((went_on && ended) ==> born@ < listed@);
}

/// FAMILY-END-2. Once the images have certainly ended, every later round refuses an import. So an attempt that was cut off
/// between its birth and its clock, and a repeat of one that was refused, never go on, and its timer can end it unborn.
#[verus_spec(requires
    lower.0 <= answered@, answered@ <= asked@, asked@ <= later_upper.0,
)]
fn an_ended_window_admits_no_repeat(
    window: ImportWindow, recorded: Observed, began: ReadSince, lower: Timestamp, upper: Timestamp, later_lower: Timestamp, later_upper: Timestamp,
    answered: Ghost<int>, asked: Ghost<int>,
) {
    let ended = window.has_ended(lower, upper);
    let again = window.admits(recorded, began, later_lower, later_upper);
    assert(ended ==> !again);
}

/// FAMILY-END-3. The permission names one family and one last member. It exists for an imported family only over an ended
/// window and a later list without another member.
fn a_condemned_family_has_no_member_and_no_import_left(last: DatabaseId, evidence: FamilyEvidence) {
    if let Ok(condemned) = CondemnedFamily::decide(last, evidence) {
        assert(condemned.of_last() == last);
        assert(condemned.of_founder() == founder_of(last, evidence));
        assert(family_kept(evidence) is None);
        assert(evidence is FoundedHere ==> condemned.of_founder() == last);
    }
}
