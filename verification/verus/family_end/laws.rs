// FAMILY-END-1..5: the lineage key of a family goes only after everything that could still need it.
//
// The times are true times. A keeper round that began at `asked` and had answered at `answered` gives bounds with
// `asked <= upper` and `lower <= answered` (`rtdb_domain::time::TimeWindow`). That premise is Logkeeper's law about its rounds.
use crate::{Observed, ReadSince, coord::DatabaseId, family_end::*, timestamp::Timestamp};
use vstd::{array::array_as_slice, prelude::*};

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
    proof! { assert((went_on && ended) ==> born@ < listed@); }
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
    proof! { assert(ended ==> !again); }
}

/// FAMILY-END-3. The permission names one family and one last member. It exists for an imported family only over an ended
/// window and a later list without another member.
fn a_condemned_family_has_no_member_and_no_import_left(last: DatabaseId, evidence: FamilyEvidence) {
    if let Ok(condemned) = CondemnedFamily::decide(last, evidence) {
        proof! {
            assert(condemned.of_last() == last);
            assert(condemned.of_founder() == founder_of(last, evidence));
            assert(family_kept(evidence) is None);
            assert(evidence is FoundedHere ==> condemned.of_founder() == last);
        }
    }
}

/// FAMILY-END-4. A member that was born here and has not ended keeps the key, and so does one of which nobody can tell.
#[verus_spec(gone =>
    requires
        0 <= at@ < members@.len(), needs_key(members@[at@]) || unjudged(members@[at@]),
    ensures !gone,
)]
fn a_member_that_stands_or_cannot_be_judged_keeps_the_key(
    last: DatabaseId, founder: DatabaseId, window: ImportWindow, lower: Timestamp, upper: Timestamp, judged: Observed,
    members: &[MemberSeen], whole: bool, listed: ReadSince, at: Ghost<int>,
) -> bool {
    let others = OtherMember::judge(members, whole, listed);
    CondemnedFamily::decide(last, FamilyEvidence::Imported { founder, window, lower, upper, judged, others }).is_ok()
}

/// FAMILY-END-5. X and Y were imported from a lost region. The birth record of Y is lost, and Y lives on. X is dropped, spends its id
/// and lists the family after every image has ended. The key stays, because Y has a root.
#[verus_spec(gone => ensures !gone)]
fn the_key_stays_for_a_sibling_that_lost_its_birth_record(
    x: DatabaseId, founder: DatabaseId, window: ImportWindow, lower: Timestamp, upper: Timestamp, judged: Observed, listed: ReadSince,
) -> bool {
    let y = MemberSeen { spent: false, recorded: false, rooted: true, begun: true };
    let members = [y];
    proof! { assert(members@[0] == y); }
    let at: Ghost<int> = verus_exec_expr! { Ghost(0) };
    a_member_that_stands_or_cannot_be_judged_keeps_the_key(
        x, founder, window, lower, upper, judged, array_as_slice(&members), true, listed, at,
    )
}
