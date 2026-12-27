use crate::{coord::Version, enrolled::Enrolled, lawful_keys::UuidKey};
use vstd::prelude::*;

verus! {

// LAW: an interest sees just the frames after its enrollment, and one that nobody listed sees every frame.
fn an_interest_sees_only_what_follows_its_enrollment(id: UuidKey, at: Version, other: UuidKey, frame: Version) {
    let mut enrolled = Enrolled::none();
    enrolled.note(id, at);
    let hidden = enrolled.precedes(&other, frame);
    assert(hidden == (other == id && frame.0 <= at.0));
}

// LAW: a second enrollment does not move the first.
fn an_enrollment_moves_no_other(first: UuidKey, at: Version, second: UuidKey, later: Version, frame: Version)
    requires first != second,
{
    let mut enrolled = Enrolled::none();
    enrolled.note(first, at);
    enrolled.note(second, later);
    let hidden = enrolled.precedes(&first, frame);
    assert(hidden == (frame.0 <= at.0));
}

}
