use vstd::prelude::*;

use crate::acknowledge_step::{may_acknowledge, Event, Reach};

verus! {

/// An acknowledgement stays between the last one and what the feed delivered.
pub fn an_acknowledgement_stays_in_delivered_coverage(
    position: u64, event: Event, splits: bool, last: u64, from_last: Reach, delivered: u64, from_delivered: Reach,
) {
    let out = may_acknowledge(position, event, splits, last, from_last, delivered, from_delivered);
    assert(out ==> last <= position && position <= delivered);
}

/// While the feed has delivered a part of a commit, the whole commit is not acknowledged.
pub fn a_part_delivered_does_not_release_its_commit(position: u64, splits: bool, last: u64, from_last: Reach) {
    let out = may_acknowledge(position, Event::None, splits, last, from_last, position, Reach::Part);
    assert(!out);
}

/// A feed that delivers whole commits takes no cursor inside one.
pub fn a_feed_of_whole_commits_takes_no_event(
    position: u64, key_is_digest: bool, last: u64, from_last: Reach, delivered: u64, from_delivered: Reach,
) {
    let out = may_acknowledge(position, Event::Named { key_is_digest }, false, last, from_last, delivered, from_delivered);
    assert(!out);
}

}
