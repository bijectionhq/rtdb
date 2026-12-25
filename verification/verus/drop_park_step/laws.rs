//! A Drop never ends a head from `Hot` over a writer that can still park it.
use crate::drop_park_step::{AfterFailedPark, OrderedScope, after_failed_park, ordered_scope};
use vstd::prelude::*;

verus! {

/// A writer that this node holds and that can park on a retry is never ended.
fn a_writer_that_can_park_is_not_ended(ends_from_hot: bool, elsewhere: bool) {
    let step = after_failed_park(true, false, ends_from_hot, elsewhere);
    assert(step is Refuse);
}

/// A writer on another node is ended only once it is proved gone.
fn a_writer_elsewhere_is_proved_gone_first(held: bool, lasting: bool, ends_from_hot: bool) {
    let step = after_failed_park(held, lasting, ends_from_hot, true);
    assert(!(step is EndFromHot));
}

/// An order that does not name the quarantine that stands ends no database under it.
fn a_quarantine_is_ended_only_by_its_name(named: bool) {
    let scope = ordered_scope(false, true, named, false);
    assert(scope is Unnamed);
}

}
