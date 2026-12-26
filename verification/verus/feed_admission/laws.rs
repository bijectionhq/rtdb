use vstd::prelude::*;

use crate::admission_step::{names_authority, registers, FeedForm, InterestKind};

verus! {

/// For any frame that can hold the base command, admission and the nested frame budget agree in both directions.
pub(crate) fn database_cursor_fits_exactly(
    frame: usize, id: usize, outer: usize, base: usize, inner: usize, delimiter: usize, cursor: usize,
)
    requires id as int + outer + base + inner + delimiter + delimiter <= frame,
{
    let room = crate::admission_step::cursor_room(frame, id, outer, base, inner, delimiter);
    let accepted = crate::admission_step::subscribes(16, true, cursor, room);
    assert(accepted == (id as int + outer + base + inner + delimiter + delimiter + cursor <= frame));
}

/// What a feed accepts from a reader that holds nothing, or for one owner, is rows and nothing that a held state judges.
pub(crate) fn a_limited_feed_takes_rows_alone(form: FeedForm, kind: InterestKind, live: bool)
    requires form.of_owner || form.holds_nothing, kind is KeyedRows || kind is Answer || kind is Unnamed,
{
    let out = registers(form, kind, live);
    assert(!out);
}

/// No registration takes the id of a live interest.
pub(crate) fn a_live_interest_keeps_its_id(form: FeedForm, kind: InterestKind) {
    let out = registers(form, kind, true);
    assert(!out);
}

/// Of a registration and a renewal of one handle exactly one is formed.
pub(crate) fn a_handle_is_registered_or_renewed(held: bool) {
    let registered = names_authority(held, false);
    let renewed = names_authority(held, true);
    assert(registered != renewed);
}

}
