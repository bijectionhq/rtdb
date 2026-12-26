//! Composition across the production transitions.

use crate::admission_step::{mark, unread, Pending};
use crate::cell_bound_step::{bound, wide};
use crate::document_step::{route, updated, Plan};
use crate::keeper_probes_step::{parts, selected, Selection};
use crate::kernel_step::{owed_of, Disposal, FamilyReaders, OwedFacts};
use crate::removal_pace_step::{complete, retained};
use crate::server_step::{following, response, Event, Shutdown, Turn};
use vstd::prelude::*;

verus! {

proof fn cancellation_closes_on_both_sides_of_the_drain()
    ensures
        response(Event::Cancelled) == Turn::Stop,
        following(Shutdown::Close) == Some(Shutdown::Drain),
        following(Shutdown::Drain) == Some(Shutdown::CloseAgain),
        following(Shutdown::CloseAgain) == Some(Shutdown::Report),
        following(Shutdown::Report) is None,
{
}

proof fn patterns_take_precedence_at_scalar_width<T>(table: T)
    ensures
        route(Some(table), 1) == Plan::Patterns(table),
        route::<T>(None, 1) == Plan::Single,
{
}

proof fn scalar_tally_agrees_with_the_active_inline_slot(count: u32, operand: Option<usize>)
    ensures
        updated(count, operand) == if crate::tally_step::selected(1, operand) is Some {
            crate::score_step::counted(count) as u32
        } else { count },
{
    match operand { Some(_) => {}, None => {} }
}

proof fn a_local_peer_never_consumes_the_last_skip()
    ensures
        selected(1, true) == Selection::Skip(1),
        selected(1, false) == Selection::Skip(0),
        selected(0, true) == Selection::Skip(0),
        selected(0, false) == Selection::Ask,
{
}

proof fn the_roll_age_loses_no_milliseconds(ms: u64)
    ensures
        parts(ms).0 * 1_000_000_000 + parts(ms).1 == ms * 1_000_000,
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(ms as int, 1000);
    vstd::arithmetic::div_mod::lemma_mod_pos_bound(ms as int, 1000);
}

proof fn adjacent_places_share_one_bound(place: u32)
    requires place < u32::MAX,
    ensures bound(place, 0x1_0000_0000) == bound((place + 1) as u32, 0),
{
}

proof fn only_the_last_place_can_reach_the_top(place: u32, coordinate: u64)
    requires coordinate <= 0x1_0000_0000,
    ensures bound(place, coordinate) == wide(None) <==> (place == u32::MAX && coordinate == 0x1_0000_0000),
{
}

proof fn a_short_sample_needs_time_and_expires_on_idle(bytes: u64, threshold: u64, rate: u64)
    requires bytes < threshold,
    ensures
        !complete(bytes, threshold, true, false),
        complete(bytes, threshold, false, true),
        retained(Some(rate), bytes < threshold, true) == (None, false),
        retained(Some(rate), bytes < threshold, false) == (Some(rate), true),
{
}

proof fn a_full_sample_survives_idle(bytes: u64, threshold: u64, rate: u64)
    requires bytes >= threshold,
    ensures
        complete(bytes, threshold, true, false),
        retained(Some(rate), bytes < threshold, true) == (Some(rate), false),
{
}

proof fn recording_for_living_readers_unlocks_closure(database: u128, recorded: bool)
    ensures
        mark(database, owed_of(OwedFacts {
            readers: FamilyReaders::Living, masked: true, published: false,
            opened_clear: false, impossible: true, recorded,
        })) == if recorded { Ok(database) } else { Err(Pending::Record) },
{
}

proof fn a_deferred_disposal_preserves_its_hold<D, H, S>(database: D, hold: H)
    ensures
        unread::<D, H, S>(database, Disposal::AwaitHeld(hold)) == Err(Disposal::AwaitHeld(hold)),
        unread::<D, H, S>(database, Disposal::RecordUnread) == Ok(database),
{
}

}
