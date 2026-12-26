//! Composition laws for the decisions used by the six production callers.

use crate::{
    cell_step as cell, family_subjects_step as family, logkeeper_logs_step as logs, template_step as template,
    unit_step as unit, uri_step as uri,
};
use vstd::prelude::*;

verus! {

fn a_cut_needs_one_opening_at_or_above_its_floor(first: Option<u64>, repeated: bool, version: u64) {
    match cell::opening(first, repeated) {
        cell::Opening::Absent => assert(first is None),
        cell::Opening::Repeated => assert(repeated && first is Some),
        cell::Opening::Unique(floor) => {
            let retained = cell::cut_retained(version, floor);
            assert(!repeated && first == Some(floor));
            assert(retained <==> floor <= version);
        }
    }
}

/// What `escape_digits` writes, `escaped_byte` reads back.
proof fn an_escaped_byte_reads_back(byte: u8, high: u8, low: u8)
    requires
        high == uri::hex_letter(byte as int / 16),
        low == uri::hex_letter(byte as int % 16),
    ensures
        uri::hexadecimal(high) && uri::hexadecimal(low),
        uri::hex_weight(high) * 16 + uri::hex_weight(low) == byte,
{
}

/// The hexadecimal letters that the form folds together stand for one digit.
proof fn a_folded_escape_keeps_its_byte(digit: u8, raised: u8)
    requires uri::hexadecimal(digit), raised == uri::raised(digit),
    ensures uri::hexadecimal(raised), uri::hex_weight(raised) == uri::hex_weight(digit),
{
}

/// Whatever a user name or a registry admits, a server authority admits too, so its scan never stops before theirs.
proof fn a_server_authority_admits_its_parts(byte: u8)
    ensures
        uri::admitted(byte, uri::Component::User) ==> uri::admitted(byte, uri::Component::Registry),
        uri::admitted(byte, uri::Component::Registry) ==> uri::admitted(byte, uri::Component::Server),
        uri::admitted(byte, uri::Component::Path) ==> uri::admitted(byte, uri::Component::Uric),
{
}

/// An admitted offset stays within the day that a calendar library accepts, and its clock gives its parts back.
proof fn an_admitted_offset_is_written_as_it_was_read(east: bool, hours: i32, minutes: i32, offset: i32)
    requires
        0 <= hours <= 18, 0 <= minutes < 60,
        offset == template::seconds_east(east, hours, minutes),
    ensures
        -86400 < offset < 86400,
        template::distance(offset) / 3600 == hours,
        template::distance(offset) % 3600 / 60 == minutes,
{
    assert(template::distance(offset) == hours * 3600 + minutes * 60);
}

/// A certificate at the whole prefix of its Cell is never admitted, whatever else holds of it.
proof fn a_whole_prefix_grants_no_database(place: cell::Place)
    requires place.whole,
    ensures !cell::admits_place(place),
{
}

/// The bucket of a new image lies in no past of its commit, so a pass that ended by `now` certifies a settled cut.
proof fn a_new_image_is_settled(census: i64, recorded: i64, now: i64)
    requires census <= now, recorded <= now,
    ensures recorded <= cell::later(census, recorded) <= now,
{
}

/// A loss that is recorded once is not admitted again with the same end of its grant.
proof fn a_recorded_loss_is_admitted_once(expires: i64)
    ensures
        cell::open_loss(None::<(bool, i64)>, expires),
        !cell::open_loss(Some((true, expires)), expires),
        !cell::open_loss(Some((false, expires)), expires),
{
}

/// A range within the plaintext keeps its length and its order behind the locator.
proof fn a_stored_range_keeps_its_place(start: u64, end: u64, length: u64, locator: u64)
    requires unit::within(start, end, length),
    ensures
        unit::stored(start, locator) >= locator,
        unit::stored(start, locator) <= unit::stored(end, locator) <= unit::stored(length, locator),
{
}

/// Two owners that report a source in either order leave one delivery vector.
proof fn delivery_joins_in_any_order(held: Option<u64>, first: u64, second: u64)
    ensures
        logs::newest(Some(logs::newest(held, first)), second) == logs::newest(Some(logs::newest(held, second)), first),
        logs::newest(Some(logs::newest(held, first)), first) == logs::newest(held, first),
{
    match held {
        Some(_) => {},
        None => {},
    }
}

/// A page never spends more than its scan was given, nor more than one page may.
proof fn a_page_stays_within_both_budgets(asked: u32, most: u32)
    ensures
        family::least(asked as int, most as int) <= asked,
        family::least(asked as int, most as int) <= most,
        asked > 0 && most > 0 ==> family::least(asked as int, most as int) > 0,
{
}

} // verus!
