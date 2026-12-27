//! Composition laws for the decisions used by the production callers.

use crate::{adapter_read_w32_step, decisions_w32_step, replay_w32_step, site_step};
use vstd::prelude::*;

verus! {

/// A database that lost its log is never told that only its images are gone.
proof fn a_lost_log_is_named_first(images: bool)
    ensures site_step::first_missing(false, images) == Some(site_step::Part::Log),
{
}



/// A clock that may be further behind never gets the smaller bound.
proof fn a_wider_bound_stays_wider(behind: u64, more: u64)
    requires behind <= more,
    ensures decisions_w32_step::signed(behind) <= decisions_w32_step::signed(more),
{
}

/// A page always asks for as many rows as it may return, and for one more while that number exists.
proof fn a_page_asks_past_its_limit(limit: usize)
    ensures
        limit <= adapter_read_w32_step::capped(limit + 1),
        limit < usize::MAX ==> limit < adapter_read_w32_step::capped(limit + 1),
{
}

/// No operation of a submission speaks for a table of the system.
proof fn a_system_table_ignores_what_is_asked(attachment: bool, one: bool, other: bool)
    ensures replay_w32_step::delete_ground(true, attachment, one) == replay_w32_step::delete_ground(true, attachment, other),
{
}

}
