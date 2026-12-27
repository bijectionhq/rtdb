//! Composition laws for the decisions used by the production callers.

use crate::{adapter_read_w32_step, site_step};
use vstd::prelude::*;

verus! {

/// A database that lost its log is never told that only its images are gone.
proof fn a_lost_log_is_named_first(images: bool)
    ensures site_step::first_missing(false, images) == Some(site_step::Part::Log),
{
}

/// A page always asks for as many rows as it may return, and for one more while that number exists.
proof fn a_page_asks_past_its_limit(limit: usize)
    ensures
        limit <= adapter_read_w32_step::capped(limit + 1),
        limit < usize::MAX ==> limit < adapter_read_w32_step::capped(limit + 1),
{
}

}
