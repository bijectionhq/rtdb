//! Composition laws for the decisions of keeper trees, live nominations and costed seeks.

use crate::{read_w30_step as read, reader_w30_step as reader};
use vstd::prelude::*;

verus! {




/// An id that became a candidate does not become one again.
proof fn an_id_is_nominated_once(selected: bool, held: bool)
    requires reader::nominated(selected, held),
    ensures !reader::nominated(selected, true),
{
}

/// The bytes of two charges in a row are the bytes of both.
proof fn charges_add_up(before: u64, between: u64, after: u64)
    requires before <= between <= after,
    ensures read::grown(before, between) + read::grown(between, after) == read::grown(before, after),
{
}

}
