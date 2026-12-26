//! Composition of the request bindings, page decisions and publication boundaries.

use crate::{capabilities_step, cold_erasure_step, definitions_step, read_only_step, sent_rows_step};
use vstd::prelude::*;

verus! {

proof fn the_validator_does_not_redirect_the_head(key: Seq<u8>, first: Option<u64>, next: Option<u64>)
    ensures
        read_only_step::conditional(key, first).0 == read_only_step::conditional(key, next).0,
        read_only_step::conditional(key, first) == read_only_step::conditional(key, next) ==> first == next,
{
}

proof fn the_signing_domain_and_message_are_bound(a: u8, b: u8, left: Seq<u8>, right: Seq<u8>)
    requires read_only_step::signature(a, left) == read_only_step::signature(b, right),
    ensures a == b, left == right,
{
}

proof fn an_absent_erase_or_archive_has_no_candidate(archive: Option<u64>, latest: Option<u64>)
    requires archive is None || latest is None,
    ensures cold_erasure_step::bound(archive, latest) is None,
{
}

proof fn a_named_manifest_must_still_lag(settled: u64, latest: u64, key: Seq<u8>)
    ensures cold_erasure_step::selected(settled < latest, cold_erasure_step::same_key(key, key))
        == (settled < latest),
{
}

proof fn a_different_key_length_precludes_publication(old: Seq<u8>, asked: Seq<u8>, lagging: bool)
    requires old.len() != asked.len(),
    ensures !cold_erasure_step::selected(lagging, cold_erasure_step::same_key(old, asked)),
{
}

proof fn registration_skips_the_drop_lookup(at: u64, definition: u64, through: u64)
    ensures definitions_step::absent_at(definitions_step::record(at, definition).1, through) is None,
{
}

proof fn a_drop_is_consulted_at_the_selected_page_end(through: u64)
    ensures definitions_step::absent_at(None::<u64>, through) == Some(through),
{
}

proof fn advertised_waits_are_monotone(early: u128, late: u128)
    requires early <= late,
    ensures capabilities_step::wait_bound(early) <= capabilities_step::wait_bound(late),
{
}

proof fn replay_stops_at_the_batch_boundary(row: usize, count: usize)
    requires row < count,
    ensures
        sent_rows_step::position(row as int, count) == Some(row),
        (sent_rows_step::position(row as int + 1, count) is None) == (row as int + 1 == count),
{
}

proof fn a_missing_or_bottom_column_cannot_contribute(bottom: bool, present: bool)
    requires bottom || !present,
    ensures !sent_rows_step::contributes(bottom, present),
{
}

}
