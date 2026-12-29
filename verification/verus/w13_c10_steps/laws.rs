//! Composition laws for the decisions used by the production callers.
use crate::{change_feed_step as feed, image_step as image, native_step as native,
    pool_watch_step as watch, rows_step as rows, topology_step as topology};
use vstd::prelude::*;

verus! {

/// Only a local, unordered submission can consume the admitted byte charge.
fn data_writer_admission(
    bytes: Option<usize>, named: [u8; 16], writer: [u8; 16],
    versions: bool, quorum: bool,
) {
    let ordered = native::ordered_frame(versions, quorum);
    let route = native::data_frame(bytes, ordered, named, writer);
    assert((route is Decode) <==> (bytes is Some && named == writer
        && !versions && !quorum));
    assert(route matches native::DataFrame::Decode(charge) ==> bytes == Some(charge));
    assert(bytes is None ==> route is EnvelopeExceeded);
    assert(bytes is Some && (versions || quorum) ==> route is RequiresOrder);
}

/// A receipt validates only for this database and log.
fn validation_names_both_owners(
    requested: [u8; 16], basis: [u8; 16], log: [u8; 32], head: [u8; 32],
) {
    let evidence = native::receipt(requested, basis, Some(head));
    if let Some(at) = evidence {
        let answer = native::validates(log, at);
        assert(answer <==> requested == basis && log == head);
    } else {
        assert(requested != basis);
    }
}

/// A premise still live at the judged time cannot immediately trigger another keeper round.
fn stable_witness_rechecks_in_the_future(cut: i64, wall: i64, lower: i64, premise: i64) {
    let judged = feed::witness_stamp(cut, lower);
    let wake = feed::translated_wake(wall, premise, lower);
    let due = feed::witness_due(Some(wake), wall);
    assert(wall < i64::MAX && judged < premise ==> !due);
    assert(lower == premise ==> wake == wall && due);
}

fn silence_defers_a_due_witness(wall: i64, premise: i64, prior: i64, delay: u32)
    requires wall < i64::MAX, delay > 0,
{
    let wake = feed::fallback_wake(wall, premise, Some((premise, prior)), Some(delay));
    let due = feed::witness_due(Some(wake), wall);
    assert(!due);
    assert(prior > wall ==> wake == prior);
}

/// A spill strictly reduces the read without admitting the first deferred item.
fn retry_bounds(index: usize, limit: usize) {
    let retry = watch::retry_limit(index, limit);
    if let Some(smaller) = retry {
        assert(0 < smaller && smaller == index && smaller < limit);
        let again = watch::retry_limit(index, smaller);
        assert(again is None);
    }
}

/// A commit beyond the start and the cursor is still ahead if either the recorded head or a seal covers it.
pub(crate) fn a_missing_commit_remains_ahead(
    start: u64, cursor: Option<u64>, recorded: u64, seal: Option<u64>, commit: u64,
)
    requires
        start < commit,
        cursor matches Some(held) ==> held < commit,
        commit <= recorded || (seal is Some && commit <= seal->0),
{
    let held = watch::head_progress(start, cursor);
    let now = watch::head_progress(recorded, seal);
    assert(held < commit <= now);
}

pub(crate) fn a_new_end_is_visible_without_an_id_request(version: u64)
    requires version > 0,
{
    let fallback = watch::unheld_version(false, true, version);
    let unseen = watch::held_version(None, fallback);
    let seen = watch::held_version(Some(version), fallback);
    assert(unseen < version && seen == version);
}

proof fn oversize_item_is_attributed(length: usize, limit: usize, first: u64)
    requires length > limit,
    ensures
        !watch::fits(length, limit),
        watch::failure(Some(first)) == watch::TransportFailure::Item(first),
        watch::failure(None::<u64>) is Internal,
{}

proof fn a_foreign_pool_is_refused()
    ensures !feed::accepts_pool(Some(false)), feed::accepts_pool(Some(true)),
{}

proof fn opening_requires_a_position(at: u64)
    ensures
        feed::plan(true, None::<u64>) is Incomplete,
        feed::plan(true, Some(at)) == feed::SealPlan::Inspect(at),
        feed::opens(at) <==> at > 0,
        feed::plan(false, Some(at)) is Skip,
{}

proof fn unordered_submit_has_no_control_inputs(versions: bool, quorum: bool)
    requires !native::frame_control(versions, quorum),
    ensures !versions && !quorum,
{}

proof fn read_provenance_agrees(origin: u64, named: bool, present: bool)
    requires
        rows::admits_database(origin, named),
        !rows::staged_timestamp(origin, present),
        !rows::missing_timestamp(origin, present),
    ensures
        present <==> origin > 0,
        named ==> present,
{}

proof fn earlier_duplicate_is_a_distinct_candidate(a: usize, b: usize, left_area: bool, right_area: bool)
    requires topology::earlier(left_area, right_area, a, b),
    ensures
        topology::eligible(a, b, false),
        !topology::eligible(a, b, true),
        !topology::earlier(right_area, left_area, b, a),
{}

proof fn suffix_round_trip(nil: bool, count: usize, finished: bool)
    ensures image::canonical(finished, image::valid_extent(nil, count))
        <==> (finished && !nil && count >= 1),
{}

} // verus!
