//! Composition laws for the decisions used by the production callers.
use crate::{change_feed_step as feed, image_step as image, native_step as native,
    pool_watch_step as watch, rows_step as rows, topology_step as topology};
use vstd::prelude::*;

verus! {

/// Epochs and quorum take precedence for every shape of a staged part.
fn publication_route<T: Copy>(epochs: bool, quorum: bool, edits: T) {
    let ordered = native::ordered_frame(false, false, epochs, quorum);
    let plain = native::publication_body::<T>(epochs, quorum, None);
    let guarded = native::publication_body(epochs, quorum, Some((true, edits)));
    let continuation = native::publication_body(epochs, quorum, Some((false, edits)));
    assert(plain == guarded);
    assert(plain is None <==> ordered);
    assert(continuation is None <==> ordered);
    assert(!ordered ==> guarded == Some(native::PublicationBody::Transaction));
    assert(!ordered ==> continuation == Some(native::PublicationBody::Continuation(edits)));
}

/// Choosing either arm preserves the original lineage, even when only the other arm writes.
fn fence_lineage_covers_both_arms<T: Copy>(name: Option<T>, primary: bool, second: bool) {
    let forward = native::write_lineage(name, primary, second);
    let swapped = native::write_lineage(name, second, primary);
    assert(forward == swapped);
    assert(forward is Mismatch <==> ((name is Some) != (primary || second)));
    assert(forward matches native::WriteLineage::Fenced(held) ==> name == Some(held));
}

/// Only a local, unordered submission can consume the admitted byte charge.
fn data_writer_admission(
    bytes: Option<usize>, named: [u8; 16], writer: [u8; 16], tag: bool, lease: bool,
    epochs: bool, quorum: bool, fences: bool, custody: bool,
) {
    let ordered = native::ordered_frame(tag, lease, epochs, quorum);
    let route = native::data_frame(bytes, ordered, named, writer);
    let control = native::ordered_transaction(fences, custody);
    assert((route is Decode && !control) <==> (bytes is Some && named == writer
        && !tag && !lease && !epochs && !quorum && !fences && !custody));
    assert(route matches native::DataFrame::Decode(charge) ==> bytes == Some(charge));
    assert(bytes is None ==> route is EnvelopeExceeded);
    assert(bytes is Some && (tag || lease || epochs || quorum) ==> route is RequiresOrder);
}

/// A fence no-op carries the original fence list, and only from this database and log.
fn validation_names_both_owners(
    requested: [u8; 16], basis: [u8; 16], log: [u8; 32], head: [u8; 32], fences: Option<u64>,
) {
    let evidence = native::receipt(requested, basis, Some((head, fences)));
    if let Some((at, carried)) = evidence {
        let answer = native::validation(log, at, carried);
        assert(!(answer is WrongLog) <==> requested == basis && log == head);
        assert(answer matches native::Validation::FenceNoop(list) ==> fences == Some(list));
        assert(answer is Validated ==> fences is None);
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

/// A resumed head can advance only past the writer that owns the matching cut.
fn resumed_writer_bound(cell: bool, pool: bool, scope: bool, cut: bool, writer: u64, version: u64, next: u64) {
    let bound = watch::cursor_scope(cell, pool, scope, cut, writer, version);
    let advances = watch::head_advances(Some(version), next);
    assert(bound && advances ==> cell && pool && scope && cut && 0 < writer <= version < next);
    assert(bound && writer == u64::MAX ==> !advances);
}

/// A prior time never moves to a new cut, even when a loss permits rollback.
fn cursor_stamp(old: u64, at: u64, time: i64, lost: bool) {
    let update = watch::head_cut(Some((old, Some(time))), at, None, lost);
    assert((update is Keep) <==> (at < old && !lost));
    assert((update == watch::HeadCut::Replace(Some(time))) <==> (at == old));
}

/// Only quorum evidence can advance a repeated seal. An ordinary advance cannot pass either signed bound.
fn seal_progress(old: u64, base: u64, commit: u64, last: u64, quorum: u64) {
    let duplicate = watch::seal_cut(false, None, commit, last, base, Some(old));
    let refreshed = watch::seal_cut(false, Some(quorum), commit, last, base, Some(old));
    let signed = watch::seal_cut(true, None, commit, last, base, Some(old));
    assert(duplicate is None);
    assert((refreshed == Some(quorum)) <==> (quorum >= base && quorum > old));
    assert(signed matches Some(at) ==> at >= base && at > old && at <= commit && at <= last);
}

/// The count is checked before constructing the successor list.
fn split_roster(count: usize, limit: usize, parent: bool, distinct: usize) {
    let fits = watch::split_extent(count, limit);
    let children = watch::split_children(parent, distinct, count);
    assert((fits && children) <==> (0 < distinct <= limit && distinct == count && !parent));
}

/// M59 for terminal segment framing, with the authenticated payloads left opaque.
fn terminal_round_trip<G: Copy, B: Copy>(last: Option<G>, held: Option<B>) {
    match watch::terminal_form(last, held) {
        watch::TerminalFrame::Orphan => assert(last is None && held is Some),
        watch::TerminalFrame::Absent => assert(last is None && held is None),
        watch::TerminalFrame::Covering(genesis) => {
            let opened = watch::open_terminal(false, genesis, None::<B>);
            assert(last == Some(genesis) && opened == Some((genesis, held)));
        },
        watch::TerminalFrame::Exact(genesis, batch) => {
            let opened = watch::open_terminal(true, genesis, Some(batch));
            assert(last == Some(genesis) && opened == Some((genesis, held)));
        },
    }
}

fn terminal_reencodes<G: Copy, B: Copy>(exact: bool, genesis: G, seal: Option<B>) {
    match watch::open_terminal(exact, genesis, seal) {
        None => assert(exact != (seal is Some)),
        Some((last, held)) => {
            let form = watch::terminal_form(Some(last), held);
            match form {
                watch::TerminalFrame::Covering(g) => assert(!exact && g == genesis && seal is None),
                watch::TerminalFrame::Exact(g, b) => assert(exact && g == genesis && seal == Some(b)),
                _ => assert(false),
            }
        },
    }
}

/// A spill strictly reduces the read without admitting the first deferred item.
fn replay_bounds(index: usize, limit: usize, gap: Option<u64>, more: bool) {
    let retry = watch::retry_limit(index, limit);
    if let Some(smaller) = retry {
        assert(0 < smaller && smaller == index && smaller < limit);
        let again = watch::retry_limit(index, smaller);
        assert(again is None);
    }
    let end = watch::replay_end(gap, more);
    assert((end == Ok(watch::ReplayEnd::Complete)) <==> (gap is None && !more));
    assert((end == Ok(watch::ReplayEnd::Continue)) <==> (gap is None && more));
    assert(gap matches Some(lost) ==> end == Err(lost));
}

/// A final silent database stops the next probe even when the page still has room.
fn due_probes(used: usize, capacity: usize, budget: usize, silent: bool)
    requires used <= capacity, budget > 0,
{
    let left = watch::silence_left(1, silent, budget);
    let next = watch::due_limit(left, used, capacity);
    assert(next is None <==> silent);
    assert(next matches Some(room) ==> used + room == capacity);
    assert(!silent && used == capacity ==> next == Some(0usize));
}

/// A sweep never repairs a gap with an overdue observation or retries past an undelivered segment.
fn repair_requires_a_fresh_head_and_a_consumed_predecessor(
    overdue: bool, change: Option<u64>, cursor: Option<u64>, first: watch::Applied, rest: watch::Applied,
) {
    let observed = watch::observe_head(overdue, change, ());
    let previous = watch::predecessor(first, cursor);
    let retry = watch::retry_head(rest);
    assert((observed is Ok && change is Some && previous is Some && retry) <==>
        (!overdue && change is Some && cursor is Some && first is AwaitingPredecessor && rest is Consumed));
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

proof fn chain_cannot_inherit_or_cross_pools(length: usize)
    ensures
        !(feed::source(length, true) is Opener),
        (feed::source(length, true) is Chain) ==> !feed::accepts_pool(Some(false)),
        (feed::source(length, true) is Deny) <==> length == 0,
{}

proof fn opening_requires_a_position(at: u64)
    ensures
        feed::plan(true, None::<u64>) is Incomplete,
        feed::plan(true, Some(at)) == feed::SealPlan::Inspect(at),
        feed::opens(at) <==> at > 0,
        feed::plan(false, Some(at)) is Skip,
{}

proof fn unordered_submit_has_no_control_inputs(tag: bool, lease: bool, epochs: bool, quorum: bool, fences: bool, custody: bool)
    requires !native::frame_control(tag, lease, epochs, quorum), !native::transaction_control(fences, custody),
    ensures !tag && !lease && !epochs && !quorum && !fences && !custody,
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
