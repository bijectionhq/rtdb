//! Composition across read tokens, label scopes, ids, submissions, argument memory and table statistics.

use crate::{id_step, labels_step, stats_step, submit_step, tokens_step, values_step};
use vstd::prelude::*;

verus! {

/// M59. Reopening an issued turn preserves its owner, sequence and signed lapse.
fn ticket_round_trip(database: [u8; 16], sequence: u64, lapse: i64) {
    let wire = submit_step::ticket_fields(database, sequence, lapse);
    let opened = submit_step::open_ticket(Some(wire.0), wire.1, wire.2);
    assert(opened == if sequence > 0 { Some((database, sequence, lapse)) } else { None });
}

/// M59. Every accepted field tuple has one encoding, including a present zero lapse.
fn ticket_reencodes(database: Option<[u8; 16]>, sequence: u64, lapse: Option<i64>) {
    match submit_step::open_ticket(database, sequence, lapse) {
        Some((id, order, at)) => {
            let wire = submit_step::ticket_fields(id, order, at);
            assert((Some(wire.0), wire.1, wire.2) == (database, sequence, lapse));
            assert(order > 0);
        },
        None => assert(database is None || sequence == 0 || lapse is None),
    }
}

proof fn joined_payload_begins_with_its_domain(domain: Seq<u8>, body: Seq<u8>)
    ensures tokens_step::begins(domain + body, domain),
{
    assert((domain + body).take(domain.len() as int) =~= domain);
}

proof fn one_payload_stands_behind_a_domain(bytes: Seq<u8>, domain: Seq<u8>, first: Seq<u8>, second: Seq<u8>)
    requires bytes == domain + first, bytes == domain + second,
    ensures first == second,
{
    assert(first =~= bytes.skip(domain.len() as int));
    assert(second =~= bytes.skip(domain.len() as int));
}

proof fn scoped_page_names_no_database(first: [u8; 16], second: [u8; 16], namespace: [u8; 16])
    ensures tokens_step::identity(first, Some(namespace)) == tokens_step::identity(second, Some(namespace)),
{
}

proof fn readers_of_two_kinds_have_two_tags(everything: bool, scoped: bool, other_everything: bool, other_scoped: bool)
    requires
        !(everything && scoped), !(other_everything && other_scoped),
        labels_step::tag(everything, scoped) == labels_step::tag(other_everything, other_scoped),
    ensures everything == other_everything, scoped == other_scoped,
{
}

proof fn two_spelled_parts_hold_one_mark(first: Seq<u8>, second: Seq<u8>, mark: u8)
    requires id_step::free_of(first, mark), id_step::free_of(second, mark),
    ensures id_step::sparse(first.push(mark) + second, mark),
{
    let whole = first.push(mark) + second;
    assert forall|i: int, j: int| 0 <= i < j < whole.len() && #[trigger] whole[i] == mark
        implies #[trigger] whole[j] != mark by {
        if i < first.len() {
            assert(whole[i] == first[i]);
        }
        if j < first.len() {
            assert(whole[j] == first[j]);
        } else if j > first.len() {
            assert(whole[j] == second[j - first.len() - 1]);
        }
    }
}

proof fn one_word_states_a_count(count: usize, most: int, first: Option<int>, second: Option<int>)
    requires submit_step::narrowed(count, most, first), submit_step::narrowed(count, most, second),
    ensures first == second,
{
}

proof fn vector_dimensions_fit_an_ordinal(count: usize, word: Option<int>)
    requires submit_step::narrowed(count, u16::MAX as int, word), word is Some,
    ensures submit_step::narrowed(count, u32::MAX as int, word),
{
}

proof fn budget_counts_agree(first: Option<usize>, second: Option<usize>, total: int)
    requires values_step::counted(first, total), values_step::counted(second, total),
    ensures first == second,
{
}

proof fn row_that_goes_leaves_the_total_of_before(total: u64, by: u64)
    requires total + by <= u64::MAX,
    ensures stats_step::lowered(stats_step::raised(total, by) as u64, by) == total,
{
}

proof fn estimate_of_a_filled_table_is_a_key_count(estimate: u64, live_rows: u64)
    requires live_rows > 0,
    ensures 1 <= stats_step::bounded(estimate, live_rows) <= live_rows,
{
}

fn sized_key_fits_a_wrapped_one(length: usize, most: usize) {
    let sized = submit_step::key_sized(length, most);
    let wrapped = tokens_step::wrapped_fits(length, most);
    let payload = tokens_step::payload_fits(length, most);
    assert(sized == wrapped);
    assert(sized ==> payload);
}

fn restricted_reader_asks_for_labels_or_sees_nothing(everything: bool, scoped: bool, governed: bool)
    requires !(everything && scoped),
{
    let restricts = labels_step::restricts(everything, governed);
    let wants = labels_step::wants_label(scoped, governed);
    let hides = labels_step::hides(everything, scoped, governed);
    assert(restricts == (wants || hides));
    assert(!(wants && hides));
}

fn only_label_scopes_have_no_kept_digest(everything: bool, scoped: bool) {
    let tag = labels_step::reader_tag(everything, scoped);
    let slot = labels_step::kept_slot(tag);
    assert(slot is None <==> scoped);
}

fn names_of_a_table_cost_the_same_in_any_order(bytes: usize, schema: usize, table: usize) {
    let first = values_step::table_bytes(bytes, schema, table);
    let second = values_step::table_bytes(bytes, table, schema);
    assert(first == second);
}

fn list_with_room_keeps_its_capacity(capacity: usize, held: usize, needed: usize)
    requires held <= needed,
{
    let more = values_step::shortfall(capacity, held, needed);
    let after = values_step::capacity_after(needed, capacity);
    assert(more is None ==> after == capacity);
}

fn first_row_of_a_key_is_its_last() {
    let count = stats_step::added(0, 1);
    let left = stats_step::left_after(count);
    assert(left is None);
}

fn disclosed_tables_are_unrestricted(everything: bool, governed: bool, in_scope: bool) {
    let disclosed = stats_step::disclosed(true, governed, in_scope);
    let restricts = labels_step::restricts(everything, governed);
    assert(disclosed ==> !restricts);
}

} // verus!
