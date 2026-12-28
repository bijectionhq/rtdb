//! Composition across read tokens, label scopes, ids, submissions and argument memory.

use crate::{id_step, submit_step, tokens_step, values_step};
use vstd::prelude::*;

verus! {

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

} // verus!
