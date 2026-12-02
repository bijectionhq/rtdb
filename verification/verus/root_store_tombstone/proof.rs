#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/branches/store/effect_key.rs"]
mod effect_key;
#[path = "../../../rust/crates/index/src/branches/store/replayed_row.rs"]
mod replayed_row;
#[path = "../../../rust/crates/index/src/branches/winner.rs"]
mod winner;
#[path = "../../../rust/crates/tx/src/transact/publication.rs"]
mod publication;

use replayed_row::Row;
use vstd::prelude::*;

verus! {

spec fn same_contents(expected: Row, selected: Row) -> bool {
    expected.key@ == selected.key@
        && expected.incarnation@ == selected.incarnation@
        && expected.written == selected.written && expected.system_time == selected.system_time
        && match (expected.value, selected.value) {
            (None, None) => true,
            (Some(expected), Some(selected)) => expected@ == selected@,
            _ => false,
        }
}

fn root_tombstone_requires_readback(
    branch: &str, schema: &str, table: &str, key: Option<&[u8]>,
    written: bool, covers_order_clock: bool,
) -> (required: bool)
    ensures required == (branch@ == "main"@ && schema@ == "store"@ && table@ == "entries"@
        && key is Some && written && covers_order_clock),
{
    let selected = effect_key::select(effect_key::StoreEffectScope::Write(branch), "main",
        schema, table, key);
    selected.is_some() && replayed_row::requires_check(written, covers_order_clock, None)
}

fn publish_selected_row<'a>(receipt: u64, expected: Row<'a>, selected: Option<Row<'a>>)
    -> (published: bool)
    ensures published == (selected matches Some(row) && same_contents(expected, row)),
{
    let effects = vec![expected];
    proof { assert(effects@ =~= seq![expected]); }
    let observe = |effects: &Vec<Row<'a>>| -> (copied: Vec<Row<'a>>)
        ensures copied@ == effects@,
    {
        let copied = effects.clone();
        assert(copied@ =~= effects@);
        copied
    };
    let apply = |_receipt: &u64, effects: Vec<Row<'a>>| -> (out: Result<(), ()>)
        requires effects@ =~= seq![expected],
        ensures out.is_ok() == (selected matches Some(row) && same_contents(expected, row)),
    {
        if replayed_row::same_row(effects[0], selected) {
            Ok(())
        } else {
            Err(())
        }
    };
    publication::publish(receipt, effects, observe, apply).is_ok()
}

fn chosen_event_survives_write_selection<T>(generation: u64, at: i64, row: T, previous: T)
    -> (selected: Option<T>)
    requires at < i64::MAX,
    ensures selected == Some(row),
{
    let entry = winner::event_candidate(generation, true, at, i64::MAX, row);
    let older = winner::event_candidate(generation, true, at, i64::MAX, previous);
    let events = vec![entry, older];
    proof { assert(events@ =~= seq![entry, older]); }
    match winner::first_at(events.into_iter(), generation, at) {
        winner::Winner::Visible(found) => Some(found),
        _ => None,
    }
}

fn ordered_delete_publishes_only_the_exact_tombstone() {
    let key = [0u8, 24, 0];
    let wrong_key = [0u8, 25, 0];
    let empty: [u8; 0] = [];
    let required = root_tombstone_requires_readback("main", "store", "entries", Some(&key), true, true);
    let foreign = root_tombstone_requires_readback("branch", "store", "entries", Some(&key), true, true);
    assert(required && !foreign);

    let expected = Row { key: &key, value: None, incarnation: [7; 16], written: 23, system_time: 60 };
    let previous = Row { value: Some(&empty), written: 22, system_time: 59, ..expected };
    let selected = chosen_event_survives_write_selection(4, 60, expected, previous);
    let exact = publish_selected_row(23, expected, selected);
    let missing = publish_selected_row(23, expected, None);
    let old = publish_selected_row(23, expected, Some(Row { written: 22, ..expected }));
    let wrong_time = publish_selected_row(23, expected, Some(Row { system_time: 61, ..expected }));
    let unrelated = publish_selected_row(23, expected, Some(Row { key: &wrong_key, ..expected }));
    let empty_live = publish_selected_row(23, expected, Some(Row { value: Some(&empty), ..expected }));
    assert(exact && !missing && !old && !wrong_time && !unrelated && !empty_live);
}

} // verus!

fn main() {}
