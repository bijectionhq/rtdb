//! The interest index of the service, with the keys that it ships: no premise on a key is left.

use std::{cmp::Ordering, sync::Arc};

use crate::{
    byte_order_keys::byte_strings_are_ordered,
    comparison::same,
    held_keys::{By, Columns, RowId, Values, cell, descending, field, fields, row_ids_are_ordered, same_column, stand},
    id::Iid,
    interval_tree::{self, Ranked, flip},
    iid_order::iids_are_ordered,
    join_key::{OrderedKey, copies, in_order, key_order, key_order_under_is, parts_order_is, placed, under, value_order},
    key_laws::{keys_are_ordered, three_values, two_values, values_are_ordered},
    keyset::{a_chained_position, a_mirrored_position, between, shorter},
    model::{Row as Stored, Value},
    place_step as place,
    position::{Steps, beside, settled},
    posting_step::{
        Alike, Destinations, Found, Row, Shape, Table, asks, concerned, enlist, grouped, listed, meets, plain, premises, ranks_alike,
        reads, reads_alike, stands, told,
    },
};
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*, std_specs::btree::btree_map_inv};

verus! {

/// An omitted bound stays open. An unorderable bound makes the entire range ineligible.
fn range_keeps_both_bounds(lower: bool, upper: bool, left: Option<u64>, right: Option<u64>) {
    let after = place::range_end(lower, left);
    let through = place::range_end(upper, right);
    let range = place::range_ends(after, through);
    assert(range is None <==> (lower && left is None) || (upper && right is None));
    if let Some((lo, hi)) = range {
        assert(lo == if lower { left } else { None });
        assert(hi == if upper { right } else { None });
    }
}

/// Counting all destinations, including the default listing, no id selection can take five postings.
fn posting_budget_survives_fanout(destinations: usize) {
    let listings = place::listed(destinations);
    let ids = place::id_limit(destinations);
    proof {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(4, listings as int);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(4, listings as int);
        assert(listings * ids <= 4);
        assert(destinations == 0 ==> ids == 4);
    }
}

/// INTEREST-KEYS-1. The positions of rows serve as the bounds of a range under every order.
proof fn positions_are_bounds(by: By)
    ensures interval_tree::lawful::<OrderedKey, By>(by),
{
    let keys = under(descending(by@));
    values_are_ordered();
    assert(keys.ord == in_order().ord);
    assert forall|a: OrderedKey, b: OrderedKey| #[trigger] by.rank(a, b) == between(keys, a.parts(), b.parts()) by {
        key_order_under_is(descending(by@), a, b);
    }
    reveal(interval_tree::lawful);
    assert forall|a: OrderedKey, b: OrderedKey| #[trigger] by.rank(a, b) == flip(by.rank(b, a)) by {
        a_mirrored_position(keys, a.parts(), b.parts());
    }
    assert forall|a: OrderedKey, b: OrderedKey, c: OrderedKey|
        #[trigger] by.rank(a, b) != Ordering::Greater && #[trigger] by.rank(b, c) != Ordering::Greater implies
            by.rank(a, c) != Ordering::Greater
            && ((by.rank(a, c) == Ordering::Equal) == (by.rank(a, b) == Ordering::Equal && by.rank(b, c) == Ordering::Equal)) by {
        a_mirrored_position(keys, a.parts(), b.parts());
        a_mirrored_position(keys, b.parts(), c.parts());
        a_mirrored_position(keys, a.parts(), c.parts());
        a_chained_position(keys, c.parts(), b.parts(), a.parts());
    }
}

proof fn columns_group()
    ensures grouped::<Columns>(), grouped::<By>(),
{
    assert forall|a: Columns, b: Columns, c: Columns| #[trigger] a.alike(&b) && #[trigger] b.alike(&c) implies a.alike(&c) by {
        assert forall|i: int| 0 <= i < a@.len() implies (#[trigger] a@[i])@ == c@[i]@ by { assert(a@[i]@ == b@[i]@); }
    }
    assert forall|a: Columns, b: Columns| #[trigger] a.alike(&b) implies b.alike(&a) by {
        assert forall|i: int| 0 <= i < b@.len() implies (#[trigger] b@[i])@ == a@[i]@ by { assert(a@[i]@ == b@[i]@); }
    }
    assert forall|a: By, b: By, c: By| #[trigger] a.alike(&b) && #[trigger] b.alike(&c) implies a.alike(&c) by {
        assert forall|i: int| 0 <= i < a@.len() implies
            same_column((#[trigger] a@[i]).column, c@[i].column) && a@[i].descending == c@[i].descending by {
            assert(same_column(a@[i].column, b@[i].column));
            assert(same_column(b@[i].column, c@[i].column));
        }
    }
    assert forall|a: By, b: By| #[trigger] a.alike(&b) implies b.alike(&a) by {
        assert forall|i: int| 0 <= i < b@.len() implies
            same_column((#[trigger] b@[i]).column, a@[i].column) && b@[i].descending == a@[i].descending by {
            assert(same_column(a@[i].column, b@[i].column));
        }
    }
}

/// INTEREST-KEYS-2. Every key that the service files an interest or a witness under meets what the index asks of keys.
pub(crate) proof fn the_index_files_by_lawful_keys()
    ensures
        obeys_cmp::<Vec<u8>>(), obeys_cmp::<Iid>(), obeys_cmp::<RowId>(), obeys_cmp::<Values>(),
        plain::<Vec<u8>>(), plain::<Iid>(),
        premises::<RowId, Columns, Values, By, OrderedKey>(),
{
    broadcast use group_laws_cmp;
    byte_strings_are_ordered();
    iids_are_ordered();
    row_ids_are_ordered();
    keys_are_ordered();
    assert(obeys_cmp::<Arc<OrderedKey>>());
    columns_group();
    assert forall|a: By, b: By, x: OrderedKey, y: OrderedKey| a.alike(&b) implies #[trigger] a.rank(x, y) == #[trigger] b.rank(x, y) by {
        assert(descending(a@) =~= descending(b@));
    }
    assert forall|by: By| #[trigger] interval_tree::lawful::<OrderedKey, By>(by) by { positions_are_bounds(by); }
}

/// INTEREST-KEYS-3. A stored row reads alike under columns and orders that say the same.
pub(crate) proof fn a_row_reads_alike<'a>()
    ensures reads_alike::<Columns, Values, By, OrderedKey, &'a Stored>(),
{
    assert forall|row: &'a Stored, a: Columns, b: Columns, read: Option<Values>| #[trigger] a.alike(&b) && #[trigger] row.tells(a, read)
        implies row.tells(b, read) by {
        assert(fields(*row, a@) =~= fields(*row, b@)) by {
            assert forall|i: int| 0 <= i < a@.len() implies fields(*row, a@)[i] == fields(*row, b@)[i] by { assert(a@[i]@ == b@[i]@); }
        }
    }
    assert forall|row: &'a Stored, a: By, b: By, read: Option<OrderedKey>| #[trigger] a.alike(&b) && #[trigger] row.stands_at(a, read)
        implies row.stands_at(b, read) by {
        assert(stand(*row, a@) =~= stand(*row, b@)) by {
            assert forall|i: int| 0 <= i < a@.len() + 1 implies stand(*row, a@)[i] == stand(*row, b@)[i] by {
                if i < a@.len() { assert(same_column(a@[i].column, b@[i].column)); }
            }
        }
    }
}

/// A copy ties with whatever its value ties with.
proof fn a_copy_ties(asked: Value, held: Value, copy: Value)
    requires placed(held), copies(held, copy), value_order(asked, held) == Ordering::Equal,
    ensures value_order(asked, copy) == Ordering::Equal,
{
    two_values(held, held);
    assert(value_order(held, copy) == value_order(held, held));
    three_values(asked, held, copy);
}

proof fn equal_steps_settle(steps: Steps, len: int)
    requires forall|i: int| 0 <= i < len ==> (#[trigger] steps(i)).0 == Ordering::Equal,
    ensures settled(steps, len) == Ordering::Equal,
    decreases len,
{
    reveal(settled);
    if len > 0 {
        equal_steps_settle(steps, len - 1);
        assert(steps(len - 1).0 == Ordering::Equal);
    }
}

/// INTEREST-KEYS-4. An interest that asks for values is found by every row whose cells tie with them, as the filter compares
/// them, at every place where it is listed.
pub(crate) fn a_row_that_ties_is_found(
    table: Table<Vec<u8>, RowId, Columns, Values, By, OrderedKey>, to: Destinations<Vec<u8>>, columns: Columns, values: Values, id: u64,
    place: Vec<u8>, family: Vec<u8>, name: RowId, row: &Stored,
)
    requires
        stands(table), reads(to, place, family), btree_map_inv(&row.columns), columns@.len() == (*values).parts().len(),
        forall|i: int| 0 <= i < columns@.len() ==>
            placed(#[trigger] field(*row, columns@[i]@)) && value_order((*values).parts()[i], field(*row, columns@[i]@)) == Ordering::Equal,
{
    proof {
        the_index_files_by_lawful_keys();
        a_row_reads_alike();
    }
    let mut table = table;
    let shape: Shape<RowId, Columns, Values, By, OrderedKey> = Shape::Values { columns, values };
    enlist(&mut table, &to, &shape, id);
    let mut images: Vec<&Stored> = Vec::new();
    images.push(row);
    proof {
        assert forall|read: Option<Values>| #[trigger] row.tells(columns, read) && read is Some implies same(values, read->Some_0) by {
            let (asked, said) = ((*values).parts(), (*read->Some_0).parts());
            let steps = beside(in_order(), asked, said);
            assert forall|i: int| 0 <= i < asked.len() implies (#[trigger] steps(i)).0 == Ordering::Equal by {
                let held = field(*row, columns@[i]@);
                assert(fields(*row, columns@)[i] == Some(held));
                a_copy_ties(asked[i], held, said[i]);
            }
            equal_steps_settle(steps, shorter(asked.len() as int, said.len() as int));
            parts_order_is(asked, said);
            assert(key_order(*values, *read->Some_0) == Ordering::Equal);
        }
        assert(asks(images@[0], columns, values));
        assert(meets(shape, id, name, images@));
    }
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    concerned(&table, &place, &family, Some((&name, &images)), &mut found);
    assert(told(found, id));
}

}
