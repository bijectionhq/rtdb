//! The keys under which the interest index of the service files its interests and witnesses, and how a row is read for them.
//!
//! Each key type has an order of its own that is proved lawful, and every key that a row gives stands for the row's own cells.
//! `posting_step` asks for both, and the Verus area `interest_keys` proves them of these types by name. A value has an order
//! where an equality join has one ([`OrderedKey`]). A row with a cell of another kind gives no key, and then the index finds
//! every interest of the row's places.

//! The `interest_keys_model` configuration selects the area that mounts the typed row and join-key model.
#![allow(unexpected_cfgs)]

#[path = "held_keys_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_keys_step;

use std::{cmp::Ordering, sync::Arc};

use rtdb_read::filter::{Column, OrderKey};
use rtdb_changes::interest::ordered_key::OrderedKey;
use rtdb_schema::model::{Row as Stored, Value};
use rtdb_storage_encoding::id::Iid;
use rtdb_scalar::text_lookup::under;
#[cfg(all(verus_keep_ghost, interest_keys_model))]
use rtdb_changes::interest::ordered_key::{copies, key_order_under, placed};
#[cfg(all(verus_keep_ghost, interest_keys_model))]
use {rtdb_scalar::comparison::same, rtdb_scalar::text_order::texts_are_ordered};
#[cfg(all(verus_keep_ghost, interest_keys_model))]
use vstd::{prelude::*, std_specs::btree::*};

use super::{interval_tree::Order, posting_step::{Heading, Image, Key}};
#[cfg(any(not(verus_keep_ghost), interest_keys_model))]
use super::{interval_tree::Ranked, posting_step::{Alike, Row}};

pub(super) type RowId = Arc<[u8]>;
pub(super) type Columns = Arc<Vec<String>>;
pub(super) type Values = Arc<OrderedKey>;
pub(super) type By = Arc<Vec<OrderKey>>;

#[cfg(not(verus_keep_ghost))]
impl Alike for Columns {}
#[cfg(not(verus_keep_ghost))]
impl Alike for By {}
#[cfg(not(verus_keep_ghost))]
impl Ranked<OrderedKey> for By {}
#[cfg(not(verus_keep_ghost))]
impl Row<Columns, Values, By, OrderedKey> for &Stored {}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
#[verifier::external]
mod believed {
    use std::cmp::Ordering;
    use super::{By, Columns, OrderedKey, Stored, Values};
    use super::super::{interval_tree::Ranked, posting_step::{Alike, Row}};

    vstd::prelude::verus! {
        #[verifier::external]
        impl Alike for Columns {
            open spec fn alike(&self, _other: &Self) -> bool { false }
        }
        #[verifier::external]
        impl Alike for By {
            open spec fn alike(&self, _other: &Self) -> bool { false }
        }
        #[verifier::external]
        impl Ranked<OrderedKey> for By {
            open spec fn rank(&self, _a: OrderedKey, _b: OrderedKey) -> Ordering { Ordering::Equal }
        }
        #[verifier::external]
        impl Row<Columns, Values, By, OrderedKey> for &Stored {
            open spec fn tells(&self, _columns: Columns, _read: Option<Values>) -> bool { false }
            open spec fn stands_at(&self, _order: By, _read: Option<OrderedKey>) -> bool { false }
        }
    }
}

#[cfg(all(verus_keep_ghost, interest_keys_model))]
verus! {

pub open spec fn same_column(a: Column, b: Column) -> bool {
    match (a, b) {
        (Column::Field(a), Column::Field(b)) => a@ == b@,
        _ => a == b,
    }
}

impl Alike for Columns {
    open spec fn alike(&self, other: &Self) -> bool {
        self@.len() == other@.len() && forall|i: int| 0 <= i < self@.len() ==> (#[trigger] self@[i])@ == other@[i]@
    }
}

impl Alike for By {
    open spec fn alike(&self, other: &Self) -> bool {
        self@.len() == other@.len() && forall|i: int| 0 <= i < self@.len() ==>
            same_column((#[trigger] self@[i]).column, other@[i].column) && self@[i].descending == other@[i].descending
    }
}

/// The components that descend. The id after the keys of the order ascends.
pub open spec fn descending(order: Seq<OrderKey>) -> spec_fn(int) -> bool {
    |i: int| 0 <= i < order.len() && order[i].descending
}

impl Ranked<OrderedKey> for By {
    open spec fn rank(&self, a: OrderedKey, b: OrderedKey) -> Ordering { key_order_under(descending(self@), a, b) }
}

/// The value of a declared column. An absent one is null.
pub open spec fn field(row: Stored, name: Seq<char>) -> Value {
    if exists|held: String| #[trigger] row.columns@.contains_key(held) && held@ == name {
        row.columns@[choose|held: String| #[trigger] row.columns@.contains_key(held) && held@ == name]
    } else {
        Value::Null
    }
}

/// The value of a column, or nothing for the units, which are a list.
pub open spec fn cell(row: Stored, column: Column) -> Option<Value> {
    match column {
        Column::Id => Some(Value::Id(row.key.suffix)),
        Column::Units => None,
        Column::ValidFrom => Some(Value::Timestamp(row.valid.from)),
        Column::ValidTo => Some(match row.valid.to { Some(to) => Value::Timestamp(to), None => Value::Null }),
        Column::Expires => Some(match row.expires { Some(at) => Value::Timestamp(at), None => Value::Null }),
        Column::Field(name) => Some(field(row, name@)),
    }
}

pub open spec fn has_order(cell: Option<Value>) -> bool { cell is Some && placed(cell->Some_0) }

/// `read` is a key of these cells, or one of them has no order.
pub open spec fn told_by(cells: Seq<Option<Value>>, read: Option<OrderedKey>) -> bool {
    match read {
        Some(key) => key.parts().len() == cells.len() && forall|i: int| 0 <= i < cells.len() ==>
            has_order(#[trigger] cells[i]) && copies(cells[i]->Some_0, key.parts()[i]),
        None => exists|i: int| 0 <= i < cells.len() && !has_order(#[trigger] cells[i]),
    }
}

pub open spec fn fields(row: Stored, columns: Seq<String>) -> Seq<Option<Value>> {
    Seq::new(columns.len(), |i: int| Some(field(row, columns[i]@)))
}

/// The cells of the order, and then the id.
pub open spec fn stand(row: Stored, order: Seq<OrderKey>) -> Seq<Option<Value>> {
    Seq::new(order.len() + 1, |i: int| if i < order.len() { cell(row, order[i].column) } else { Some(Value::Id(row.key.suffix)) })
}

/// What is read from a row whose map was built by the library.
impl Row<Columns, Values, By, OrderedKey> for &Stored {
    open spec fn tells(&self, columns: Columns, read: Option<Values>) -> bool {
        btree_map_inv(&self.columns) ==>
            told_by(fields(**self, columns@), match read { Some(key) => Some(*key), None => None })
    }

    open spec fn stands_at(&self, order: By, read: Option<OrderedKey>) -> bool {
        btree_map_inv(&self.columns) ==> told_by(stand(**self, order@), read)
    }
}

/// What was read so far, or one of the cells has no order.
pub(crate) open spec fn read_through(cells: Seq<Option<Value>>, values: Seq<Value>) -> bool {
    &&& values.len() <= cells.len()
    &&& forall|i: int| 0 <= i < values.len() ==> has_order(#[trigger] cells[i]) && copies(cells[i]->Some_0, values[i])
}

}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Key for Vec<u8> {
    fn copy(&self) -> Self {
        let out = self.clone();
        #[cfg(all(verus_keep_ghost, interest_keys_model))]
        proof! {
            assert(out@ =~= self@);
            rtdb_scalar::byte_order_keys::byte_strings_are_ordered();
        }
        out
    }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Key for Iid {
    fn copy(&self) -> Self { *self }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Key for RowId {
    fn copy(&self) -> Self { Arc::clone(self) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Key for Values {
    fn copy(&self) -> Self { Arc::clone(self) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Heading for Columns {
    fn repeat(&self) -> Self { Arc::clone(self) }

    fn agrees(&self, other: &Self) -> bool { same_columns(self, other) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures out == left.alike(other)))]
fn same_columns(left: &Columns, other: &Columns) -> bool {
    let (one, two) = (&**left, &**other);
    held_keys_step::same_texts(one.as_slice(), two.as_slice())
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures out == same_column(*one, *two)))]
fn is_same_column(one: &Column, two: &Column) -> bool {
    match (one, two) {
        (Column::Id, Column::Id) | (Column::Units, Column::Units) | (Column::ValidFrom, Column::ValidFrom)
        | (Column::ValidTo, Column::ValidTo) | (Column::Expires, Column::Expires) => true,
        (Column::Field(one), Column::Field(two)) => *one == *two,
        _ => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Heading for By {
    fn repeat(&self) -> Self { Arc::clone(self) }

    fn agrees(&self, other: &Self) -> bool { same_order(self, other) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures out == left.alike(other)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
fn same_order(left: &By, other: &By) -> bool {
    let (one, two) = (&**left, &**other);
    if one.len() != two.len() { return false; }
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(
        invariant
            at <= one@.len(), one@.len() == two@.len(), one@ == left@, two@ == other@,
            forall|i: int| 0 <= i < at ==> same_column((#[trigger] one@[i]).column, two@[i].column) && one@[i].descending == two@[i].descending,
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at].descending != two[at].descending || !is_same_column(&one[at].column, &two[at].column) {
            #[cfg(all(verus_keep_ghost, interest_keys_model))]
            proof! { assert(!(same_column(left@[at as int].column, other@[at as int].column) && left@[at as int].descending == other@[at as int].descending)); }
            return false;
        }
        at += 1;
    }
    true
}

/// Two positions compare as a sort under the order lists them.
#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Order<OrderedKey> for By {
    fn compare(&self, a: &OrderedKey, b: &OrderedKey) -> Ordering { compare_positions(self, a, b) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures out == by.rank(*a, *b)))]
#[allow(clippy::indexing_slicing, reason = "The length is asked first.")]
fn compare_positions(by: &By, a: &OrderedKey, b: &OrderedKey) -> Ordering {
    let order = &**by;
    let descends = {
        #[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(said => ensures said == (descending(order@))(i as int)))]
        |i: usize| -> bool { i < order.len() && order[i].descending }
    };
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof_with! { Ghost(descending(order@)) }
    a.compare_under(b, descends)
}

/// A copy of a declared column of the row, or nothing where its value has no order.
#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures
    btree_map_inv(&row.columns) ==> match out {
        Some(value) => placed(field(*row, name@)) && copies(field(*row, name@), value),
        None => !placed(field(*row, name@)),
    },
))]
fn read_field(row: &Stored, name: &String) -> Option<Value> {
    let found = under(&row.columns, name.as_str());
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof! {
        texts_are_ordered();
        if btree_map_inv(&row.columns) {
            assert forall|a: String, b: String| #[trigger] row.columns@.contains_key(a) && #[trigger] row.columns@.contains_key(b)
                && a@ == name@ && b@ == name@ implies a == b by { assert(same(a, b)); }
        }
    }
    match found {
        Some(value) => OrderedKey::component(value),
        None => Some(Value::Null),
    }
}

/// A copy of a cell of the row, or nothing where it has no order.
#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures
    btree_map_inv(&row.columns) ==> match out {
        Some(value) => has_order(cell(*row, *column)) && copies(cell(*row, *column)->Some_0, value),
        None => !has_order(cell(*row, *column)),
    },
))]
fn read_cell(row: &Stored, column: &Column) -> Option<Value> {
    match column {
        Column::Id => Some(read_id(row)),
        Column::Units => None,
        Column::ValidFrom => Some(Value::Timestamp(row.valid.from)),
        Column::ValidTo => Some(match row.valid.to { Some(to) => Value::Timestamp(to), None => Value::Null }),
        Column::Expires => Some(match row.expires { Some(at) => Value::Timestamp(at), None => Value::Null }),
        Column::Field(name) => read_field(row, name),
    }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures copies(Value::Id(row.key.suffix), out), out is Id))]
fn read_id(row: &Stored) -> Value {
    let id = row.key.suffix.clone();
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof! { assert(id@ =~= row.key.suffix@); }
    Value::Id(id)
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_verify)]
impl Image<Columns, Values, By, OrderedKey> for &Stored {
    fn values(&self, columns: &Columns) -> Option<Values> { read_values(*self, columns) }

    fn position(&self, order: &By) -> Option<OrderedKey> { read_position(*self, order) }
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures row.tells(*columns, out)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
fn read_values(row: &Stored, columns: &Columns) -> Option<Values> {
    let cols = &**columns;
    let mut values: Vec<Value> = Vec::with_capacity(cols.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(
        invariant
            cols@ == columns@, at <= cols@.len(), values@.len() == at,
            btree_map_inv(&row.columns) ==> read_through(fields(*row, cols@), values@),
        decreases cols@.len() - at,
    ))]
    while at < cols.len() {
        #[cfg(all(verus_keep_ghost, interest_keys_model))]
        proof! { assert(fields(*row, cols@)[at as int] == Some(field(*row, cols@[at as int]@))); }
        let value = match read_field(row, &cols[at]) {
            Some(value) => value,
            None => {
                #[cfg(all(verus_keep_ghost, interest_keys_model))]
                proof! {
                    if btree_map_inv(&row.columns) {
                        let cells = fields(*row, columns@);
                        assert(cells[at as int] == Some(field(*row, cols@[at as int]@)));
                        assert(!has_order(cells[at as int]));
                    }
                    assert(row.tells(*columns, None));
                }
                return None;
            }
        };
        values.push(value);
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof! {
        if btree_map_inv(&row.columns) {
            assert forall|i: int| 0 <= i < values@.len() implies placed(#[trigger] values@[i]) by { assert(has_order(fields(*row, cols@)[i])); }
        }
    }
    Some(Arc::new(OrderedKey::ordered(values)?))
}

#[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(out => ensures row.stands_at(*order, out)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
fn read_position(row: &Stored, order: &By) -> Option<OrderedKey> {
    let ord = &**order;
    let mut values: Vec<Value> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, interest_keys_model), verus_spec(
        invariant
            ord@ == order@, at <= ord@.len(), values@.len() == at,
            btree_map_inv(&row.columns) ==> read_through(stand(*row, ord@), values@),
        decreases ord@.len() - at,
    ))]
    while at < ord.len() {
        #[cfg(all(verus_keep_ghost, interest_keys_model))]
        proof! { assert(stand(*row, ord@)[at as int] == cell(*row, ord@[at as int].column)); }
        let value = match read_cell(row, &ord[at].column) {
            Some(value) => value,
            None => {
                #[cfg(all(verus_keep_ghost, interest_keys_model))]
                proof! {
                    if btree_map_inv(&row.columns) {
                        let cells = stand(*row, order@);
                        assert(cells[at as int] == cell(*row, ord@[at as int].column));
                        assert(!has_order(cells[at as int]));
                    }
                    assert(row.stands_at(*order, None));
                }
                return None;
            }
        };
        values.push(value);
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof! { assert(stand(*row, ord@)[at as int] == Some(Value::Id(row.key.suffix))); }
    values.push(read_id(row));
    #[cfg(all(verus_keep_ghost, interest_keys_model))]
    proof! {
        if btree_map_inv(&row.columns) {
            assert forall|i: int| 0 <= i < values@.len() implies placed(#[trigger] values@[i]) by { assert(has_order(stand(*row, ord@)[i])); }
        }
    }
    OrderedKey::ordered(values)
}

#[cfg(all(verus_keep_ghost, interest_keys_model))]
verus! {

/// Row ids compare by their bytes.
pub(crate) proof fn row_ids_are_ordered()
    ensures
        vstd::laws_cmp::obeys_cmp::<RowId>(),
        forall|a: RowId, b: RowId| #[trigger] same(a, b) <==> (*a)@ == (*b)@,
{
    rtdb_scalar::byte_order_keys::byte_strings_compare_lexicographically::<0>();
    let shown = |id: RowId| (*id)@;
    assert forall|a: RowId, b: RowId| #[trigger] vstd::std_specs::cmp::PartialEqSpec::eq_spec(&a, &b) == (shown(a) == shown(b)) by {
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(&a, &b) {
            assert forall|i: int| 0 <= i < (*a)@.len() implies (*a)@[i] == (*b)@[i] by {
                assert(<u8 as vstd::std_specs::cmp::PartialEqSpec<u8>>::eq_spec(&(*a)@[i], &(*b)@[i]));
            }
            assert((*a)@ =~= (*b)@);
        }
    }
    rtdb_scalar::byte_order_keys::lawful_by::<RowId>(shown);
}

}
