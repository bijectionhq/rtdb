//! The specification that stands for `filter/cells.rs`: what the arrays of a page hold, one cell of an array, and the
//! comparison of a whole column by Arrow. `kernels.rs` is proved over it.

use std::cmp::Ordering;

use vstd::{prelude::*, utf8::encode_utf8};
use crate::filter::{Column, Compare};
use crate::lex;
use crate::meaning::null;
use crate::model::{F64, Value};
use crate::term::{admits, ordered};

verus! {

/// An unsupported test is distinct from a failure while reading or comparing a column.
pub enum Refused { Unsupported, Column }

pub type Result<T> = core::result::Result<T, Refused>;

/// A passive view of a batch. Field numbers index the schema, including absent fields.
/// The logical unit lists accompany their physical child array so that a sliced span can be checked.
pub struct Page<'a> {
    pub count: usize,
    pub ids: &'a Vec<Option<Vec<u8>>>,
    pub starts: &'a Vec<Option<i64>>,
    pub ends: Option<&'a Vec<Option<i64>>>,
    pub expires: Option<&'a Vec<Option<i64>>>,
    pub fields: &'a Vec<Option<Array<'a>>>,
    pub unit_rows: &'a Vec<Vec<Value>>,
    pub spans: &'a Vec<(usize, usize)>,
    pub members: &'a Vec<Option<Vec<u8>>>,
}

/// A field outside the comparison kernels still has a null bitmap.
#[derive(Clone, Copy)]
pub enum Array<'a> {
    Typed(Cells<'a>),
    Other(&'a Vec<Value>),
}

impl<'a> Array<'a> {
    pub open spec fn count(self) -> nat {
        match self { Array::Typed(cells) => cells.count(), Array::Other(values) => values@.len() }
    }

    pub open spec fn at(self, i: int) -> Value {
        match self { Array::Typed(cells) => cells.at(i), Array::Other(values) => values@[i] }
    }
}

pub struct Mask { held: Vec<bool> }

impl Mask {
    pub closed spec fn bits(&self) -> Seq<bool> { self.held@ }
}

pub closed spec fn rows(page: Page) -> nat { page.count as nat }

pub open spec fn units_of(page: Page, i: int) -> Vec<Value> { page.unit_rows@[i] }

pub open spec fn array_of<'a>(page: Page<'a>, column: Column) -> Option<Array<'a>> {
    match column {
        Column::Id => Some(Array::Typed(Cells::Ids(page.ids))),
        Column::Units => None,
        Column::ValidFrom => Some(Array::Typed(Cells::Starts(page.starts))),
        Column::ValidTo => match page.ends { Some(v) => Some(Array::Typed(Cells::Instants(v))), None => None },
        Column::Expires => match page.expires { Some(v) => Some(Array::Typed(Cells::Instants(v))), None => None },
        Column::Field(n) => if n < page.fields@.len() { page.fields@[n as int] } else { None },
    }
}

/// The wire schema gives every row an id, a list of units and a start, including the unbounded start.
pub open spec fn row(page: Page, i: int) -> spec_fn(Column) -> Value {
    |column: Column| match column {
        Column::Id => Value::Id(page.ids@[i]->Some_0),
        Column::Units => Value::List(units_of(page, i)),
        Column::ValidFrom => Value::Timestamp(match page.starts@[i] { Some(start) => start, None => i64::MIN }),
        _ => match array_of(page, column) {
            Some(data) => if data.count() == rows(page) { data.at(i) } else { Value::Null },
            None => Value::Null,
        },
    }
}

/// Arrow's arrays are vectors here, and a null is `None`. A float is its bits.
#[derive(Clone, Copy)]
pub enum Cells<'a> {
    Flags(&'a Vec<Option<bool>>),
    Integers(&'a Vec<Option<i64>>),
    Decimals { own: &'a Vec<Option<i128>>, precision: u8, scale: u8 },
    Floats(&'a Vec<Option<F64>>),
    Texts(&'a Vec<Option<String>>),
    Bytes(&'a Vec<Option<Vec<u8>>>),
    Ids(&'a Vec<Option<Vec<u8>>>),
    Instants(&'a Vec<Option<i64>>),
    Starts(&'a Vec<Option<i64>>),
}

impl<'a> Cells<'a> {
    pub open spec fn count(self) -> nat {
        match self {
            Cells::Flags(own) => own@.len(),
            Cells::Integers(own) => own@.len(),
            Cells::Decimals { own, .. } => own@.len(),
            Cells::Floats(own) => own@.len(),
            Cells::Texts(own) => own@.len(),
            Cells::Bytes(own) => own@.len(),
            Cells::Ids(own) => own@.len(),
            Cells::Instants(own) => own@.len(),
            Cells::Starts(own) => own@.len(),
        }
    }

    /// The value of row `i`.
    pub open spec fn at(self, i: int) -> Value {
        match self {
            Cells::Flags(own) => match own@[i] { Some(flag) => Value::Bool(flag), None => Value::Null },
            Cells::Integers(own) => match own@[i] { Some(number) => Value::Int64(number), None => Value::Null },
            Cells::Decimals { own, scale, .. } =>
                match own@[i] { Some(unscaled) => Value::Decimal { scale, unscaled }, None => Value::Null },
            Cells::Floats(own) => match own@[i] { Some(float) => Value::Float64(float), None => Value::Null },
            Cells::Texts(own) => match own@[i] { Some(text) => Value::Utf8(text), None => Value::Null },
            Cells::Bytes(own) => match own@[i] { Some(bytes) => Value::Binary(bytes), None => Value::Null },
            Cells::Ids(own) => match own@[i] { Some(id) => Value::Id(id), None => Value::Null },
            Cells::Instants(own) => match own@[i] { Some(at) => Value::Timestamp(at), None => Value::Null },
            Cells::Starts(own) => Value::Timestamp(match own@[i] { Some(start) => start, None => i64::MIN }),
        }
    }
}

/// The units of each row are the members from the start to the end of its span.
pub struct Units<'a> { pub spans: &'a Vec<(usize, usize)>, pub members: &'a Vec<Option<Vec<u8>>> }

impl<'a> Units<'a> {
    pub open spec fn well(self) -> bool {
        forall|at: int| 0 <= at < self.spans@.len() ==> (#[trigger] self.spans@[at]).0 <= self.spans@[at].1 <= self.members@.len()
    }

    /// Member `k` has these bytes.
    pub open spec fn is(self, k: int, unit: Seq<u8>) -> bool { self.members@[k] matches Some(own) && own@ == unit }

    /// One of the units of row `at` has these bytes.
    pub open spec fn holds(self, at: int, unit: Seq<u8>) -> bool {
        exists|k: int| self.spans@[at].0 <= k < self.spans@[at].1 && #[trigger] self.is(k, unit)
    }

    pub open spec fn shows_one(self, items: Seq<Value>, start: int, i: int) -> bool {
        items[i] matches Value::Binary(own) && self.is(start + i, own@)
    }

    /// `items` are the units of row `at`.
    pub open spec fn shows(self, items: Seq<Value>, at: int) -> bool {
        let (start, end) = self.spans@[at];
        items.len() == end - start && forall|i: int| 0 <= i < items.len() ==> #[trigger] self.shows_one(items, start as int, i)
    }
}

/// The cells and `value` have one type and scale.
pub open spec fn pairs(cells: Cells, value: Value) -> bool {
    match (cells, value) {
        (Cells::Flags(_), Value::Bool(_)) => true,
        (Cells::Integers(_), Value::Int64(_)) => true,
        (Cells::Decimals { scale, .. }, Value::Decimal { scale: given, .. }) => scale == given,
        (Cells::Texts(_), Value::Utf8(_)) => true,
        (Cells::Bytes(_), Value::Binary(_)) => true,
        (Cells::Ids(_), Value::Id(_)) => true,
        (Cells::Instants(_), Value::Timestamp(_)) => true,
        _ => false,
    }
}

/// Two values of one type, and of one scale.
pub open spec fn like(own: Value, right: Value) -> bool {
    match (own, right) {
        (Value::Bool(_), Value::Bool(_)) => true,
        (Value::Int64(_), Value::Int64(_)) => true,
        (Value::Decimal { scale, .. }, Value::Decimal { scale: given, .. }) => scale == given,
        (Value::Utf8(_), Value::Utf8(_)) => true,
        (Value::Binary(_), Value::Binary(_)) => true,
        (Value::Id(_), Value::Id(_)) => true,
        (Value::Timestamp(_), Value::Timestamp(_)) => true,
        _ => false,
    }
}

pub open spec fn by_number(left: int, right: int) -> Ordering {
    if left < right { Ordering::Less } else if left == right { Ordering::Equal } else { Ordering::Greater }
}

pub open spec fn by_bytes(left: Seq<u8>, right: Seq<u8>) -> Ordering {
    if left == right { Ordering::Equal } else if lex::before(left, right) { Ordering::Less } else { Ordering::Greater }
}

/// The order in which Arrow compares two values of one type: false before true, numbers by number, texts and binary values by
/// their bytes.
pub open spec fn by_library(own: Value, right: Value) -> Ordering {
    match (own, right) {
        (Value::Bool(a), Value::Bool(b)) => by_number(if a { 1int } else { 0int }, if b { 1int } else { 0int }),
        (Value::Int64(a), Value::Int64(b)) => by_number(a as int, b as int),
        (Value::Decimal { unscaled: a, .. }, Value::Decimal { unscaled: b, .. }) => by_number(a as int, b as int),
        (Value::Utf8(a), Value::Utf8(b)) => by_bytes(encode_utf8(a@), encode_utf8(b@)),
        (Value::Binary(a), Value::Binary(b)) => by_bytes(a@, b@),
        (Value::Id(a), Value::Id(b)) => by_bytes(a@, b@),
        (Value::Timestamp(a), Value::Timestamp(b)) => ordered(a, b),
        _ => Ordering::Equal,
    }
}

/// `test` answers for each of the rows as `meaning` does.
pub open spec fn tells<F: Fn(usize) -> bool>(test: F, rows: nat, meaning: spec_fn(int) -> bool) -> bool {
    forall|at: usize, said: bool| at < rows && #[trigger] test.ensures((at,), said) ==> said == meaning(at as int)
}

pub fn unsupported() -> (out: Refused)
    ensures out is Unsupported,
{
    Refused::Unsupported
}

/// Build a mask by asking for each row in order, including the last one.
fn collect<F: Fn(usize) -> bool>(count: usize, test: F) -> (out: Vec<bool>)
    requires forall|at: usize| at < count ==> #[trigger] test.requires((at,)),
    ensures
        out@.len() == count,
        forall|i: int| 0 <= i < count ==> test.ensures((i as usize,), #[trigger] out@[i]),
{
    let mut held = Vec::new();
    let mut at = 0usize;
    while at < count
        invariant
            at <= count, held@.len() == at,
            forall|i: usize| i < count ==> #[trigger] test.requires((i,)),
            forall|i: int| 0 <= i < at ==> test.ensures((i as usize,), #[trigger] held@[i]),
        decreases count - at,
    {
        let bit = test(at);
        held.push(bit);
        at += 1;
    }
    held
}

pub fn filled(page: &Page<'_>, value: bool) -> (out: Mask)
    ensures out.bits() == Seq::new(rows(*page), |i: int| value),
{
    let held = collect(page.count, |_i: usize| -> (bit: bool) ensures bit == value { value });
    assert(held@ =~= Seq::new(rows(*page), |i: int| value));
    Mask { held }
}

pub fn both(left: &Mask, right: &Mask) -> (out: Mask)
    requires left.bits().len() == right.bits().len(),
    ensures out.bits() == Seq::new(left.bits().len(), |i: int| left.bits()[i] && right.bits()[i]),
{
    let held = collect(left.held.len(), |at: usize| -> (bit: bool)
        requires at < left.bits().len(), at < right.bits().len(),
        ensures bit == (left.bits()[at as int] && right.bits()[at as int]),
    { left.held[at] && right.held[at] });
    assert(held@ =~= Seq::new(left.bits().len(), |i: int| left.bits()[i] && right.bits()[i]));
    Mask { held }
}

pub fn either(left: &Mask, right: &Mask) -> (out: Mask)
    requires left.bits().len() == right.bits().len(),
    ensures out.bits() == Seq::new(left.bits().len(), |i: int| left.bits()[i] || right.bits()[i]),
{
    let held = collect(left.held.len(), |at: usize| -> (bit: bool)
        requires at < left.bits().len(), at < right.bits().len(),
        ensures bit == (left.bits()[at as int] || right.bits()[at as int]),
    { left.held[at] || right.held[at] });
    assert(held@ =~= Seq::new(left.bits().len(), |i: int| left.bits()[i] || right.bits()[i]));
    Mask { held }
}

pub fn flipped(mask: &Mask) -> (out: Mask)
    ensures out.bits() == Seq::new(mask.bits().len(), |i: int| !mask.bits()[i]),
{
    let held = collect(mask.held.len(), |at: usize| -> (bit: bool)
        requires at < mask.bits().len(),
        ensures bit == !mask.bits()[at as int],
    { !mask.held[at] });
    assert(held@ =~= Seq::new(mask.bits().len(), |i: int| !mask.bits()[i]));
    Mask { held }
}

pub fn settled(mask: &Mask, value: bool) -> (out: bool)
    ensures out == (forall|i: int| 0 <= i < mask.bits().len() ==> #[trigger] mask.bits()[i] == value),
{
    let mut at = 0usize;
    while at < mask.held.len()
        invariant
            at <= mask.bits().len(),
            forall|i: int| 0 <= i < at ==> #[trigger] mask.bits()[i] == value,
        decreases mask.bits().len() - at,
    {
        if mask.held[at] != value {
            assert(mask.bits()[at as int] != value);
            return false;
        }
        at += 1;
    }
    true
}

pub fn marked<F: Fn(usize) -> bool>(page: &Page<'_>, test: F) -> (out: Mask)
    requires forall|at: usize| at < rows(*page) ==> #[trigger] test.requires((at,)),
    ensures forall|meaning: spec_fn(int) -> bool| #[trigger] tells(test, rows(*page), meaning)
        ==> out.bits() == Seq::new(rows(*page), meaning),
{
    let held = collect(page.count, test);
    assert forall|meaning: spec_fn(int) -> bool| #[trigger] tells(test, rows(*page), meaning)
        implies held@ == Seq::new(rows(*page), meaning) by {
        assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] held@[i] == meaning(i) by {
            assert(test.ensures((i as usize,), held@[i]));
        }
        assert(held@ =~= Seq::new(rows(*page), meaning));
    }
    Mask { held }
}

fn array<'a>(page: &Page<'a>, column: &Column) -> (out: Option<Array<'a>>)
    ensures out == array_of(*page, *column),
{
    match column {
        Column::Id => Some(Array::Typed(Cells::Ids(page.ids))),
        Column::Units => None,
        Column::ValidFrom => Some(Array::Typed(Cells::Starts(page.starts))),
        Column::ValidTo => match page.ends { Some(v) => Some(Array::Typed(Cells::Instants(v))), None => None },
        Column::Expires => match page.expires { Some(v) => Some(Array::Typed(Cells::Instants(v))), None => None },
        Column::Field(n) => if *n < page.fields.len() as u64 { page.fields[*n as usize] } else { None },
    }
}

fn length(data: &Array<'_>) -> (out: usize)
    ensures out == data.count(),
{
    match data {
        Array::Typed(cells) => match cells {
            Cells::Flags(v) => v.len(),
            Cells::Integers(v) | Cells::Instants(v) | Cells::Starts(v) => v.len(),
            Cells::Decimals { own, .. } => own.len(),
            Cells::Floats(v) => v.len(),
            Cells::Texts(v) => v.len(),
            Cells::Bytes(v) | Cells::Ids(v) => v.len(),
        },
        Array::Other(values) => values.len(),
    }
}

fn has_value(data: &Array<'_>, at: usize) -> (out: bool)
    requires at < data.count(),
    ensures out == !null(data.at(at as int)),
{
    match data {
        Array::Typed(cells) => match cells {
            Cells::Flags(v) => v[at].is_some(),
            Cells::Integers(v) | Cells::Instants(v) => v[at].is_some(),
            Cells::Decimals { own, .. } => own[at].is_some(),
            Cells::Floats(v) => v[at].is_some(),
            Cells::Texts(v) => v[at].is_some(),
            Cells::Bytes(v) | Cells::Ids(v) => v[at].is_some(),
            Cells::Starts(_) => true,
        },
        Array::Other(values) => !matches!(&values[at], Value::Null),
    }
}

pub fn of<'a>(page: &Page<'a>, column: &Column) -> (out: Result<Cells<'a>>)
    ensures
        out is Ok <==> (array_of(*page, *column) matches Some(Array::Typed(data))
            && data.count() == rows(*page)
            && ((*column is Id) ==> forall|i: int| 0 <= i < rows(*page) ==> (#[trigger] page.ids@[i]) is Some)),
        out matches Ok(cells) ==> cells.count() == rows(*page)
            && forall|i: int| 0 <= i < rows(*page) ==> #[trigger] cells.at(i) == row(*page, i)(*column),
{
    let cells = match array(page, column) {
        Some(Array::Typed(data)) => data,
        Some(Array::Other(_)) => return Err(unsupported()),
        None => return Err(Refused::Column),
    };
    if length(&Array::Typed(cells)) != page.count { return Err(Refused::Column); }
    if let Column::Id = column {
        let mut i = 0usize;
        while i < page.count
            invariant
                *column is Id,
                page.ids@.len() == page.count,
                i <= page.count,
                forall|j: int| 0 <= j < i ==> (#[trigger] page.ids@[j]) is Some,
            decreases page.count - i,
        {
            if page.ids[i].is_none() { return Err(Refused::Column); }
            i += 1;
        }
    }
    assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] cells.at(i) == row(*page, i)(*column) by {
        match column {
            Column::Id => { assert(page.ids@[i] is Some); },
            Column::ValidFrom => {},
            _ => { assert(array_of(*page, *column) == Some(Array::Typed(cells))); },
        }
    }
    Ok(cells)
}

pub fn valid(page: &Page<'_>, column: &Column) -> (out: Option<Mask>)
    requires !(*column is ValidFrom),
    ensures
        out is Some <==> ((*column is Id) || (*column is Units)
            || (array_of(*page, *column) matches Some(data) && data.count() == rows(*page))),
        out matches Some(mask) ==> mask.bits() == Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column))),
        out is None ==> forall|i: int| 0 <= i < rows(*page) ==> null(#[trigger] row(*page, i)(*column)),
{
    if matches!(column, Column::Id | Column::Units) {
        let mask = filled(page, true);
        assert(mask.bits() =~= Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column))));
        return Some(mask);
    }
    let data = match array(page, column) {
        Some(data) => data,
        None => return None,
    };
    if length(&data) != page.count { return None; }
    let held = collect(page.count, |at: usize| -> (bit: bool)
        requires at < data.count(),
        ensures bit == !null(data.at(at as int)),
    { has_value(&data, at) });
    assert(held@ =~= Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column))));
    Some(Mask { held })
}

pub fn read<T: Copy>(cells: &Vec<Option<T>>, at: usize) -> (out: Option<T>)
    requires at < cells@.len(),
    ensures out == cells@[at as int],
{
    cells[at]
}

pub fn float(cells: &Vec<Option<F64>>, at: usize) -> (out: Option<F64>)
    requires at < cells@.len(),
    ensures out == (cells@[at as int]),
{
    cells[at]
}

pub fn text(cells: &Vec<Option<String>>, at: usize) -> (out: Option<&str>)
    requires at < cells@.len(),
    ensures match out { Some(text) => cells@[at as int] matches Some(own) && text@ == own@, None => cells@[at as int] is None },
{
    match &cells[at] { Some(own) => Some(own.as_str()), None => None }
}

pub fn bytes(cells: &Vec<Option<Vec<u8>>>, at: usize) -> (out: Option<&[u8]>)
    requires at < cells@.len(),
    ensures match out { Some(bytes) => cells@[at as int] matches Some(own) && bytes@ == own@, None => cells@[at as int] is None },
{
    match &cells[at] { Some(own) => Some(own.as_slice()), None => None }
}

fn numeric_order(a: i128, b: i128) -> (out: Ordering)
    ensures out == by_number(a as int, b as int),
{
    if a < b { Ordering::Less } else if a == b { Ordering::Equal } else { Ordering::Greater }
}

/// Arrow masks out a null even for an inequality.
fn compared_at(op: Compare, cells: &Cells<'_>, value: &Value, at: usize) -> (out: bool)
    requires pairs(*cells, *value), at < cells.count(),
    ensures out == (!null(cells.at(at as int)) && admits(op, by_library(cells.at(at as int), *value))),
{
    let order = match (cells, value) {
        (Cells::Flags(own), Value::Bool(b)) => match read(*own, at) {
            Some(a) => numeric_order(if a { 1 } else { 0 }, if *b { 1 } else { 0 }),
            None => return false,
        },
        (Cells::Integers(own), Value::Int64(b)) | (Cells::Instants(own), Value::Timestamp(b)) => match read(*own, at) {
            Some(a) => numeric_order(a as i128, *b as i128),
            None => return false,
        },
        (Cells::Decimals { own, .. }, Value::Decimal { unscaled: b, .. }) => match read(*own, at) {
            Some(a) => numeric_order(a, *b),
            None => return false,
        },
        (Cells::Texts(own), Value::Utf8(b)) => match text(*own, at) {
            Some(a) => lex::compare(a.as_bytes(), b.as_str().as_bytes()),
            None => return false,
        },
        (Cells::Bytes(own), Value::Binary(b)) | (Cells::Ids(own), Value::Id(b)) => match bytes(*own, at) {
            Some(a) => lex::compare(a, b.as_slice()),
            None => return false,
        },
        _ => return false,
    };
    crate::term::holds(op, order)
}

/// Model the successful comparison. The caller must still handle a refusal from the library.
pub fn compared(op: Compare, cells: &Cells<'_>, value: &Value) -> (out: Result<Mask>)
    requires pairs(*cells, *value),
    ensures out matches Ok(mask) ==> mask.bits() == Seq::new(cells.count(), |i: int|
        !null(cells.at(i)) && admits(op, by_library(cells.at(i), *value))),
{
    let count = match cells {
        Cells::Flags(own) => own.len(),
        Cells::Integers(own) | Cells::Instants(own) => own.len(),
        Cells::Decimals { own, .. } => own.len(),
        Cells::Texts(own) => own.len(),
        Cells::Bytes(own) | Cells::Ids(own) => own.len(),
        Cells::Floats(_) | Cells::Starts(_) => return Err(unsupported()),
    };
    assert(count == cells.count());
    let held = collect(count, |at: usize| -> (bit: bool)
        requires at < cells.count(), pairs(*cells, *value),
        ensures bit == (!null(cells.at(at as int)) && admits(op, by_library(cells.at(at as int), *value))),
    { compared_at(op, cells, value, at) });
    assert(held@ =~= Seq::new(cells.count(), |i: int| !null(cells.at(i)) && admits(op, by_library(cells.at(i), *value))));
    Ok(Mask { held })
}

/// Check one physical span against the binary values of the corresponding logical list.
/// A sliced batch can start anywhere in the child array.
fn matches_span(units: &Units<'_>, at: usize, items: &Vec<Value>) -> (out: bool)
    requires at < units.spans@.len(),
    ensures out <==> {
        let (start, end) = units.spans@[at as int];
        start <= end <= units.members@.len() && units.shows(items@, at as int)
    },
{
    let (start, end) = units.spans[at];
    if start > end || end > units.members.len() || items.len() != end - start {
        return false;
    }
    let mut i = 0usize;
    while i < items.len()
        invariant
            at < units.spans@.len(),
            (start, end) == units.spans@[at as int],
            start <= end <= units.members@.len(),
            items@.len() == end - start,
            i <= items@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] units.shows_one(items@, start as int, j),
        decreases items@.len() - i,
    {
        let agrees = match (&items[i], &units.members[start + i]) {
            (Value::Binary(bytes), Some(own)) => crate::byte_match::same_bytes(bytes.as_slice(), own.as_slice()),
            _ => false,
        };
        assert(agrees == units.shows_one(items@, start as int, i as int));
        if !agrees { return false; }
        i += 1;
    }
    true
}

pub fn units<'a>(page: &Page<'a>) -> (out: Result<Units<'a>>)
    ensures
        out is Ok <==> {
            let lists = Units { spans: page.spans, members: page.members };
            &&& lists.spans@.len() == rows(*page)
            &&& page.unit_rows@.len() == rows(*page)
            &&& lists.well()
            &&& forall|i: int| 0 <= i < rows(*page) ==> #[trigger] lists.shows(units_of(*page, i)@, i)
        },
        out matches Ok(units) ==> units.well() && units.spans@.len() == rows(*page)
            && forall|i: int| 0 <= i < rows(*page) ==> #[trigger] units.shows(units_of(*page, i)@, i),
{
    let lists = Units { spans: page.spans, members: page.members };
    if lists.spans.len() != page.count || page.unit_rows.len() != page.count {
        return Err(Refused::Column);
    }
    let mut at = 0usize;
    while at < page.count
        invariant
            at <= page.count,
            lists.spans == page.spans, lists.members == page.members,
            lists.spans@.len() == page.count,
            page.unit_rows@.len() == page.count,
            forall|i: int| 0 <= i < at ==> (#[trigger] lists.spans@[i]).0 <= lists.spans@[i].1 <= lists.members@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] lists.shows(units_of(*page, i)@, i),
        decreases page.count - at,
    {
        if !matches_span(&lists, at, &page.unit_rows[at]) {
            assert(!lists.well() || !lists.shows(units_of(*page, at as int)@, at as int));
            return Err(Refused::Column);
        }
        at += 1;
    }
    assert(lists.well());
    Ok(lists)
}

pub fn span(units: &Units<'_>, at: usize) -> (out: (usize, usize))
    requires at < units.spans@.len(),
    ensures out == units.spans@[at as int],
{
    units.spans[at]
}

pub fn member<'a>(units: &Units<'a>, at: usize) -> (out: Option<&'a [u8]>)
    requires at < units.members@.len(),
    ensures match out {
        Some(bytes) => units.members@[at as int] matches Some(own) && bytes@ == own@,
        None => units.members@[at as int] is None,
    },
{
    bytes(units.members, at)
}

}
