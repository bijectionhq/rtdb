//! Predicates: the one `where` language of typed reads, guards and feed selections, and its single evaluator.
//! A predicate selects partitions by key, prefix or indexed membership.
//! Unrestricted selections require the current writer epoch or unrestricted Read over the database.
//! A submission without an epoch also needs Write.
//!
//! Evaluation follows SQL: a comparison, membership, prefix, containment or spatial test with a `Null` side is unknown, `Not`
//! keeps it unknown, and a row is selected only when the whole predicate is true. `IsNull` is the only test that asks
//! for a `Null`. A guard is judged with exactly this meaning.

use rtdb_schema::model::ColumnRules;
use std::{borrow::{Borrow, Cow}, cmp::Ordering, collections::BTreeSet};

use serde::{Deserialize, Serialize};

use rtdb_storage_encoding::row_key::row_key;
use rtdb_value::timestamp::Timestamp;
use rtdb_scalar::truth::Relation;

use rtdb_storage_encoding::ordered_merge::{keyset, page, position::{Ties, settle}};
use rtdb_schema::model::{ColumnType, Row, TableDef, TableName, ValidTime, Value};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod instants;

const MAX_FILTER_TERMS: usize = 1024;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
use decision::{Branch, Test, branch};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_match;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod kind;
pub mod leaf;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod meaning;
mod named;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod needs;
mod operand;
pub mod ordered_key;
pub use operand::{MistypedOperand, Unmet};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod shape;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod places;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod point_ids;
pub mod tuple_expr;
pub mod sought;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod term;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unmet;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod valid;

pub use leaf::SpatialTests;
use meaning::{Address, may_hold};
pub use named::{PartitionSelection, Names};
pub use shape::Asked;
use places::Stands;
pub use valid::ValidSelect;

/// A column a predicate or an order names. `_key_prefix` is not one: places are selected by [`Predicate::places`] alone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Column {
    Id,
    /// The row version's units, as a list of `Binary` values.
    Units,
    ValidFrom,
    ValidTo,
    Expires,
    Field(String),
}

impl Column {
    /// The value of this column in `row`; an absent value is `Null`.
    pub fn value(&self, row: &Row) -> Value {
        self.read(row).into_owned()
    }

    pub fn read<'a>(&self, row: &'a Row) -> Cow<'a, Value> {
        match self {
            Self::Field(name) => match row.columns.get(name) {
                Some(value) => Cow::Borrowed(value),
                None => Cow::Owned(Value::Null),
            },
            _ => Cow::Owned(self.read_system(row)),
        }
    }

    fn read_system(&self, row: &Row) -> Value {
        use decision::Source;
        match decision::source(self) {
            Source::Id => Value::Id(row.key.suffix.clone()),
            Source::Units => Value::List(row.units.iter().map(|unit| Value::Binary(unit.clone())).collect()),
            Source::Time(kind) => decision::system_time(kind, row.valid.from, row.valid.to, row.expires)
                .map_or(Value::Null, Value::Timestamp),
            Source::Field(_) => Value::Null,
        }
    }

    fn kind(&self) -> filter_step::ColumnKind {
        match self {
            Self::Field(_) => filter_step::ColumnKind::Field,
            Self::ValidFrom | Self::ValidTo => filter_step::ColumnKind::ValidTime,
            Self::Expires => filter_step::ColumnKind::Expires,
            Self::Id | Self::Units => filter_step::ColumnKind::Other,
        }
    }

    fn check<'a>(&self, def: &'a TableDef) -> Result<Option<&'a ColumnType>, String> {
        let field = match self {
            Self::Field(name) => def.readable_type(name),
            _ => None,
        };
        self.check_access(field.is_some(), def)?;
        Ok(field)
    }

    fn check_access(&self, readable: bool, def: &TableDef) -> Result<(), String> {
        match filter_step::column_check_verdict(self.kind(), readable, def.valid_time(), def.expires, def.instant_series()) {
            filter_step::ColumnCheckVerdict::OkField | filter_step::ColumnCheckVerdict::OkSystem => Ok(()),
            filter_step::ColumnCheckVerdict::MissingField => Err(format!("Table {} has no column {:?}", def.table, self)),
            filter_step::ColumnCheckVerdict::NoValidTime => Err(format!("Table {} has no valid time", def.table)),
            filter_step::ColumnCheckVerdict::NoLifetime => Err(format!("Table {} has no lifetime", def.table)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Compare {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Compare {
    /// The value crate's comparison operator.
    pub fn relation(self) -> Relation { term::relation(self) }

    pub fn holds(self, ordering: Ordering) -> bool { term::holds(self, ordering) }
}

/// One key of an order. `_id` ascending always follows the last key, so every order is total.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct OrderKey {
    pub column: Column,
    pub descending: bool,
}

/// A keyset position: the order values and id, followed on row pages by the place and valid start when needed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Keyset(pub Vec<Value>);

impl Keyset {
    pub fn of(order: &[OrderKey], row: &Row) -> Self {
        Self::from_columns(order, &|column| column.value(row))
    }

    pub fn of_page(order: &[OrderKey], row: &Row, include_place: bool, include_valid: bool) -> Self {
        Self::of(order, row).with_ties(&row.key.prefix, row.valid.from, include_place, include_valid)
    }

    /// Extend the order values and id. Neither tie follows the direction of a sort column.
    pub fn with_ties(mut self, place: &[u8], start: i64, include_place: bool, include_valid: bool) -> Self {
        match Ties::kept(include_place, include_valid) {
            Ties::Row => {}
            Ties::Place => self.0.push(Value::Binary(place.to_vec())),
            Ties::PlaceAndStart => self.0.extend([Value::Binary(place.to_vec()), Value::Timestamp(start)]),
        }
        self
    }

    /// A returned continuation must retain every distinction the producer uses.
    /// Authored lower bounds can deliberately exclude an entire group of ties.
    pub fn is_page_position(&self, order: &[OrderKey], spans_places: bool, temporal: bool) -> bool {
        self.ties(order).is_some_and(|ties| ties.same(Ties::kept(spans_places, temporal)))
            && matches!(self.0.get(order.len()), Some(Value::Id(_)))
    }

    /// What the position carries after its order values and id, or nothing where it is no row position.
    pub fn ties(&self, order: &[OrderKey]) -> Option<Ties> {
        Ties::carried(self.0.len(), order.len() + 1, self.place(order).is_some(), self.valid_start(order).is_some())
    }

    /// Compare a complete position with an authored bound at the bound's precision.
    #[allow(clippy::indexing_slicing, reason = "The length is checked first, and `compare_values` reads only below it.")]
    pub fn precedes_position(&self, order: &[OrderKey], position: &Self) -> bool {
        let len = self.0.len();
        filter_step::precedes_position_len_ok(self.ties(order).is_some(), len, position.0.len())
            && Self::compare_values(order, len, |i| &position.0[i], self).is_gt()
    }

    pub fn valid_start(&self, order: &[OrderKey]) -> Option<i64> {
        match self.0.get(order.len() + 2) {
            Some(Value::Timestamp(from)) => Some(*from),
            _ => None,
        }
    }

    /// Tests the exclusive page bound using exactly the tie-break fields it carries.
    pub fn precedes_row(&self, order: &[OrderKey], row: &Row) -> bool {
        if self.ties(order).is_none() { return false; }
        let ordering = Self::compare_prefix(order, order.len() + 1, |index| {
            order.get(index).map_or(&Column::Id, |key| &key.column).read(row)
        }, self);
        page::row_follows(ordering, (row.key.prefix.as_slice(), self.place(order)), (row.valid.from, self.valid_start(order)))
    }

    pub fn place(&self, order: &[OrderKey]) -> Option<&[u8]> {
        match self.0.get(order.len() + 1) {
            Some(Value::Binary(place)) => Some(place),
            _ => None,
        }
    }

    pub fn from_columns(order: &[OrderKey], value: &impl Fn(&Column) -> Value) -> Self {
        Self(order.iter().map(|key| value(&key.column)).chain([value(&Column::Id)]).collect())
    }

    /// Compares two positions under `order`, by their common prefix and then by length.
    #[allow(clippy::indexing_slicing, reason = "`compare_values` reads only below the length it is given.")]
    pub fn compare(order: &[OrderKey], left: &Self, right: &Self) -> Ordering {
        Self::compare_values(order, left.0.len(), |index| &left.0[index], right)
    }

    fn compare_values<V: Borrow<Value>>(order: &[OrderKey], len: usize, left: impl Fn(usize) -> V, right: &Self) -> Ordering {
        keyset::compare(len, right.0.len(), |index| Self::compare_pair(order, index, left(index).borrow(), right))
    }

    /// Compares the first `len` values. Values past the order's keys ascend.
    fn compare_prefix<V: Borrow<Value>>(order: &[OrderKey], len: usize, left: impl Fn(usize) -> V, right: &Self) -> Ordering {
        settle(len.min(right.0.len()), |index| Self::compare_pair(order, index, left(index).borrow(), right))
    }

    /// Compares one value with the one that `right` has at its place, and says whether the key there descends.
    #[allow(clippy::indexing_slicing, reason = "`settle` asks only for places below the shorter length.")]
    fn compare_pair(order: &[OrderKey], index: usize, left: &Value, right: &Self) -> (Ordering, bool) {
        (leaf::compare(left, &right.0[index]), order.get(index).is_some_and(|key| key.descending))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum KeysetSide {
    /// Strictly after the position, in the order's direction.
    After,
    /// At or before the position, in the order's direction.
    Through,
}

/// A `where` tree over one table's columns.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum Filter {
    Compare { column: Column, op: Compare, value: Value },
    In { column: Column, values: Vec<Value> },
    Prefix { column: Column, prefix: Value },
    IsNull(Column),
    Contains { column: Column, value: Value },
    Keyset { order: Vec<OrderKey>, key: Keyset, side: KeysetSide },
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    /// An IN predicate over projected index rows and literals at one cut.
    KeyIn { union: KeyInputs, residual: Option<Box<Filter>> },
    /// The field meets the same WGS84 area as a spatial page, independent of rank.
    Spatial { column: String, area: crate::spatial::SpatialArea },
}

fn collect_column_field<'a>(column: &'a Column, take: &mut impl FnMut(&'a str)) {
    if let Column::Field(name) = column {
        take(name);
    }
}

fn collect_filter_terms<'a>(terms: &'a [Filter], take: &mut impl FnMut(&'a str)) {
    for term in terms {
        visit_filter_fields(term, take);
    }
}

/// The fields every reader decodes to evaluate `filter`, including its keyset and indexed IN residual.
/// A reader that narrows its decoded columns keeps these, so an absent cell never reads as null.
pub fn collect_filter_fields(filter: &Filter, out: &mut BTreeSet<String>) {
    visit_filter_fields(filter, &mut |name| {
        if !out.contains(name) { out.insert(name.to_owned()); }
    });
}

pub(crate) fn visit_filter_fields<'a>(filter: &'a Filter, take: &mut impl FnMut(&'a str)) {
    match branch(filter) {
        Branch::Leaf(test) => collect_test_fields(test, take),
        Branch::Terms(terms) => collect_filter_terms(terms, take),
        Branch::Negated(term) | Branch::Membership(Some(term)) => visit_filter_fields(term, take),
        Branch::Membership(None) => {}
    }
}

fn collect_test_fields<'a>(test: Test<'a>, take: &mut impl FnMut(&'a str)) {
    match test {
        Test::Single(column, _) | Test::In(column, _) => collect_column_field(column, take),
        Test::Spatial(name, _) => take(name),
        Test::Keyset(order, _) => order.iter().for_each(|key| collect_column_field(&key.column, take)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum KeySource {
    Indexed { output_prefix: Vec<u8>, membership: IndexedMembership },
    IndexedIntervals { registry: MembershipRegistry, intervals: MembershipIntervalSet },
    Literal(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct KeyInputs {
    first: KeySource,
    rest: Vec<KeySource>,
}

impl KeyInputs {
    pub fn scan(prefix: Vec<u8>, membership: IndexedMembership) -> Self {
        Self { first: KeySource::Indexed { output_prefix: prefix, membership }, rest: Vec::new() }
    }

    pub fn first_mut(&mut self) -> &mut KeySource { &mut self.first }

    pub fn new(selectors: impl IntoIterator<Item = KeySource>) -> Option<Self> {
        let mut selectors = selectors.into_iter();
        Some(Self { first: selectors.next()?, rest: selectors.collect() })
    }

    pub fn selectors(&self) -> impl Iterator<Item = &KeySource> {
        std::iter::once(&self.first).chain(&self.rest)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct IndexedMembership {
    pub registry: MembershipRegistry,
    pub selector: MembershipSelector,
}

impl IndexedMembership {
    fn operand(&self) -> MembershipOperand<'_> {
        MembershipOperand { registry: &self.registry, selector: (&self.selector).into() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct MembershipRegistry {
    pub table: TableName,
    pub index: String,
    pub partition_key: Vec<u8>,
    /// An omitted selection on a bitemporal index uses the admitted cut's valid instant.
    pub valid: Option<ValidSelect>,
    /// Ordered index column whose Binary or Id value names the destination partition.
    pub member_column: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum MembershipSelector {
    Group(Vec<Value>),
    Prefix(Vec<Value>),
    /// Inclusive lower and exclusive upper tuple bounds. An absent bound is the edge of the indexed partition.
    Range { lower: Option<Vec<Value>>, upper: Option<Vec<Value>> },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct MembershipInterval {
    pub output_prefix: Vec<u8>,
    pub lower: Option<Vec<Value>>,
    pub upper: Option<Vec<Value>>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "Vec<MembershipInterval>")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct MembershipIntervalSet(Vec<MembershipInterval>);

impl TryFrom<Vec<MembershipInterval>> for MembershipIntervalSet {
    type Error = &'static str;

    fn try_from(intervals: Vec<MembershipInterval>) -> Result<Self, Self::Error> {
        Self::new(intervals).ok_or("Membership intervals must be nonempty, ordered and disjoint")
    }
}

impl MembershipIntervalSet {
    pub fn new(intervals: Vec<MembershipInterval>) -> Option<Self> {
        let mut previous_upper = None;
        for interval in &intervals {
            previous_upper = Some(interval.next_upper(previous_upper)?);
        }
        (!intervals.is_empty()).then_some(Self(intervals))
    }

    pub fn iter(&self) -> impl Iterator<Item = &MembershipInterval> {
        self.0.iter()
    }
}

impl MembershipInterval {
    fn next_upper(&self, previous: Option<Vec<u8>>) -> Option<Vec<u8>> {
        let bounds = filter_step::interval_bounds_valid(
            self.output_prefix.len(), rtdb_schema::model::MAX_KEY_BYTES,
            self.lower.as_ref().map(Vec::len), self.upper.as_ref().map(Vec::len),
        );
        if !bounds { return None; }
        let (lower, upper) = self.selector().key_range(&[]).ok()?;
        decision::interval_step(previous.map(|end| end > lower)).then_some(upper)
    }

    fn selector(&self) -> MembershipSelectorRef<'_> {
        MembershipSelectorRef::Range { lower: self.lower.as_deref(), upper: self.upper.as_deref() }
    }
}

#[derive(Clone, Copy)]
pub struct MembershipOperand<'a> {
    pub registry: &'a MembershipRegistry,
    pub selector: MembershipSelectorRef<'a>,
}

#[derive(Clone, Copy)]
pub enum MembershipSelectorRef<'a> {
    Group(&'a [Value]),
    Prefix(&'a [Value]),
    Range { lower: Option<&'a [Value]>, upper: Option<&'a [Value]> },
}

impl<'a> From<&'a MembershipSelector> for MembershipSelectorRef<'a> {
    fn from(selector: &'a MembershipSelector) -> Self {
        match selector {
            MembershipSelector::Group(group) => Self::Group(group),
            MembershipSelector::Prefix(prefix) => Self::Prefix(prefix),
            MembershipSelector::Range { lower, upper } => Self::Range { lower: lower.as_deref(), upper: upper.as_deref() },
        }
    }
}

impl MembershipSelectorRef<'_> {
    pub fn key_range(self, place: &[u8]) -> rtdb_value::error::Result<rtdb_storage_encoding::index_key::KeyRange> {
        use rtdb_value::error::Anomaly;
        let invalid = |detail| Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, detail);
        let prefix = |tuple: &[Value]| ordered_key::ordered_prefix(place, tuple)
            .ok_or_else(|| invalid("A membership bound value is not orderable"));
        match self {
            Self::Group(values) | Self::Prefix(values) => prefix(values),
            Self::Range { lower, upper } => {
                let (start, end) = prefix(&[])?;
                let lo = lower.map_or(Ok(start), |values| prefix(values).map(|bound| bound.0))?;
                let hi = upper.map_or(Ok(end), |values| prefix(values).map(|bound| bound.0))?;
                let increasing = lo < hi;
                decision::ordered_range(lo, hi, increasing)
                    .ok_or_else(|| invalid("The ordered membership range is empty or reversed"))
            }
        }
    }
}

impl Filter {
    /// Whether every column the filter observes can be supplied by a projection.
    pub fn references_only(&self, admits: &impl Fn(&Column) -> bool) -> bool {
        match branch(self) {
            Branch::Leaf(test) => Self::test_references(test, admits),
            Branch::Terms(terms) => terms.iter().all(|term| term.references_only(admits)),
            Branch::Negated(term) => term.references_only(admits),
            Branch::Membership(_) => false,
        }
    }

    fn test_references(test: Test<'_>, admits: &impl Fn(&Column) -> bool) -> bool {
        match test {
            Test::Single(column, _) | Test::In(column, _) => admits(column),
            Test::Spatial(name, _) => admits(&Column::Field(name.clone())),
            Test::Keyset(order, _) => admits(&Column::Id) && order.iter().all(|key| admits(&key.column)),
        }
    }

    pub fn matches(&self, row: &Row) -> bool {
        self.matches_columns(&|column| column.read(row))
    }

    /// Whether the filter reads the id of a row, so that an id alone can rule the row out.
    pub fn tests_id(&self) -> bool { !self.references_only(&|column| *column != Column::Id) }

    /// A keys-only delete can lack a readable predecessor. Reject it only
    /// when the address alone rules out every possible image of that row.
    pub fn may_match_id(&self, id: &[u8]) -> bool {
        meaning::may_select(self, &Value::Id(id.to_vec()))
    }

    /// Evaluate the row filter directly over a caller's image. Supply the same
    /// logical values as Column::value, including Null for an absent field.
    /// Place-set membership is resolved separately before evaluating its residual.
    /// [`masked`] gives the same answer for each row of a columnar page.
    /// The answer is the filter's meaning, `meaning::truth`: true exactly when the filter is true of the row, and never when it is unknown.
    pub fn matches_columns<V: Borrow<Value>>(&self, read: &impl Fn(&Column) -> V) -> bool {
        meaning::selected(self, read)
    }

    /// Admission: every caller that takes a filter from outside asks this first.
    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        let mut terms = 0usize;
        self.check_within(def, &mut terms)?;
        self.mistyped_operand(def).map_or(Ok(()), |operand| Err(operand.to_string()))
    }

    fn check_within(&self, def: &TableDef, terms: &mut usize) -> Result<(), String> {
        filter_step::term_budget_step(*terms, MAX_FILTER_TERMS)
            .ok_or_else(|| format!("A predicate holds more than {MAX_FILTER_TERMS} terms"))
            .and_then(|next| {
                *terms = next;
                Self::check_branch(branch(self), def, terms)
            })
    }

    fn check_branch(node: Branch<'_>, def: &TableDef, terms: &mut usize) -> Result<(), String> {
        match node {
            Branch::Leaf(test) => Self::check_test(test, def),
            Branch::Terms(nested) => Self::check_compound(nested, def, terms),
            Branch::Negated(term) => term.check_within(def, terms),
            Branch::Membership(_) => Err("An indexed IN must be the outer filter of a typed read".to_owned()),
        }
    }

    fn check_test(test: Test<'_>, def: &TableDef) -> Result<(), String> {
        match test {
            Test::Single(column, _) => column.check(def).map(drop),
            Test::Spatial(column, area) => Column::Field(column.clone()).check(def).and_then(|_| area.check_predicate()),
            Test::In(column, values) => Self::check_in(column, values.len(), def),
            Test::Keyset(order, key) => Self::check_keyset(order, key.0.len(), def),
        }
    }

    fn check_in(column: &Column, len: usize, def: &TableDef) -> Result<(), String> {
        if !filter_step::in_values_len_valid(len, MAX_FILTER_TERMS) {
            return Err("A membership test names between one and 1024 values".to_owned());
        }
        column.check(def).map(drop)
    }

    fn check_keyset(order: &[OrderKey], key_len: usize, def: &TableDef) -> Result<(), String> {
        if !filter_step::keyset_len_matches(key_len, order.len()) {
            return Err("A keyset position holds one value per order key, then the id".to_owned());
        }
        check_order(order, def)
    }

    fn check_compound(nested: &[Self], def: &TableDef, terms: &mut usize) -> Result<(), String> {
        if !filter_step::compound_terms_valid(nested.len()) {
            return Err("A conjunction or disjunction holds at least one term".to_owned());
        }
        nested.iter().try_for_each(|term| term.check_within(def, terms))
    }

    /// A spatial leaf requires the exact geometry evaluator, even below a disjunction or negation.
    pub fn has_spatial(&self) -> bool {
        match branch(self) {
            Branch::Leaf(test) => decision::spatial_test(test),
            Branch::Terms(terms) => terms.iter().any(Self::has_spatial),
            Branch::Negated(term) | Branch::Membership(Some(term)) => term.has_spatial(),
            Branch::Membership(None) => false,
        }
    }

    /// The one id that `terms` leave together: from an id on, and below that id followed by a zero byte. No other id lies
    /// between the two in the order of ids.
    pub(crate) fn only_id(terms: &[Self]) -> Option<&[u8]> {
        point_ids::one_id(terms).map(Vec::as_slice)
    }

    /// The ids a filter pins its rows to, when its top-level conjunction tests `_id` for equality or membership, or bounds
    /// it to [one id](Self::only_id): a row outside them never matches (`meaning::a_selected_row_has_a_named_id`), so a
    /// judge reads only these rows.
    pub fn pinned_ids(&self) -> Option<BTreeSet<Vec<u8>>> {
        let pinned = |term: &Filter| meaning::named_ids(term).map(|ids| ids.into_iter().cloned().collect::<BTreeSet<_>>());
        match self {
            Self::And(terms) => terms.iter().filter_map(pinned)
                .chain(Self::only_id(terms).map(|id| BTreeSet::from([id.to_vec()])))
                .reduce(|left, right| left.intersection(&right).cloned().collect()),
            other => pinned(other),
        }
    }
}

/// What an index of filters files `filter` under. Every row that passes the filter meets it.
pub fn index_shape(filter: &Filter, most_ids: usize) -> Asked<'_> {
    shape::asked(filter, most_ids, |left, right| left.cmp(right), |order, left, right| Keyset::compare(order, left, right))
}

/// Both exact and prefix restrictions require nonempty partition keys.
pub fn check_partitions(places: &BTreeSet<Vec<u8>>, families: &BTreeSet<Vec<u8>>) -> Result<(), String> {
    if !places.iter().all(|place| is_place(place)) {
        return Err("A partition key must be nonempty and fit in a key".to_owned());
    }
    if !families.iter().all(|family| filter_step::prefix_valid(family.len(), rtdb_schema::model::MAX_KEY_BYTES)) {
        return Err("A partition prefix must be nonempty and fit in a key".to_owned());
    }
    Ok(())
}

fn is_place(place: &[u8]) -> bool { filter_step::place_len_valid(place.len(), rtdb_schema::model::MAX_KEY_BYTES) }

/// Checks an order: every key names an orderable column once.
pub fn check_order(order: &[OrderKey], def: &TableDef) -> Result<(), String> {
    for (index, key) in order.iter().enumerate() {
        let dup = order.iter().take(index).any(|prior| prior.column == key.column);
        let ordered = key.column.check(def)?.is_none_or(|ty| ty.ordered());
        order_result(filter_step::order_column_admitted(dup, key.column == Column::Units, ordered))?;
    }
    Ok(())
}

fn order_result(verdict: filter_step::OrderColumnVerdict) -> Result<(), String> {
    match verdict {
        filter_step::OrderColumnVerdict::Admit => Ok(()),
        filter_step::OrderColumnVerdict::Duplicate => Err("An order names a column twice".to_owned()),
        filter_step::OrderColumnVerdict::Unorderable => Err("An order names a column the store cannot order".to_owned()),
    }
}

/// The rows of one table, at named places or at every place, that satisfy an optional filter.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Predicate {
    pub table: TableName,
    /// Exact partition values. Without values, prefixes or an indexed input the predicate selects every partition
    /// ([`Predicate::every_place`]).
    pub partition_in: BTreeSet<Vec<u8>>,
    /// Binary prefixes of the partition key.
    #[serde(default)]
    pub partition_prefixes: BTreeSet<Vec<u8>>,
    pub valid: ValidSelect,
    pub filter: Option<Filter>,
}

impl Predicate {
    pub fn matches(&self, row: &Row) -> bool {
        self.matches_columns(&row.key.prefix, &row.valid, &|column| column.read(row))
    }

    /// The caller exposes logical units and has already resolved visibility.
    /// Routing a membership does not establish membership at the held cut.
    pub fn matches_columns<V: Borrow<Value>>(
        &self, place: &[u8], valid: &ValidTime, read: &impl Fn(&Column) -> V,
    ) -> bool {
        filter_step::row_matches_predicate(
            self.admits_place(place),
            self.valid.admits(valid),
            self.row_filter().is_none_or(|filter| filter.matches_columns(read)),
        )
    }

    /// All tables this selection depends on, including registry reads.
    pub fn selected_tables(&self) -> BTreeSet<TableName> {
        std::iter::once(self.table.clone())
            .chain(self.memberships().map(|(_, index)| index.registry.table.clone()))
            .collect()
    }

    pub fn has_membership(&self) -> bool {
        matches!(&self.filter, Some(Filter::KeyIn { .. }))
    }

    pub fn memberships(&self) -> impl Iterator<Item = (&[u8], MembershipOperand<'_>)> {
        let sources = match &self.filter {
            Some(Filter::KeyIn { union, .. }) => Some(union),
            _ => None,
        };
        sources.into_iter().flat_map(|union| union.selectors()).flat_map(|selector| {
            let (single, cover) = match selector {
                KeySource::Indexed { output_prefix, membership } => (Some((output_prefix.as_slice(), membership.operand())), None),
                KeySource::IndexedIntervals { registry, intervals } => (None, Some((registry, intervals))),
                KeySource::Literal(_) => (None, None),
            };
            single.into_iter().chain(cover.into_iter().flat_map(|(registry, intervals)| {
                intervals.iter().map(move |interval| (interval.output_prefix.as_slice(), MembershipOperand {
                    registry, selector: interval.selector(),
                }))
            }))
        })
    }

    pub fn exact_destinations(&self) -> impl Iterator<Item = &Vec<u8>> {
        let union = match &self.filter {
            Some(Filter::KeyIn { union, .. }) => Some(union),
            _ => None,
        };
        union.into_iter().flat_map(|union| union.selectors()).filter_map(|selector| match selector {
            KeySource::Indexed { .. } | KeySource::IndexedIntervals { .. } => None,
            KeySource::Literal(place) => Some(place),
        })
    }

    /// An exact-only union has an ordinary, nonempty place selection.
    pub fn literal_union(&self) -> Option<Predicate> {
        let Some(Filter::KeyIn { union, residual }) = &self.filter else { return None };
        if !decision::literal_scope(
            self.partition_in.len(), self.partition_prefixes.len(), residual.as_deref().is_some_and(Filter::contains_key_in),
        ) { return None; }
        let places = union.selectors().map(|selector| {
            decision::literal_source(selector, rtdb_schema::model::MAX_KEY_BYTES).cloned()
        }).collect::<Option<_>>()?;
        Some(Predicate { table: self.table.clone(), partition_in: places, partition_prefixes: BTreeSet::new(), valid: self.valid, filter: residual.as_deref().cloned() })
    }

    pub fn row_filter(&self) -> Option<&Filter> {
        match &self.filter {
            Some(Filter::KeyIn { residual, .. }) => residual.as_deref(),
            filter => filter.as_ref(),
        }
    }

    /// The latest instant at which every selected row must be unexpired, where a conjunct of the filter is
    /// [`Filter::live_at`]. A ranked corpus judges its documents there too, because a score would otherwise count
    /// documents the reader is refused. A series judges its samples there for the same reason: they decide its page, its
    /// predecessors and its recorded digest.
    pub fn live_instant(&self) -> Option<i64> {
        fn instant(filter: &Filter) -> Option<i64> {
            match filter {
                Filter::And(terms) => terms.iter().filter_map(instant).max(),
                Filter::Or(terms) => match terms.as_slice() {
                    [Filter::IsNull(Column::Expires), Filter::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(at) }] => Some(*at),
                    _ => None,
                },
                _ => None,
            }
        }
        self.row_filter().and_then(instant)
    }

    /// The instant at which a read at a cut with the clock `cut` judges the expiry of its rows.
    /// Only a condition on the whole answer moves it ([`Predicate::live_instant`]).
    pub fn expiry_instant(&self, cut: Timestamp) -> Timestamp {
        Timestamp(filter_step::expiry_instant_at(cut.0, self.live_instant()))
    }

    /// Whether the predicate names no place, so that a read of it can find a row at any place of its table. It then selects
    /// every place.
    pub fn every_place(&self) -> bool { places::takes(self.naming(), Stands { listed: false, prefix_match: false, member: false }) }

    /// Whether a place that holds no row yet can join the selection.
    pub fn grows(&self) -> bool { places::joins(self.naming()) }

    fn naming(&self) -> places::Places {
        places::naming(!self.partition_in.is_empty(), !self.partition_prefixes.is_empty(), self.has_membership())
    }

    /// The places that the predicate names, for a reader that has to act on them.
    pub fn partition_selection(&self) -> PartitionSelection<'_> {
        PartitionSelection::of(&self.partition_in, &self.partition_prefixes, self.has_membership())
    }

    /// The same rows at `places` alone, which somebody found for this predicate. There is no such selection when none was
    /// found, because a predicate that names no place takes every one.
    pub fn at(&self, places: BTreeSet<Vec<u8>>) -> Option<Self> {
        (!places.is_empty()).then(|| Self {
            table: self.table.clone(), partition_in: places, partition_prefixes: BTreeSet::new(), valid: self.valid, filter: self.row_filter().cloned(),
        })
    }

    pub fn spans_places(&self) -> bool { filter_step::predicate_spans_places(self.partition_in.len(), self.partition_prefixes.len()) }

    /// Whether `place` is one of the predicate's places or a member of one of its families, or the predicate selects
    /// every place.
    pub fn admits_place(&self, place: &[u8]) -> bool {
        places::takes(self.naming(), self.stands(place))
    }

    /// Whether a read has a range at `place`, where `stood` says that the read found it among the places of the table or
    /// of its registry. A row at any other place that the predicate admits [can join](Self::grows).
    pub fn plans_place(&self, place: &[u8], stood: bool) -> bool {
        places::plans(self.naming(), self.stands(place), stood)
    }

    fn stands(&self, place: &[u8]) -> Stands {
        Stands {
            listed: self.partition_in.contains(place),
            prefix_match: self.partition_prefixes.iter().any(|prefix| place.starts_with(prefix)),
            member: decision::member_place(
                self.has_membership(), self.exact_destinations().any(|destination| destination.as_slice() == place),
                self.memberships().any(|(family, _)| place.starts_with(family)),
            ),
        }
    }

    /// The explicit places, when they are the whole of the predicate's place selection. A family, a membership and the
    /// selection of every place name no closed set of places.
    pub fn closed_partitions(&self) -> Option<&BTreeSet<Vec<u8>>> {
        places::is_closed(self.naming()).then_some(&self.partition_in)
    }

    /// Fast path for a predicate pinning a single storage key (one closed place and one point id),
    /// avoiding intermediate `BTreeSet` allocations.
    pub fn single_pinned_key(&self) -> Option<Vec<u8>> {
        let places = self.closed_partitions()?;
        if places.len() != 1 {
            return None;
        }
        let place = places.first()?;
        let id = self.point_id()?;
        Some(row_key(place, id))
    }

    /// The rows a predicate pins by id, as storage keys: each pinned id at each of its [closed places](Self::closed_partitions).
    pub fn pinned_keys(&self) -> Option<BTreeSet<Vec<u8>>> {
        let places = self.closed_partitions()?;
        if let Some(id) = self.point_id() {
            return Some(places.iter().map(|place| row_key(place, id)).collect());
        }
        let ids = self.pinned_ids()?;
        Some(places.iter().flat_map(|place| ids.iter().map(move |id| row_key(place, id))).collect())
    }

    /// The selection an erased row's address must fall in to change an `Unchanged` guard over this predicate once
    /// the erase has removed the row's payload.
    pub fn erased_addresses(&self) -> ErasedAddresses<'_> {
        let pinned = match self.point_id() {
            Some(id) => Pinned::One(id),
            None => self.pinned_ids().map_or(Pinned::Any, Pinned::Set),
        };
        ErasedAddresses { predicate: self, pinned }
    }

    /// Borrow the id of a direct equality, or of the two bounds that say the same, without constructing a singleton set.
    pub fn point_id(&self) -> Option<&[u8]> {
        match &self.filter {
            Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id) }) => Some(id),
            Some(Filter::And(terms)) if terms.len() == 2 => Filter::only_id(terms),
            _ => None,
        }
    }

    pub fn with_valid(&self, valid: ValidSelect) -> Cow<'_, Self> {
        if self.valid == valid { Cow::Borrowed(self) } else { Cow::Owned(Self { valid, ..self.clone() }) }
    }

    pub fn and(&self, conjunct: Filter) -> Self {
        let filter = match &self.filter {
            None => conjunct,
            Some(Filter::And(terms)) => Filter::And(terms.iter().cloned().chain([conjunct]).collect()),
            Some(filter) => Filter::And(vec![filter.clone(), conjunct]),
        };
        Self { filter: Some(filter), ..self.clone() }
    }

    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        self.check_filter(def, self.filter.as_ref())
    }

    fn check_read_places(&self) -> Result<(), String> {
        if !self.memberships().all(|(family, membership)| filter_step::membership_target_valid(family.len(), rtdb_schema::model::MAX_KEY_BYTES, self.table == membership.registry.table)) {
            return Err("An indexed projection requires a bounded prefix and a separate source table".to_owned());
        }
        self.valid_membership_places().then_some(())
            .ok_or_else(|| "An indexed IN destination or registry place is empty or longer than a key".to_owned())
    }

    fn valid_membership_places(&self) -> bool {
        decision::places_fit(
            self.exact_destinations().all(|place| is_place(place)),
            self.memberships().all(|(_, membership)| is_place(&membership.registry.partition_key)),
        )
    }

    pub fn check_read(&self, def: &TableDef) -> Result<(), String> {
        if self.has_membership() && (!self.partition_in.is_empty() || !self.partition_prefixes.is_empty()) {
            return Err("Key IN already supplies the partition predicate".to_owned());
        }
        self.check_read_places()?;
        self.check_filter(def, self.row_filter())
    }

    fn check_filter(&self, def: &TableDef, filter: Option<&Filter>) -> Result<(), String> {
        self.check_table(def)?;
        check_partitions(&self.partition_in, &self.partition_prefixes)?;
        if !decision::usable_window(def.instant_series(), self.valid.section_window().width() == 0) {
            return Err("A valid-time selection starts before the greatest instant, which marks an open end".to_owned());
        }
        filter.map_or(Ok(()), |filter| filter.check(def))
    }

    fn check_table(&self, def: &TableDef) -> Result<(), String> {
        match filter_step::check_filter_precheck(
            def.table == self.table,
            def.valid_time(),
            self.valid == ValidSelect::All,
            def.instant_series(),
            false,
        ) {
            filter_step::FilterPrecheckVerdict::WrongTable => return Err("A predicate is checked against another table".to_owned()),
            filter_step::FilterPrecheckVerdict::NoValidTime => return Err(format!("Table {} has no valid time", def.table)),
            filter_step::FilterPrecheckVerdict::Ok | filter_step::FilterPrecheckVerdict::ZeroWidthOpenWindow => {}
        }
        Ok(())
    }

    /// The ids the predicate pins its rows to, if its filter does.
    pub fn pinned_ids(&self) -> Option<BTreeSet<Vec<u8>>> {
        self.filter.as_ref().and_then(Filter::pinned_ids)
    }
}

/// The one rule both typed hosts use for erase evidence under an `Unchanged` guard.
/// An erased address is the storage key and valid slice of a version whose payload an erase removed: only its place,
/// its id when the predicate pins ids, and its valid slice can place it in the guard's selection, so an erase anywhere
/// else in the table never influences the guard's verdict.
pub struct ErasedAddresses<'p> {
    predicate: &'p Predicate,
    pinned: Pinned<'p>,
}

enum Pinned<'p> {
    Any,
    One(&'p [u8]),
    Set(BTreeSet<Vec<u8>>),
}

impl ErasedAddresses<'_> {
    /// Whether an erased address may lie in the guard's selection. A key that names no place is evidence of nothing, so
    /// it is admitted wherever the predicate does not pin keys (N13): an `Unchanged` guard then sees the erase, as
    /// `inherited_erase_touches` treats such a key, rather than reading the selection as unchanged.
    pub fn admits(&self, key: &[u8], valid: &ValidTime) -> bool {
        let address = rtdb_storage_encoding::row_key::split_key(key).map_or(Address::Unreadable, |(place, id)| self.address(&place, id));
        let keyed = filter_step::erased_address_keyed(matches!(self.pinned, Pinned::Any), self.predicate.closed_partitions().is_some());
        may_hold(self.predicate.valid.admits(valid), address, keyed)
    }

    pub fn admits_row(&self, row: &Row) -> bool {
        may_hold(self.predicate.valid.admits(&row.valid), self.address(&row.key.prefix, &row.key.suffix), false)
    }

    fn address(&self, place: &[u8], id: &[u8]) -> Address {
        Address::At {
            placed: self.predicate.admits_place(place),
            named: match &self.pinned {
                Pinned::Any => self.predicate.row_filter().is_none_or(|filter| filter.may_match_id(id)),
                Pinned::One(one) => *one == id,
                Pinned::Set(ids) => ids.contains(id),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn row(id: &[u8], place: &[u8], n: i64) -> Row {
        Row {
            key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("n".to_owned(), Value::Int64(n))]),
        }
    }

    fn n(op: Compare, value: i64) -> Filter { Filter::Compare { column: Column::Field("n".into()), op, value: Value::Int64(value) } }

    #[test]
    fn place_selection_survives_negation_and_either_connective() {
        let row = n(Compare::Eq, 1);
        let keyed = Filter::KeyIn {
            union: KeyInputs::new([KeySource::Literal(b"p".to_vec())]).unwrap(),
            residual: Some(Box::new(row.clone())),
        };
        assert!(keyed.contains_key_in());
        let nested = Filter::Or(vec![row.clone(), Filter::Not(Box::new(keyed))]);
        assert!(Filter::And(vec![row.clone(), nested]).contains_key_in());
        assert!(!Filter::Or(vec![Filter::And(Vec::new()), Filter::Not(Box::new(row))]).contains_key_in());
    }

    #[test]
    fn row_terms_borrow_wide_cells_and_a_decided_keyset_skips_later_fields() {
        let mut image = row(b"a", b"p", 5);
        let notes = Column::Field("notes".into());
        image.columns.insert("notes".into(), Value::Utf8("x".repeat(256 * 1024)));
        assert!(matches!(notes.read(&image), Cow::Borrowed(value) if std::ptr::eq(value, &image.columns["notes"])));
        assert!(Filter::Prefix { column: notes.clone(), prefix: Value::Utf8("x".into()) }.matches(&image));
        let order = [OrderKey { column: notes.clone(), descending: false }];
        let cursor = Keyset::of(&order, &image);
        assert!(!cursor.precedes_row(&order, &image));
        image.key.suffix.push(0);
        assert!(cursor.precedes_row(&order, &image));
        let after = Filter::Keyset {
            order: vec![
                OrderKey { column: Column::Field("n".into()), descending: true },
                OrderKey { column: notes, descending: false },
            ],
            key: Keyset(vec![Value::Int64(6), Value::Null, Value::Id(b"z".to_vec())]),
            side: KeysetSide::After,
        };
        assert!(after.matches_columns(&|column| {
            assert!(matches!(column, Column::Field(name) if name == "n"));
            column.read(&image)
        }));
    }

    #[test]
    fn a_filter_compares_exact_numbers_by_value_at_any_scale() {
        use Compare::{Eq, Ge, Gt, Le, Lt, Ne};
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let holding = |value| {
            let mut row = row(b"a", b"p", 0);
            row.columns.insert("n".into(), value);
            row
        };
        let field = || Column::Field("n".into());
        let equal: &[Compare] = &[Eq, Le, Ge];
        let cases: [(Value, Value, &[Compare]); 10] = [
            (decimal(150, 2), decimal(15, 1), equal),
            (decimal(15, 1), decimal(1500, 3), equal),
            (decimal(500, 2), Value::Int64(5), equal),
            (Value::Int64(5), decimal(500, 2), equal),
            (decimal(100, 2), decimal(1005, 3), &[Ne, Lt, Le]),
            (decimal(101, 2), decimal(1005, 3), &[Ne, Gt, Ge]),
            (decimal(-101, 2), decimal(-1005, 3), &[Ne, Lt, Le]),
            (Value::Int64(1), decimal(15, 1), &[Ne, Lt, Le]),
            (Value::Int64(2), decimal(15, 1), &[Ne, Gt, Ge]),
            (decimal(1, 38), decimal(i128::MAX, 0), &[Ne, Lt, Le]),
        ];
        for (held, operand, holds) in cases {
            let row = holding(held.clone());
            for op in [Eq, Ne, Lt, Le, Gt, Ge] {
                let test = Filter::Compare { column: field(), op, value: operand.clone() };
                assert_eq!(test.matches(&row), holds.contains(&op), "{held:?} {op:?} {operand:?}");
            }
            let member = Filter::In { column: field(), values: vec![decimal(77, 0), operand.clone()] };
            assert_eq!(member.matches(&row), holds.contains(&Eq));
            let listed = Filter::Contains { column: field(), value: operand.clone() };
            assert_eq!(listed.matches(&holding(Value::List(vec![held.clone()]))), holds.contains(&Eq));
            let key = Keyset(vec![operand, Value::Id(b"0".to_vec())]);
            let after = Filter::Keyset { order: vec![OrderKey { column: field(), descending: false }], key, side: KeysetSide::After };
            assert_eq!(after.matches(&row), holds.contains(&Ge), "the id follows the position's id where the numbers tie");
        }
    }

    #[test]
    fn a_selection_names_places_and_families_that_a_row_can_have() {
        let most = rtdb_schema::model::MAX_KEY_BYTES;
        let place = |place: Vec<u8>| check_partitions(&[b"home".to_vec(), place].into(), &BTreeSet::new()).is_ok();
        assert!(place(vec![0]) && place(vec![1; most]));
        assert!(!place(vec![]) && !place(vec![1; most + 1]));
        let family = |family: Vec<u8>| check_partitions(&BTreeSet::new(), &[b"tenant".to_vec(), family].into()).is_ok();
        assert!(!family(vec![]) && family(b"team".to_vec()) && family(vec![1; most]));
        assert!(family(b"team\0".to_vec()) && family(b"team\0one".to_vec()) && !family(vec![1; most + 1]));
        assert!(check_partitions(&BTreeSet::new(), &BTreeSet::new()).is_ok(), "the selection of every place names none");
    }

    #[test]
    fn a_test_with_a_null_side_is_unknown_and_only_is_null_asks_for_it() {
        let mut absent = row(b"a", b"p", 1);
        absent.columns.clear();
        let field = || Column::Field("n".into());
        let not = |filter: Filter| Filter::Not(Box::new(filter));
        let null = |op| Filter::Compare { column: field(), op, value: Value::Null };
        let tests = [
            n(Compare::Eq, 5), n(Compare::Ne, 5), n(Compare::Lt, 5), null(Compare::Eq), null(Compare::Ne),
            Filter::In { column: field(), values: vec![Value::Int64(5), Value::Null] },
            Filter::Prefix { column: field(), prefix: Value::Utf8("a".into()) },
            Filter::Contains { column: field(), value: Value::Int64(5) },
        ];
        for test in tests {
            assert!(!test.matches(&absent) && !not(test.clone()).matches(&absent), "{test:?}");
            // The other term decides, or nothing does.
            let (held, failed) = (Filter::IsNull(field()), not(Filter::IsNull(field())));
            assert!(!not(Filter::And(vec![test.clone(), held.clone()])).matches(&absent));
            assert!(not(Filter::And(vec![test.clone(), failed.clone()])).matches(&absent));
            assert!(Filter::Or(vec![test.clone(), held]).matches(&absent));
            assert!(!not(Filter::Or(vec![test, failed])).matches(&absent));
        }
        // Beside a null member an unmatched value may still be that member.
        let five = row(b"a", b"p", 5);
        let member = |values| Filter::In { column: field(), values };
        assert!(not(member(vec![Value::Int64(4)])).matches(&five));
        assert!(!not(member(vec![Value::Int64(4), Value::Null])).matches(&five));
        assert!(!not(Filter::IsNull(field())).matches(&absent));
    }

    #[test]
    fn an_erased_address_whose_key_names_no_place_is_admitted_unless_keys_are_pinned() {
        let mut predicate = Predicate {
            table: TableName::new("app", "t").unwrap(), partition_in: BTreeSet::from([b"p".to_vec()]), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(n(Compare::Ge, 2)),
        };
        let malformed = [0xff, 0xff, b'p'];
        assert!(rtdb_storage_encoding::row_key::split_key(&malformed).is_none());
        assert!(predicate.erased_addresses().admits(&malformed, &ValidTime::ALWAYS), "an unparsable key is never evidence of no change");
        assert!(!predicate.erased_addresses().admits(&row_key(b"q", b"a"), &ValidTime::ALWAYS), "another place");
        predicate.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"a".to_vec()) });
        assert!(!predicate.erased_addresses().admits(&malformed, &ValidTime::ALWAYS), "a pinned key set holds only well-formed keys");
        assert!(predicate.erased_addresses().admits(&row_key(b"p", b"a"), &ValidTime::ALWAYS));
        predicate.partition_in.clear();
        predicate.partition_prefixes.insert(b"p".to_vec());
        let addresses = predicate.erased_addresses();
        assert!(addresses.admits(&malformed, &ValidTime::ALWAYS));
        assert!(addresses.admits(&row_key(b"p\0member", b"a"), &ValidTime::ALWAYS));
        assert!(!addresses.admits(&row_key(b"p\0member", b"b"), &ValidTime::ALWAYS));
        assert!(!addresses.admits(&row_key(b"q\0member", b"a"), &ValidTime::ALWAYS));
    }

    #[test]
    fn a_selection_an_index_cannot_hold_is_refused() {
        use rtdb_schema::model::ValidMode;
        let def = |valid_mode| TableDef {
            table: TableName::new("app", "t").unwrap(), columns: vec![], indexes: vec![], valid_mode, expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let predicate = |valid| Predicate {
            table: TableName::new("app", "t").unwrap(), partition_in: BTreeSet::from([b"p".to_vec()]), partition_prefixes: BTreeSet::new(), valid, filter: None,
        };
        let open = ValidTime { from: 0, to: None };
        for valid in [
            ValidSelect::At(i64::MAX), ValidSelect::Present(i64::MAX), ValidSelect::Overlaps(ValidTime { from: i64::MAX, to: None }),
        ] {
            assert!(valid.admits(&open), "the open row is in the selection {valid:?} whose window is empty");
            assert!(predicate(valid).check(&def(ValidMode::Period)).is_err(), "{valid:?}");
            assert!(predicate(valid).check(&def(ValidMode::Instant)).is_ok(), "a series reads {valid:?} through its own ranges");
        }
        for valid in [ValidSelect::All, ValidSelect::At(i64::MAX - 1), ValidSelect::Present(i64::MAX - 1), ValidSelect::At(i64::MIN)] {
            assert!(predicate(valid).check(&def(ValidMode::Period)).is_ok(), "{valid:?}");
        }
    }

    #[test]
    fn a_predicate_selects_only_its_places() {
        let predicate = Predicate {
            table: TableName::new("app", "t").unwrap(), partition_in: BTreeSet::from([b"p".to_vec()]), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(n(Compare::Ge, 2)),
        };
        assert!(predicate.matches(&row(b"a", b"p", 2)));
        assert!(!predicate.matches(&row(b"a", b"q", 2)), "another place");
        assert!(!predicate.matches(&row(b"a", b"p", 1)));
    }

    #[test]
    fn a_predicate_naming_no_place_or_family_selects_every_place_and_pins_no_key() {
        let mut every = Predicate {
            table: TableName::new("app", "t").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"a".to_vec()) }),
        };
        assert!(every.every_place());
        assert_eq!(every.at(BTreeSet::new()), None);
        assert!(!every.at(BTreeSet::from([b"here".to_vec()])).unwrap().admits_place(b"elsewhere"));
        assert!(every.matches(&row(b"a", b"p", 1)) && every.matches(&row(b"a", b"q\0member", 1)));
        assert_eq!(every.pinned_keys(), None, "an id pinned at every place names no closed set of keys");
        every.partition_in.insert(b"p".to_vec());
        assert!(!every.every_place());
        assert_eq!(every.pinned_keys(), Some(BTreeSet::from([row_key(b"p", b"a")])));
    }

    #[test]
    fn descending_equal_values_resume_with_ascending_identity_and_slice_ties() {
        let order = [OrderKey { column: Column::Field("n".into()), descending: true }];
        let mut first = row(b"a", b"p", 5);
        first.valid = ValidTime { from: 4, to: Some(9) };
        let cursor = Keyset::of_page(&order, &first, true, true);
        let short = Keyset::of(&order, &first);
        assert!(cursor.is_page_position(&order, true, true));
        assert!(!short.is_page_position(&order, true, true));
        for (place, start, follows) in [(b"p", 4, false), (b"p", 9, true), (b"q", 2, true)] {
            let position = short.clone().with_ties(place, start, true, true);
            assert_eq!(cursor.precedes_position(&order, &position), follows);
            assert!(!short.precedes_position(&order, &position));
            let mut next = row(b"a", place, 5);
            next.valid = ValidTime { from: start, to: None };
            assert_eq!(cursor.precedes_row(&order, &next), follows, "a continuation resumes at the row's next slice");
            assert!(!short.precedes_row(&order, &next), "a position without ties excludes its whole row");
        }
    }

    #[test]
    fn pages_of_a_sorted_answer_meet_at_every_row() {
        let order = [
            OrderKey { column: Column::Field("n".into()), descending: true },
            OrderKey { column: Column::ValidTo, descending: false },
        ];
        let mut rows = Vec::new();
        for (n, id, place, from) in [
            (2, b"b", b"p", 1), (1, b"a", b"q", 1), (2, b"a", b"q", 7), (2, b"a", b"p", 3), (1, b"a", b"p", 1), (2, b"a", b"p", 1),
        ] {
            let mut next = row(id, place, n);
            next.valid = ValidTime { from, to: Some(20 - from) };
            rows.push(next);
        }
        let position = |row: &Row| Keyset::of_page(&order, row, true, true);
        rows.sort_by(|left, right| Keyset::compare(&order, &position(left), &position(right)));
        for (last, stop) in rows.iter().enumerate() {
            let cursor = position(stop);
            assert!(cursor.is_page_position(&order, true, true));
            for (index, row) in rows.iter().enumerate() {
                assert_eq!(cursor.precedes_row(&order, row), last < index);
                assert_eq!(cursor.precedes_position(&order, &position(row)), last < index);
            }
        }
    }

    #[test]
    fn a_keyset_bound_splits_an_order_at_its_position() {
        let order = vec![OrderKey { column: Column::Field("n".into()), descending: true }];
        let at = Keyset::of(&order, &row(b"m", b"p", 5));
        let after = Filter::Keyset { order: order.clone(), key: at.clone(), side: KeysetSide::After };
        assert!(after.matches(&row(b"a", b"p", 4)), "a lower n follows in descending order");
        assert!(after.matches(&row(b"z", b"p", 5)), "the id breaks the tie");
        assert!(!after.matches(&row(b"m", b"p", 5)), "the position itself");
        let through = Filter::Keyset { order, key: at, side: KeysetSide::Through };
        assert!(through.matches(&row(b"m", b"p", 5)));
    }

    #[test]
    fn an_id_conjunct_pins_the_rows_a_judge_reads() {
        let id = |bytes: &[u8]| Value::Id(bytes.to_vec());
        let filter = Filter::And(vec![
            Filter::In { column: Column::Id, values: vec![id(b"a"), id(b"b")] },
            Filter::Compare { column: Column::Id, op: Compare::Eq, value: id(b"b") },
        ]);
        assert_eq!(filter.pinned_ids(), Some(BTreeSet::from([b"b".to_vec()])));
        assert_eq!(Filter::Or(vec![n(Compare::Eq, 1)]).pinned_ids(), None);

        let bounds = |least: &[u8], end: &[u8]| Filter::And(vec![
            Filter::Compare { column: Column::Id, op: Compare::Ge, value: id(least) },
            Filter::Compare { column: Column::Id, op: Compare::Lt, value: id(end) },
        ]);
        assert_eq!(bounds(b"b", b"b\0").pinned_ids(), Some(BTreeSet::from([b"b".to_vec()])));
        for end in [b"b".as_slice(), b"b\x01", b"b\0\0", b"c", b"a\0"] {
            assert_eq!(bounds(b"b", end).pinned_ids(), None, "{end:?}");
        }
    }
}

/// The predicate vectors in `predicate_vectors.json`, RTDB's typed filter contract: every `matches` case selects
/// exactly its rows.
#[cfg(test)]
mod vectors {
    use std::collections::{BTreeMap, BTreeSet};

    use serde_json::Value as Json;

    use super::*;

    const VECTORS: &str = include_str!("predicate_vectors.json");

    fn bytes(json: &Json) -> Vec<u8> { json.as_str().expect("a vector string").as_bytes().to_vec() }

    fn row(json: &Json) -> Row {
        let valid = &json["valid"];
        let mut columns = BTreeMap::new();
        if let Some(n) = json["n"].as_i64() { columns.insert("n".to_owned(), Value::Int64(n)); }
        if let Some(s) = json["s"].as_str() { columns.insert("s".to_owned(), Value::Utf8(s.to_owned())); }
        Row {
            key: rtdb_schema::model::PrimaryKey { prefix: bytes(&json["place"]), suffix: bytes(&json["id"]) },
            units: BTreeSet::new(),
            valid: ValidTime { from: valid[0].as_i64().expect("a valid start"), to: valid[1].as_i64() },
            expires: json["expires"].as_i64(),
            columns,
        }
    }

    fn column(name: &str) -> Column {
        match name {
            "_id" => Column::Id,
            "_expires" => Column::Expires,
            "_valid_from" => Column::ValidFrom,
            "_valid_to" => Column::ValidTo,
            field => Column::Field(field.to_owned()),
        }
    }

    fn value(column: &Column, json: &Json) -> Value {
        match (column, json) {
            (Column::Id, Json::String(id)) => Value::Id(id.as_bytes().to_vec()),
            (Column::Expires | Column::ValidFrom | Column::ValidTo, json) => Value::Timestamp(json.as_i64().expect("an instant")),
            (_, Json::String(text)) => Value::Utf8(text.clone()),
            (_, json) => Value::Int64(json.as_i64().expect("an integer")),
        }
    }

    fn filter(json: &Json) -> Filter {
        let (kind, argument) = json.as_object().and_then(|object| object.iter().next()).expect("a filter");
        let compare = |op| {
            let column = column(argument[0].as_str().expect("a column"));
            let value = value(&column, &argument[1]);
            Filter::Compare { column, op, value }
        };
        let expires = |op, at: &Json| Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at.as_i64().expect("an instant")) };
        match kind.as_str() {
            "eq" => compare(Compare::Eq),
            "ne" => compare(Compare::Ne),
            "lt" => compare(Compare::Lt),
            "le" => compare(Compare::Le),
            "gt" => compare(Compare::Gt),
            "ge" => compare(Compare::Ge),
            "is_null" => Filter::IsNull(column(argument.as_str().expect("a column"))),
            "live_at" => Filter::Or(vec![Filter::IsNull(Column::Expires), expires(Compare::Gt, argument)]),
            "expiring_between" => Filter::And(vec![expires(Compare::Gt, &argument[0]), expires(Compare::Le, &argument[1])]),
            "and" => Filter::And(argument.as_array().expect("terms").iter().map(filter).collect()),
            "or" => Filter::Or(argument.as_array().expect("terms").iter().map(filter).collect()),
            "not" => Filter::Not(Box::new(filter(argument))),
            other => panic!("an unknown vector filter {other}"),
        }
    }

    fn predicate(json: &Json) -> Predicate {
        let set = |key: &str| json[key].as_array().map(|items| items.iter().map(bytes).collect()).unwrap_or_default();
        let valid = match &json["valid"] {
            Json::String(all) if all == "all" => ValidSelect::All,
            Json::Object(object) if object.contains_key("at") => ValidSelect::At(object["at"].as_i64().expect("an instant")),
            Json::Object(object) => {
                let interval = &object["overlaps"];
                ValidSelect::Overlaps(ValidTime { from: interval[0].as_i64().expect("a start"), to: interval[1].as_i64() })
            }
            other => panic!("an unknown valid selection {other}"),
        };
        Predicate {
            table: TableName::new("app", "items").expect("the vector table"),
            partition_in: set("partition_in"),
            partition_prefixes: set("partition_prefixes"),
            valid,
            filter: json.get("filter").map(filter),
        }
    }

    #[test]
    fn every_shared_predicate_vector_selects_its_rows() {
        let vectors: Json = serde_json::from_str(VECTORS).expect("the shared vectors parse");
        let rows: Vec<Row> = vectors["rows"].as_array().expect("rows").iter().map(row).collect();
        for case in vectors["matches"].as_array().expect("matches") {
            let predicate = predicate(&case["predicate"]);
            let selected: BTreeSet<(Vec<u8>, Vec<u8>)> =
                rows.iter().filter(|row| predicate.matches(row)).map(|row| (row.key.prefix.clone(), row.key.suffix.clone())).collect();
            let expected: BTreeSet<(Vec<u8>, Vec<u8>)> = case["rows"].as_array().expect("expected rows").iter()
                .map(|pair| (bytes(&pair[0]), bytes(&pair[1])))
                .collect();
            assert_eq!(selected, expected, "{}", case["name"]);
        }
    }
}

/// A witness's read scope. It includes the temporal selector and every place the
/// query may read, including family members not present at the captured cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessSelection {
    pub table: TableName,
    pub partition_in: BTreeSet<Vec<u8>>,
    pub partition_prefixes: BTreeSet<Vec<u8>>,
    pub valid: ValidSelect,
}

impl From<&Predicate> for WitnessSelection {
    fn from(predicate: &Predicate) -> Self {
        Self {
            table: predicate.table.clone(), partition_in: predicate.partition_in.iter().chain(predicate.exact_destinations()).cloned().collect(),
            partition_prefixes: if predicate.has_membership() {
                predicate.memberships().map(|(family, _)| family.to_vec()).collect()
            } else {
                predicate.partition_prefixes.clone()
            },
            valid: predicate.valid,
        }
    }
}

impl WitnessSelection {
    /// Whether the scope is every place of the table.
    pub fn every_place(&self) -> bool {
        matches!(PartitionSelection::of(&self.partition_in, &self.partition_prefixes, false), PartitionSelection::Every)
    }

    pub fn predicate(&self) -> Predicate {
        Predicate {
            table: self.table.clone(), partition_in: self.partition_in.clone(), partition_prefixes: self.partition_prefixes.clone(),
            valid: self.valid, filter: None,
        }
    }
}

#[cfg(test)]
mod witness_tests {
    use super::*;
    use rtdb_index::section::SectionKey;
    use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence};
    use crate::summary_witness::SummaryWitness;
    use {rtdb_storage_encoding::coord::{Cut, TimedCut}, rtdb_value::timestamp::Timestamp, rtdb_domain::scope::ScopeFilter};

    #[test]
    fn only_a_condition_on_the_whole_answer_moves_the_expiry_instant() {
        let live = Filter::live_at(9);
        let named = Filter::IsNull(Column::Field("name".into()));
        let instant = |filter| Predicate {
            table: TableName::new("app", "rows").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            valid: ValidSelect::All, filter: Some(filter),
        }.expiry_instant(Timestamp(5));
        assert_eq!(instant(live.clone()), Timestamp(9));
        assert_eq!(instant(Filter::And(vec![named.clone(), live.clone()])), Timestamp(9));
        assert_eq!(instant(Filter::live_at(3)), Timestamp(5), "a read judges no row before its cut");
        assert_eq!(instant(Filter::Or(vec![named.clone(), live.clone()])), Timestamp(5));
        assert_eq!(instant(Filter::Not(Box::new(live))), Timestamp(5));
        assert_eq!(instant(named), Timestamp(5));
    }

    #[test]
    fn typed_witness_retains_the_qualified_name_and_valid_selector_encoding() {
        let table = TableName::new("app", "docs").unwrap();
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let scope = ScopeFilter::Database;
        let selection = WitnessSelection {
            table: table.clone(),
            partition_in: BTreeSet::from([b"here".to_vec()]),
            partition_prefixes: BTreeSet::new(),
            valid: ValidSelect::At(44),
        };
        let section = SectionKey { table: table.table_ref(), identity: [2; 32], generation: 3 };
        let footprint = DerivedFootprint::<SummaryWitness>::ranges(section, Vec::new());
        let sealed_at = Timestamp(50);
        let witness = WitnessEvidence::new(cut, 7, &scope, selection.clone(), footprint.clone(), sealed_at);
        let legacy_payload = bincode::serialize(&(
            cut, 7u64, scope.read_fingerprint(), sealed_at,
            ("app.docs", &selection.partition_in, &selection.partition_prefixes, selection.valid),
            footprint,
        )).unwrap();
        let encoded = witness.encode().unwrap().unwrap();
        assert_eq!(&encoded[..13], b"rtdb.witness\x08");
        assert_eq!(&encoded[13..], legacy_payload);
        assert_eq!(WitnessEvidence::<WitnessSelection, SummaryWitness>::decode(&encoded).unwrap(), witness);
        let mut previous_layout = encoded;
        previous_layout[12] = 6;
        assert!(WitnessEvidence::<WitnessSelection, SummaryWitness>::decode(&previous_layout).is_err());
    }
}

#[cfg(test)]
mod spatial_tests {
    use super::*;
    use rtdb_schema::model::{ColumnDef, F64};
    use crate::query::{SpatialArea, SpatialRowScorer};

    #[test]
    fn spatial_truth_tracks_the_scorer_and_preserves_unknown_under_negation() {
        let field = Column::Field("location".into());
        let area = SpatialArea::Within { west: F64(170.0), south: F64(-5.0), east: F64(-170.0), north: F64(5.0) };
        let scorer = SpatialRowScorer::new(&area, "location").unwrap();
        let filter = Filter::Spatial { column: "location".into(), area };
        let negated = Filter::Not(Box::new(filter.clone()));
        let mut fields = BTreeSet::new();
        collect_filter_fields(&negated, &mut fields);
        assert_eq!(fields, BTreeSet::from(["location".to_owned()]));
        assert!(filter.references_only(&|column| column == &field));
        assert!(!filter.references_only(&|column| column == &Column::Id));
        assert!(filter.may_match_id(b"any"));
        assert!(!filter.tests_id());
        assert_eq!(bincode::deserialize::<Filter>(&bincode::serialize(&filter).unwrap()).unwrap(), filter);
        for lon in [-180.0, -170.0, 0.0, 169.99, 170.0, 180.0] {
            let value = Value::Point { lon: F64(lon), lat: F64(5.0) };
            let hit = scorer.score_value(&value).unwrap().is_some();
            assert_eq!(filter.matches_columns(&|column| { assert_eq!(column, &field); &value }), hit);
            assert_eq!(negated.matches_columns(&|_| &value), !hit);
        }
        assert!(!filter.matches_columns(&|_| Value::Null));
        assert!(!negated.matches_columns(&|_| Value::Null));
        assert!(Filter::Or(vec![filter, Filter::IsNull(field)]).matches_columns(&|_| Value::Null));
    }

    #[test]
    fn spatial_admission_checks_the_declared_type_and_prepares_every_area() {
        let mut def = TableDef {
            table: TableName::new("app", "places").unwrap(),
            columns: vec![ColumnDef { name: "location".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let test = |area| Filter::Spatial { column: "location".into(), area };
        let near = test(SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(10.0) });
        assert!(near.check(&def).is_err());
        for ty in [ColumnType::Point, ColumnType::Geometry] {
            def.columns[0].ty = ty;
            near.check(&def).unwrap();
            for area in [
                SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(-1.0) },
                SpatialArea::Within { west: F64(0.0), south: F64(5.0), east: F64(0.0), north: F64(1.0) },
                SpatialArea::Intersects { wkb: vec![1], relation: crate::query::SpatialRelation::Intersects, distance_m: None },
            ] {
                assert!(Filter::Not(Box::new(test(area))).check(&def).is_err());
            }
        }
        def.columns.clear();
        assert!(near.check(&def).is_err());
    }
}
